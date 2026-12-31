use crate::{Error, Journal, Result, remote::inbox as remote, writer::TimedTransaction};
use franzfer_core::{
    new_id,
    protocol::{Body, Envelope, Id, Manifest, Reason, Stage},
};
use rusqlite::{OptionalExtension, Row, params};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub route: String,
    pub sender: String,
    pub transfer_id: Id,
    pub recipient: String,
    pub publication_id: Id,
    pub revision: u64,
    pub manifest: Manifest,
    pub path: String,
}

/// Metadata for operator diagnostics. Exclude paths, names and business IDs.
pub struct InboxStatus {
    pub transfer: Id,
    pub publication: Id,
    pub stage: String,
    pub seq: u64,
    pub size: u64,
    pub sha256: [u8; 32],
}

pub(crate) struct SavedDelivery {
    pub delivery: Delivery,
    pub stage: String,
    pub output: Option<String>,
    pub seq: u64,
}

impl SavedDelivery {
    /// Both stores must agree on retries, ownership and which stages emit receipts.
    pub(crate) fn advance(
        &self,
        d: &Delivery,
        expected: Option<&str>,
        stage: &str,
        output: Option<&str>,
    ) -> Result<Option<(u64, bool)>> {
        if self.delivery.revision != d.revision || self.delivery.manifest != d.manifest {
            return Err(Error::Conflict("conflicting delivery manifest"));
        }
        if expected.is_none() {
            if output.is_some() && self.output.is_some() && self.output.as_deref() != output {
                return Err(Error::Conflict("different destination"));
            }
            return Ok(None);
        }
        if &self.delivery != d {
            return Err(Error::Conflict("delivery owner changed"));
        }
        if self.stage == stage {
            if output.is_some() && self.output.as_deref() != output {
                return Err(Error::Conflict("different destination"));
            }
            return Ok(None);
        }
        if Some(self.stage.as_str()) != expected {
            return Err(Error::Conflict("unexpected delivery stage"));
        }
        let emit = stage != "OUTPUT_INTENT";
        let seq = self
            .seq
            .checked_add(u64::from(emit))
            .ok_or(Error::Conflict("sequence exhausted"))?;
        Ok(Some((seq, emit)))
    }
}

pub(crate) fn receipt_stage(stage: &str) -> Result<(Stage, Reason)> {
    match stage {
        "READY" => Ok((Stage::Ready, Reason::None)),
        "DELIVERED" => Ok((Stage::Delivered, Reason::None)),
        "ARCHIVED" => Ok((Stage::Archived, Reason::None)),
        "UNCERTAIN" => Ok((Stage::Uncertain, Reason::PublishUnknown)),
        _ => Err(Error::Conflict("unknown outbox stage")),
    }
}

fn read_delivery(r: &Row<'_>) -> rusqlite::Result<Delivery> {
    Ok(Delivery {
        route: r.get("route")?,
        sender: r.get("sender")?,
        transfer_id: r.get("transfer")?,
        recipient: r.get("recipient")?,
        publication_id: r.get("publication")?,
        revision: u64::from_be_bytes(r.get("revision")?),
        manifest: Manifest {
            name: r.get("name")?,
            size: u64::from_be_bytes(r.get("size")?),
            sha256: r.get("digest")?,
            business_id: r.get("business_id")?,
        },
        path: r.get("path")?,
    })
}

// Outbox also holds the local evidence used by ready_at, replay and pickup.
// ack=0 is pending, 1 is broker-confirmed, 2 was never destined for Kafka.
fn record_event(
    tx: &TimedTransaction<'_>,
    id: i64,
    publication: Id,
    stage: &str,
    seq: u64,
    now_ms: u64,
) -> Result<()> {
    let ack = if tx.local_receipts { 2 } else { 0 };
    tx.execute(
        "INSERT INTO outbox(event,inbox_id,publication,stage,seq,observed,ack)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            new_id(),
            id,
            publication,
            stage,
            seq.to_be_bytes(),
            now_ms.to_be_bytes(),
            ack
        ],
    )?;
    Ok(())
}

fn lookup(db: &rusqlite::Connection, d: &Delivery) -> Result<Option<(i64, Id, String)>> {
    let found = db
        .query_row(
            "SELECT * FROM inbox WHERE route=?1 AND sender=?2 AND transfer=?3 AND recipient=?4",
            params![d.route, d.sender, d.transfer_id, d.recipient],
            |r| Ok((r.get("id")?, read_delivery(r)?, r.get("stage")?)),
        )
        .optional()?;
    let Some((id, saved, stage)) = found else {
        return Ok(None);
    };
    if saved.revision != d.revision || saved.manifest != d.manifest {
        return Err(Error::Conflict("conflicting delivery manifest"));
    }
    Ok(Some((id, saved.publication_id, stage)))
}

fn verified_original(db: &rusqlite::Connection, id: i64) -> Result<Option<Id>> {
    Ok(db
        .query_row(
            "SELECT publication FROM verified_original WHERE inbox_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?)
}

impl Journal {
    /// Time of the first local READY, even after its acknowledgement or a replay.
    /// The original receipt and inbox row were inserted in the same transaction.
    pub fn ready_at(&self, delivery: &Delivery) -> Result<u64> {
        if self.is_remote() {
            return Err(Error::Conflict("READY timestamp requires local storage"));
        }
        let d = delivery.clone();
        self.call(move |db| {
            let observed = db.query_row(
                "SELECT o.observed FROM inbox i JOIN outbox o ON i.id=o.inbox_id
                 WHERE i.route=?1 AND i.sender=?2 AND i.transfer=?3 AND i.recipient=?4
                   AND i.revision=?5 AND o.seq=?6 AND o.stage='READY' AND o.publication=i.publication",
                params![d.route, d.sender, d.transfer_id, d.recipient, d.revision.to_be_bytes(), 1u64.to_be_bytes()],
                |row| row.get(0),
            )?;
            Ok(u64::from_be_bytes(observed))
        })
    }

    pub fn known_delivery(&self, d: Delivery) -> Result<Option<String>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::known_delivery(tx, &d, false));
        }
        Ok(self.delivery_identity(d)?.map(|(_, stage)| stage))
    }

    /// Return the first publication and stage in the usual SQLite lookup.
    /// A replay may have won the race against the original data topic.
    pub fn delivery_identity(&self, d: Delivery) -> Result<Option<(Id, String)>> {
        self.call(move |db| Ok(lookup(db, &d)?.map(|(_, publication, stage)| (publication, stage))))
    }

    /// An interrupted original may only yield to a duplicate of the exact
    /// publication already verified by this receiver. Targeted retries have
    /// distinct publication IDs and use the ordinary delivery lookup.
    pub fn known_original(&self, d: Delivery) -> Result<Option<String>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::known_delivery(tx, &d, true));
        }
        self.call(move |db| {
            let Some((id, first, stage)) = lookup(db, &d)? else {
                return Ok(None);
            };
            if first != d.publication_id
                && (!db.local_sqlite() || verified_original(db, id)? != Some(d.publication_id))
            {
                return Err(Error::Conflict("conflicting original publication"));
            }
            Ok(Some(stage))
        })
    }

    /// SQLite FULL only. The caller has verified the entire ordinary data
    /// publication, including its digest, and still owns the partition.
    pub fn bind_verified_original(&self, d: Delivery) -> Result<()> {
        self.call(move |db| {
            db.require_full()?;
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let (id, first, stage) = lookup(&tx, &d)?.ok_or(Error::Conflict("missing delivery"))?;
            if d.publication_id == first
                || !matches!(
                    stage.as_str(),
                    "READY" | "DELIVERED" | "ARCHIVED" | "EXTERNAL_PICKUP"
                )
            {
                return Err(Error::Conflict("delivery cannot bind original"));
            }
            if let Some(saved) = verified_original(&tx, id)? {
                if saved != d.publication_id {
                    return Err(Error::Conflict("conflicting original publication"));
                }
                return Ok(());
            }
            if tx.execute(
                "INSERT INTO verified_original(inbox_id,publication)
                 SELECT ?1,?2 WHERE NOT EXISTS(SELECT 1 FROM inbox WHERE publication=?2)
                 AND NOT EXISTS(SELECT 1 FROM outbox WHERE publication=?2)",
                params![id, d.publication_id],
            )? != 1
            {
                return Err(Error::Conflict("publication already used"));
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Only call after authorizing a targeted replay. Never publish the file again.
    pub fn replay_receipt(&self, d: Delivery, now_ms: u64) -> Result<bool> {
        if self.is_remote() {
            return self.remote(move |tx| remote::replay_receipt(tx, &d, now_ms));
        }
        self.call(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let (id, saved, stage, seq) = tx.query_row("SELECT * FROM inbox WHERE route=?1 AND sender=?2 AND transfer=?3 AND recipient=?4", params![d.route, d.sender, d.transfer_id, d.recipient], |r| {
                Ok((r.get::<_, i64>("id")?, read_delivery(r)?, r.get::<_, String>("stage")?, u64::from_be_bytes(r.get("seq")?)))
            })?;
            // The original targeted publication may be redelivered after
            // an offline pickup confirmation but before its Kafka commit.
            if stage == "EXTERNAL_PICKUP" && saved.revision == d.revision
                && saved.manifest == d.manifest && saved.publication_id == d.publication_id {
                return Ok(false);
            }
            if saved.revision != d.revision || saved.manifest != d.manifest || !matches!(stage.as_str(), "DELIVERED" | "ARCHIVED") {
                return Err(Error::Conflict("delivery not eligible for replay receipt"));
            }
            let existing = tx
                .query_row("SELECT inbox_id FROM outbox WHERE publication=?1 AND inbox_id IN (SELECT id FROM inbox WHERE recipient=?2) LIMIT 1", params![d.publication_id, d.recipient], |r| r.get::<_, i64>(0))
                .optional()?;
            if let Some(previous) = existing {
                if previous != id {
                    return Err(Error::Conflict("replay publication reused"));
                }
                return Ok(false);
            }
            let seq = seq.checked_add(1).ok_or(Error::Conflict("sequence exhausted"))?;
            tx.execute("UPDATE inbox SET seq=?2 WHERE id=?1", params![id, seq.to_be_bytes()])?;
            record_event(&tx, id, d.publication_id, &stage, seq, now_ms)?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// Call only after validation and durable staging. READY itself is the persisted delivery job.
    pub fn mark_ready(&self, d: Delivery, now_ms: u64) -> Result<bool> {
        self.transition(d, None, "READY", None, now_ms)
    }
    /// Call after durable staging and verified output preparation. Only a fresh
    /// insert authorizes installation. A restart must reconcile OUTPUT_INTENT.
    pub fn ready_with_intent(&self, d: Delivery, output: String, now_ms: u64) -> Result<bool> {
        self.transition(d, None, "READY", Some(output), now_ms)
    }
    pub fn output_intent(&self, d: Delivery, output: String) -> Result<bool> {
        self.transition(d, Some("READY"), "OUTPUT_INTENT", Some(output), 0)
    }
    pub fn mark_delivered(&self, d: Delivery, now_ms: u64) -> Result<bool> {
        self.transition(d, Some("OUTPUT_INTENT"), "DELIVERED", None, now_ms)
    }
    pub fn mark_uncertain(&self, d: Delivery, now_ms: u64) -> Result<bool> {
        self.transition(d, Some("OUTPUT_INTENT"), "UNCERTAIN", None, now_ms)
    }
    pub fn mark_archived(&self, d: Delivery, now_ms: u64) -> Result<bool> {
        self.transition(d, Some("DELIVERED"), "ARCHIVED", None, now_ms)
    }

    fn transition(
        &self,
        d: Delivery,
        expected: Option<&'static str>,
        stage: &'static str,
        output: Option<String>,
        now_ms: u64,
    ) -> Result<bool> {
        if self.is_remote() {
            return self
                .remote(move |tx| remote::apply(tx, d, expected, stage, output, now_ms, false));
        }
        self.call(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let changed = Self::apply(&tx, d, expected, stage, output, now_ms)?;
            tx.commit()?;
            Ok(changed)
        })
    }

    /// All authorizations are fresh or none is granted. Reusing an existing
    /// delivery, even with identical metadata, must never authorize publication.
    pub fn ready_with_intent_batch(
        &self,
        entries: Vec<(Delivery, String)>,
        now_ms: u64,
    ) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| remote::ready_with_intent_batch(tx, entries, now_ms));
        }
        self.call(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            for (d, output) in entries {
                if !Self::apply(&tx, d, None, "READY", Some(output), now_ms)? {
                    return Err(Error::Conflict("output authorization was already used"));
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Call only after every output and both containing directories are durable.
    pub fn mark_delivered_batch(&self, entries: Vec<Delivery>, now_ms: u64) -> Result<()> {
        self.finish_batch(entries, now_ms, false)
    }

    /// Once the files have been moved and both directories forced, retire
    /// the inbox references atomically with DELIVERED and its receipts.
    pub fn mark_moved_batch(&self, entries: Vec<Delivery>, now_ms: u64) -> Result<()> {
        self.finish_batch(entries, now_ms, true)
    }

    fn finish_batch(&self, entries: Vec<Delivery>, now_ms: u64, moved: bool) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| remote::finish_batch(tx, entries, now_ms, moved));
        }
        self.call(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            for d in entries {
                let key = moved.then(|| (d.transfer_id, d.recipient.clone(), d.publication_id));
                if !Self::apply(&tx, d, Some("OUTPUT_INTENT"), "DELIVERED", None, now_ms)? {
                    return Err(Error::Conflict("duplicate delivery confirmation"));
                }
                if let Some((transfer,recipient,publication)) = key
                    && tx.execute("UPDATE inbox SET path='' WHERE publication=?1 AND recipient=?2 AND transfer=?3 AND stage='DELIVERED' AND path<>'' AND output IS NOT NULL",params![publication,recipient,transfer])? != 1
                {
                    return Err(Error::Conflict("missing moved inbox reference"));
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    fn apply(
        tx: &TimedTransaction<'_>,
        d: Delivery,
        expected: Option<&str>,
        stage: &str,
        output: Option<String>,
        now_ms: u64,
    ) -> Result<bool> {
        let previous = tx
            .query_row(
                "SELECT * FROM inbox WHERE route=?1 AND sender=?2 AND transfer=?3 AND recipient=?4",
                params![d.route, d.sender, d.transfer_id, d.recipient],
                |r| {
                    Ok((
                        r.get::<_, i64>("id")?,
                        SavedDelivery {
                            delivery: read_delivery(r)?,
                            stage: r.get("stage")?,
                            output: r.get("output")?,
                            seq: u64::from_be_bytes(r.get("seq")?),
                        },
                    ))
                },
            )
            .optional()?;
        if let Some((id, saved)) = previous {
            let Some((seq, emit)) = saved.advance(&d, expected, stage, output.as_deref())? else {
                return Ok(false);
            };
            tx.execute(
                "UPDATE inbox SET stage=?2,output=coalesce(?3,output),seq=?4 WHERE id=?1",
                params![id, stage, output, seq.to_be_bytes()],
            )?;
            if emit {
                record_event(tx, id, d.publication_id, stage, seq, now_ms)?;
            }
        } else {
            if expected.is_some() {
                return Err(Error::Conflict("unknown delivery"));
            }
            tx.execute(
                "INSERT INTO inbox(route,sender,transfer,recipient,publication,revision,name,size,digest,business_id,path,stage,seq)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'READY',?12)",
                params![
                    d.route,
                    d.sender,
                    d.transfer_id,
                    d.recipient,
                    d.publication_id,
                    d.revision.to_be_bytes(),
                    d.manifest.name,
                    d.manifest.size.to_be_bytes(),
                    d.manifest.sha256,
                    d.manifest.business_id,
                    d.path,
                    1u64.to_be_bytes()
                ],
            )?;
            let id = tx.last_insert_rowid();
            record_event(tx, id, d.publication_id, stage, 1, now_ms)?;
            if let Some(output) = output {
                let updated = tx.execute(
                    "UPDATE inbox SET stage='OUTPUT_INTENT',output=?2 WHERE id=?1 AND stage='READY'",
                    params![id, output],
                )?;
                if updated != 1 {
                    return Err(Error::Conflict("missing ready delivery"));
                }
            }
        }
        Ok(true)
    }

    /// Inspect one transfer or list the handoffs awaiting reconciliation.
    pub fn inbox_status(
        &self,
        route: &str,
        revision: u64,
        sender: &str,
        recipient: &str,
        transfer: Option<Id>,
    ) -> Result<Vec<InboxStatus>> {
        if self.is_remote() {
            return Err(Error::Conflict("inbox diagnostics require local storage"));
        }
        let owner = (
            route.to_owned(),
            revision.to_be_bytes(),
            sender.to_owned(),
            recipient.to_owned(),
        );
        self.call(move |db| {
            let filter = if transfer.is_some() {
                "transfer=?5"
            } else {
                "stage IN ('UNCERTAIN','OUTPUT_INTENT') ORDER BY id"
            };
            let mut query = db.prepare_cached(&format!(
                "SELECT transfer,publication,stage,seq,size,digest FROM inbox
                 WHERE route=?1 AND revision=?2 AND sender=?3 AND recipient=?4 AND {filter}"
            ))?;
            let mut rows = match transfer {
                Some(id) => query.query(params![owner.0, owner.1, owner.2, owner.3, id])?,
                None => query.query(params![owner.0, owner.1, owner.2, owner.3])?,
            };
            let mut result = Vec::new();
            while let Some(row) = rows.next()? {
                result.push(InboxStatus {
                    transfer: row.get(0)?,
                    publication: row.get(1)?,
                    stage: row.get(2)?,
                    seq: u64::from_be_bytes(row.get(3)?),
                    size: u64::from_be_bytes(row.get(4)?),
                    sha256: row.get(5)?,
                });
            }
            Ok(result)
        })
    }

    pub fn pickup_candidate(&self, transfer: Id) -> Result<(Delivery, String, String)> {
        if self.is_remote() || self.scratch.is_some() {
            return Err(Error::Conflict("persistent SQLite journal required"));
        }
        self.call(move |db| {
            let mut query = db.prepare(
                "SELECT * FROM inbox WHERE transfer=?1 AND stage IN ('UNCERTAIN','EXTERNAL_PICKUP') LIMIT 2"
            )?;
            let mut matches = query.query_map([transfer], |row| {
                Ok((read_delivery(row)?, row.get("stage")?, row.get("output")?))
            })?;
            let item = matches.next().transpose()?.ok_or(Error::Conflict("no uncertain handoff"))?;
            if matches.next().is_some() {
                return Err(Error::Conflict("ambiguous handoff"));
            }
            Ok(item)
        })
    }

    pub fn pending_deliveries(&self) -> Result<Vec<(Delivery, String, Option<String>)>> {
        if self.is_remote() {
            return self.remote(remote::pending_deliveries);
        }
        self.call(|db| {
            let mut query = db.prepare("SELECT * FROM inbox WHERE stage IN ('READY','OUTPUT_INTENT','UNCERTAIN') ORDER BY id")?;
            Ok(query.query_map([], |r| Ok((read_delivery(r)?, r.get("stage")?, r.get("output")?)))?.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// The caller enables this queue only for a route bound to local archiving.
    pub fn pending_archives(&self) -> Result<Vec<Delivery>> {
        if self.is_remote() {
            return self.remote(remote::pending_archives);
        }
        self.call(|db| {
            let mut query =
                db.prepare("SELECT * FROM inbox WHERE stage='DELIVERED' ORDER BY id")?;
            Ok(query
                .query_map([], read_delivery)?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn outbox(&self) -> Result<Vec<Envelope>> {
        if self.is_remote() {
            return self.remote(remote::outbox);
        }
        self.sqlite_outbox(-1)
    }

    /// Oldest unacknowledged receipts. ACK confirmed IDs before reading again.
    /// SQLite limits rows before decoding. Other stores retain their full read.
    pub fn outbox_page(&self, limit: usize) -> Result<Vec<Envelope>> {
        if limit == 0 || limit > i64::MAX as usize {
            return Err(Error::Conflict("invalid outbox page size"));
        }
        if self.is_remote() {
            let mut events = self.outbox()?;
            events.truncate(limit);
            return Ok(events);
        }
        self.sqlite_outbox(limit as i64)
    }

    fn sqlite_outbox(&self, limit: i64) -> Result<Vec<Envelope>> {
        self.call(move |db| {
            let mut query = db.prepare_cached(
                "SELECT i.route,i.sender,i.transfer,i.recipient,i.revision,i.digest,
                o.publication,o.event,o.observed,o.stage,o.seq
                FROM outbox o JOIN inbox i ON i.id=o.inbox_id
                WHERE o.ack=0 ORDER BY o.rowid LIMIT ?1",
            )?;
            let mut rows = query.query([limit])?;
            let mut result = Vec::new();
            while let Some(r) = rows.next()? {
                let (stage, reason) = receipt_stage(&r.get::<_, String>("stage")?)?;
                let observed_ms = u64::from_be_bytes(r.get("observed")?);
                result.push(Envelope {
                    minor: 0,
                    route: r.get("route")?,
                    revision: u64::from_be_bytes(r.get("revision")?),
                    sender: r.get("sender")?,
                    transfer_id: r.get("transfer")?,
                    publication_id: r.get("publication")?,
                    target: Some(r.get("recipient")?),
                    created_ms: observed_ms,
                    body: Body::Receipt {
                        event_id: r.get("event")?,
                        seq: u64::from_be_bytes(r.get("seq")?),
                        stage,
                        sha256: r.get("digest")?,
                        reason,
                        observed_ms,
                    },
                });
            }
            Ok(result)
        })
    }

    /// One durable update for a batch already confirmed by the broker.
    pub fn ack_batch(&self, ids: Vec<Id>) -> Result<usize> {
        if self.is_remote() {
            return self.remote(move |tx| remote::ack_batch(tx, ids));
        }
        self.call(move |db| {
            let tx = db.transaction()?;
            let mut changed = 0;
            {
                let mut stmt = tx.prepare("UPDATE outbox SET ack=1 WHERE event=?1 AND ack=0")?;
                for id in ids {
                    changed += stmt.execute([id])?;
                }
            }
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn ack(&self, event_id: Id) -> Result<bool> {
        if self.is_remote() {
            return self.ack_batch(vec![event_id]).map(|n| n == 1);
        }
        self.autocommit(move |db| {
            Ok(db.execute(
                "UPDATE outbox SET ack=1 WHERE event=?1 AND ack=0",
                [event_id],
            )? == 1)
        })
    }
}
