use crate::{Error, Journal, Partition, Result, positions, remote::receipts as remote};
use franzfer_core::protocol::{Body, Envelope, Id, Reason, Stage, valid_id};
use rusqlite::{OptionalExtension, Row, params};

const SELECT: &str = "SELECT e.*, t.route,t.sender,t.revision,t.digest
    FROM received_events e JOIN transfers t ON t.id=e.transfer";

pub(crate) fn decode_stage(value: i64) -> Option<Stage> {
    Some(match value {
        1 => Stage::Ready,
        2 => Stage::Delivered,
        3 => Stage::Archived,
        4 => Stage::Rejected,
        5 => Stage::Uncertain,
        _ => return None,
    })
}

pub(crate) fn decode_reason(value: i64) -> Option<Reason> {
    Some(match value {
        0 => Reason::None,
        1 => Reason::Integrity,
        2 => Reason::Policy,
        3 => Reason::NameConflict,
        4 => Reason::Expired,
        5 => Reason::PublishUnknown,
        6 => Reason::IdConflict,
        7 => Reason::Incomplete,
        _ => return None,
    })
}

fn decode(r: &Row<'_>) -> rusqlite::Result<Envelope> {
    let stage = decode_stage(r.get("stage")?).ok_or(rusqlite::Error::InvalidQuery)?;
    let reason = decode_reason(r.get("reason")?).ok_or(rusqlite::Error::InvalidQuery)?;
    Ok(Envelope {
        minor: r.get("minor")?,
        route: r.get("route")?,
        revision: u64::from_be_bytes(r.get("revision")?),
        sender: r.get("sender")?,
        transfer_id: r.get("transfer")?,
        publication_id: r.get("publication")?,
        target: Some(r.get("recipient")?),
        created_ms: u64::from_be_bytes(r.get("created")?),
        body: Body::Receipt {
            event_id: r.get("event")?,
            seq: u64::from_be_bytes(r.get("seq")?),
            stage,
            sha256: r.get("digest")?,
            reason,
            observed_ms: u64::from_be_bytes(r.get("observed")?),
        },
    })
}

const CONTRADICTION: &str = "contradictory receipt requires reconciliation";

pub(crate) enum ReceiptWrite {
    Duplicate,
    Inserted,
    Contradiction,
}

pub(crate) struct Receipt<'a> {
    pub recipient: &'a str,
    pub event_id: Id,
    pub seq: u64,
    pub stage: Stage,
    pub reason: Reason,
    pub sha256: [u8; 32],
    pub observed_ms: u64,
}

pub(crate) fn validate(e: &Envelope) -> Result<Receipt<'_>> {
    let Body::Receipt {
        event_id,
        seq,
        stage,
        reason,
        sha256,
        observed_ms,
    } = e.body
    else {
        return Err(Error::Conflict("receipt body required"));
    };
    let recipient = e
        .target
        .as_deref()
        .filter(|s| valid_id(s))
        .ok_or(Error::Conflict("invalid target"))?;
    let negative = matches!(stage, Stage::Uncertain | Stage::Rejected);
    if seq == 0 || negative == (reason == Reason::None) {
        return Err(Error::Conflict("invalid receipt sequence or reason"));
    }
    Ok(Receipt {
        recipient,
        event_id,
        seq,
        stage,
        reason,
        sha256,
        observed_ms,
    })
}

fn append(tx: &rusqlite::Transaction<'_>, e: Envelope) -> Result<ReceiptWrite> {
    let Receipt {
        recipient,
        event_id,
        seq,
        stage,
        reason,
        sha256,
        observed_ms,
    } = validate(&e)?;
    // Unknown identities must not create incidents for an unrelated transfer.
    // A bound publication with the wrong digest does require reconciliation.
    let matches_digest: bool = tx
        .query_row(
            "SELECT t.digest=?5 FROM transfers t
         WHERE t.id=?1 AND t.route=?2 AND t.sender=?3 AND t.revision=?4
         AND (EXISTS(SELECT 1 FROM publications WHERE transfer=t.id AND id=?6 AND target='')
         OR EXISTS(SELECT 1 FROM replays WHERE transfer=t.id AND id=?6 AND recipient=?7))",
            params![
                e.transfer_id,
                e.route,
                e.sender,
                e.revision.to_be_bytes(),
                sha256,
                e.publication_id,
                recipient
            ],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Error::Conflict("unknown publication or recipient"))?;
    let existing = tx
        .query_row(&format!("{SELECT} WHERE e.event=?1"), [event_id], decode)
        .optional()?;
    if existing.as_ref() == Some(&e) {
        return Ok(ReceiptWrite::Duplicate);
    }
    // Reject contradictions in either arrival order. A delayed READY can
    // precede UNCERTAIN, but success must never silently erase uncertainty.
    let conflict: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM received_events WHERE transfer=?1 AND recipient=?2
         AND (seq=?3 OR (stage<>?4 AND ((stage=4 OR ?4=4) OR
         ((stage=5 OR ?4=5) AND stage<>1 AND ?4<>1) OR
         (seq<?3 AND stage>?4) OR (seq>?3 AND stage<?4)))))",
        params![e.transfer_id, recipient, seq.to_be_bytes(), stage as i32],
        |r| r.get(0),
    )?;
    if !matches_digest || existing.is_some() || conflict {
        // An event ID reused across transfers implicates both. Re-reading
        // the same blocked offset must not append an incident on each retry.
        for id in std::iter::once(e.transfer_id).chain(
            existing
                .filter(|old| old.transfer_id != e.transfer_id)
                .map(|old| old.transfer_id),
        ) {
            tx.execute(
                "INSERT INTO incidents(context,reason,observed)
                 SELECT ?1,'receipt conflict',?2 WHERE NOT EXISTS(
                     SELECT 1 FROM incidents WHERE context=?1 AND reason='receipt conflict')",
                params![id, observed_ms.to_be_bytes()],
            )?;
        }
        return Ok(ReceiptWrite::Contradiction);
    }
    tx.execute(
        "INSERT INTO received_events(event,publication,transfer,recipient,minor,created,observed,seq,stage,reason)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        params![event_id, e.publication_id, e.transfer_id, recipient, e.minor, e.created_ms.to_be_bytes(), observed_ms.to_be_bytes(), seq.to_be_bytes(), stage as i32, reason as i32],
    )?;
    Ok(ReceiptWrite::Inserted)
}

impl Journal {
    /// The caller checks broker identity, topic ACLs and route membership before entry.
    pub fn record_receipt(&self, e: Envelope) -> Result<bool> {
        // Preserve a contradiction incident even when returning an error.
        let result = if self.is_remote() {
            self.remote(move |tx| remote::append(tx, &e))?
        } else {
            self.call(move |db| {
                let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                let result = append(&tx, e)?;
                tx.commit()?;
                Ok(result)
            })?
        };
        match result {
            ReceiptWrite::Inserted => Ok(true),
            ReceiptWrite::Duplicate => Ok(false),
            ReceiptWrite::Contradiction => Err(Error::Conflict(CONTRADICTION)),
        }
    }

    /// Same identity checks as record_receipt. On error the entire batch rolls
    /// back, including incidents. Retry in order with record_receipt before
    /// advancing any offset so a contradiction is durably reported once.
    pub fn record_receipts_batch(&self, envelopes: &[Envelope]) -> Result<()> {
        if envelopes.is_empty() {
            return Ok(());
        }
        self.receipt_batch(envelopes, Vec::new())
    }

    /// Atomically persist validated receipts and their local safe prefixes.
    /// The caller supplies one (partition, generation, next_safe, committed)
    /// per affected partition and proves the prefix has no unresolved gaps.
    /// The committed value is checked against the journal and never advanced.
    /// On contradiction use the same ordered fallback as record_receipts_batch.
    pub fn record_receipts_and_advance(
        &self,
        envelopes: &[Envelope],
        positions: Vec<(Partition, u64, i64, i64)>,
    ) -> Result<()> {
        if envelopes.is_empty() || positions.is_empty() {
            return Err(Error::Conflict("receipts and safe prefixes required"));
        }
        self.receipt_batch(envelopes, positions)
    }

    fn receipt_batch(
        &self,
        envelopes: &[Envelope],
        positions: Vec<(Partition, u64, i64, i64)>,
    ) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| {
                remote::prefetch_batch(tx, envelopes, &positions)?;
                for e in envelopes {
                    if matches!(remote::append(tx, e)?, ReceiptWrite::Contradiction) {
                        return Err(Error::Conflict(CONTRADICTION));
                    }
                }
                for (p, generation, next_safe, committed) in positions {
                    remote::advance_safe(tx, &p, generation, next_safe, committed)?;
                }
                Ok(())
            });
        }
        let envelopes = envelopes.to_vec();
        self.call(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            for e in envelopes {
                if matches!(append(&tx, e)?, ReceiptWrite::Contradiction) {
                    return Err(Error::Conflict(CONTRADICTION));
                }
            }
            for (p, generation, next_safe, committed) in positions {
                positions::advance_safe(&tx, &p, generation, next_safe, committed)?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    pub fn receipts(&self) -> Result<Vec<Envelope>> {
        self.receipt_rows(true)
    }
    /// Same latest event per recipient as receipts(), restricted before
    /// grouping so a single inspection never builds every transfer's history.
    pub fn receipts_for(&self, transfer: Id) -> Result<Vec<Envelope>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::receipt_rows(tx, true, Some(transfer)));
        }
        self.call(move |db| {
            let mut query = db.prepare_cached(&format!(
                "{SELECT} JOIN (
                    SELECT recipient, max(seq) AS seq FROM received_events
                    WHERE transfer=?1 GROUP BY recipient
                 ) c ON c.recipient=e.recipient AND c.seq=e.seq
                 WHERE e.transfer=?1 ORDER BY e.rowid"
            ))?;
            Ok(query
                .query_map([transfer], decode)?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Counts for the control endpoint, without loading every queued file.
    pub fn pending_counts(&self) -> Result<(i64, i64, i64)> {
        if self.is_remote() {
            return self.remote(remote::pending_counts);
        }
        self.call(|db| {
            Ok(db.query_row(
                "SELECT
                   (SELECT count(*) FROM inbox WHERE stage IN ('READY','OUTPUT_INTENT','UNCERTAIN')),
                   (SELECT count(*) FROM outbox WHERE ack=0),
                   (SELECT count(*) FROM transfers WHERE stage IN ('CLAIM_INTENT','CAPTURED','PLANNED','PUBLISHING'))",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)
        })
    }
    pub fn history(&self) -> Result<Vec<Envelope>> {
        self.receipt_rows(false)
    }

    fn receipt_rows(&self, current: bool) -> Result<Vec<Envelope>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::receipt_rows(tx, current, None));
        }
        self.call(move |db| {
            let join = if current { "JOIN current_receipts c ON c.transfer=e.transfer AND c.recipient=e.recipient AND c.seq=e.seq" } else { "" };
            let mut query = db.prepare(&format!("{SELECT} {join} ORDER BY e.rowid"))?;
            Ok(query.query_map([], decode)?.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Register a fresh publication ID for the authorized recipient, retaining the original plan.
    /// SQLite permits an exact registration retry only while replay is still eligible.
    pub fn replay(&self, id: Id, publication_id: Id, recipient: String) -> Result<()> {
        if !valid_id(&recipient) {
            return Err(Error::Conflict("invalid recipient"));
        }
        if self.is_remote() {
            return self.remote(move |tx| remote::replay(tx, id, publication_id, recipient));
        }
        self.call(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            register_replay(&tx, id, publication_id, &recipient)?;
            tx.commit()?;
            Ok(())
        })
    }
}

pub(crate) fn register_replay(
    tx: &rusqlite::Transaction<'_>,
    id: Id,
    publication_id: Id,
    recipient: &str,
) -> Result<bool> {
    let eligible: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM publications WHERE transfer=?1 AND target='' AND confirmed=1)
            AND NOT EXISTS(SELECT 1 FROM publications WHERE id=?2)
            AND NOT EXISTS(SELECT 1 FROM replays WHERE id=?2 AND (transfer<>?1 OR recipient<>?3))
            AND NOT EXISTS(SELECT 1 FROM received_events WHERE transfer=?1 AND recipient=?3 AND stage IN(4,5))
            AND NOT EXISTS(SELECT 1 FROM incidents WHERE context=?1 AND reason='receipt conflict')",
        params![id, publication_id, recipient],
        |r| r.get(0),
    )?;
    if !eligible {
        return Err(Error::Conflict("publication not eligible for replay"));
    }
    Ok(tx.execute(
        "INSERT INTO replays(id,transfer,recipient) VALUES(?1,?2,?3) ON CONFLICT(id) DO NOTHING",
        params![publication_id, id, recipient],
    )? == 1)
}
