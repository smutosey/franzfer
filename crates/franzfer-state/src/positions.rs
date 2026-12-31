use crate::{Error, Journal, Result, remote::receipts as remote};
use rusqlite::{OptionalExtension, params};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Partition {
    pub cluster: String,
    pub group: String,
    pub topic: String,
    pub partition: i32,
}

/// Persist a local prefix within the receipt transaction. The caller must
/// still observe an ACK from Kafka before changing committed or broker_ack_seen.
pub(crate) fn advance_safe(
    tx: &rusqlite::Transaction<'_>,
    p: &Partition,
    generation: u64,
    next_safe: i64,
    committed: i64,
) -> Result<()> {
    let updated = tx.execute(
        "UPDATE positions SET next_safe=max(next_safe,?6)
         WHERE cluster=?1 AND consumer_group=?2 AND topic=?3 AND partition=?4
           AND generation=?5 AND committed=?7 AND ?6>=?7",
        params![
            p.cluster,
            p.group,
            p.topic,
            p.partition,
            generation.to_be_bytes(),
            next_safe,
            committed
        ],
    )?;
    if updated == 0 {
        return Err(Error::StalePosition);
    }
    Ok(())
}

impl Journal {
    pub fn position(&self, p: Partition) -> Result<Option<(u64, i64, i64)>> {
        self.position_for_start(p, false)
    }

    /// A vanished broker offset is acceptable only before its first ACK.
    /// Apply this check without claiming a generation during diagnostics.
    pub fn position_for_start(
        &self,
        p: Partition,
        missing: bool,
    ) -> Result<Option<(u64, i64, i64)>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::position(tx, &p, missing));
        }
        self.call(move |db| {
            let row = db
                .query_row(
                    "SELECT generation,next_safe,committed,broker_ack_seen FROM positions
                WHERE cluster=?1 AND consumer_group=?2 AND topic=?3 AND partition=?4",
                    params![p.cluster, p.group, p.topic, p.partition],
                    |r| {
                        Ok((
                            u64::from_be_bytes(r.get(0)?),
                            r.get(1)?,
                            r.get(2)?,
                            r.get::<_, bool>(3)?,
                        ))
                    },
                )
                .optional()?;
            if missing && row.is_some_and(|(_, _, _, seen)| seen) {
                return Err(Error::Conflict("missing previously observed Kafka offset"));
            }
            Ok(row.map(|(generation, safe, committed, _)| (generation, safe, committed)))
        })
    }

    /// Begin an assignment from an offset actually observed on the broker.
    pub fn fence(&self, p: Partition, generation: u64, committed: i64) -> Result<()> {
        self.fence_at(p, generation, committed, true)
    }

    /// Reuse an explicit initial position only until the first observed broker ACK.
    pub fn fence_initial(&self, p: Partition, generation: u64, initial: i64) -> Result<()> {
        self.fence_at(p, generation, initial, false)
    }

    fn fence_at(
        &self,
        p: Partition,
        generation: u64,
        committed: i64,
        observed: bool,
    ) -> Result<()> {
        if self.is_remote() {
            return self
                .remote(move |tx| remote::fence_at(tx, &p, generation, committed, observed));
        }
        self.autocommit(move |db| {
            let changed = db.execute(
                "INSERT INTO positions VALUES(?1,?2,?3,?4,?5,?6,?6,?7)
            ON CONFLICT(cluster,consumer_group,topic,partition) DO UPDATE SET
            generation=excluded.generation,committed=excluded.committed,broker_ack_seen=excluded.broker_ack_seen
            WHERE positions.generation<excluded.generation AND excluded.committed<=positions.next_safe
              AND positions.committed<=excluded.committed AND
              (excluded.broker_ack_seen=1 OR (positions.broker_ack_seen=0 AND positions.committed=excluded.committed))",
                params![p.cluster, p.group, p.topic, p.partition, generation.to_be_bytes(), committed,observed],
            )?;
            if changed == 0 {
                return Err(Error::Conflict("stale owner or missing/inconsistent broker offset"));
            }
            Ok(())
        })
    }

    /// The caller calculates the safe prefix from durable READY results, not from poll order alone.
    pub fn advance(
        &self,
        p: Partition,
        generation: u64,
        next_safe: i64,
        committed: i64,
    ) -> Result<()> {
        if self.is_remote() {
            return self
                .remote(move |tx| remote::advance(tx, &p, generation, next_safe, committed));
        }
        self.autocommit(move |db| advance_rows(db, [(p, generation, next_safe, committed)]))
    }

    /// One call per phase. Persist safe prefixes, commit to Kafka, then record
    /// the broker ACKs separately. Each partition must use its pre-batch fence.
    pub fn advance_batch(&self, mut positions: Vec<(Partition, u64, i64, i64)>) -> Result<()> {
        if positions.is_empty() {
            return Ok(());
        }
        if positions.len() == 1
            && let Some((p, generation, safe, ack)) = positions.pop()
        {
            return self.advance(p, generation, safe, ack);
        }
        let mut seen = std::collections::HashSet::with_capacity(positions.len());
        if positions.iter().any(|(p, ..)| !seen.insert(p)) {
            return Err(Error::Conflict("duplicate checkpoint partition"));
        }
        if self.is_remote() {
            return self.remote(move |tx| {
                remote::prefetch_batch(tx, &[], &positions)?;
                for (p, generation, safe, ack) in positions {
                    remote::advance(tx, &p, generation, safe, ack)?;
                }
                Ok(())
            });
        }
        self.call(move |db| {
            let tx = db.transaction()?;
            advance_rows(&tx, positions)?;
            tx.commit()?;
            Ok(())
        })
    }
}

fn advance_rows(
    db: &rusqlite::Connection,
    positions: impl IntoIterator<Item = (Partition, u64, i64, i64)>,
) -> Result<()> {
    let mut update = db.prepare_cached(
        "UPDATE positions SET next_safe=max(next_safe,?6),committed=?7,
             broker_ack_seen=(broker_ack_seen OR ?7>committed)
         WHERE cluster=?1 AND consumer_group=?2 AND topic=?3 AND partition=?4 AND generation=?5
           AND ?6>=?7 AND committed<=?7 AND ?7<=next_safe",
    )?;
    for (p, generation, safe, ack) in positions {
        let changed = update.execute(params![
            p.cluster,
            p.group,
            p.topic,
            p.partition,
            generation.to_be_bytes(),
            safe,
            ack
        ])?;
        if changed != 1 {
            return Err(Error::Conflict("stale generation or unsafe commit"));
        }
    }
    Ok(())
}
