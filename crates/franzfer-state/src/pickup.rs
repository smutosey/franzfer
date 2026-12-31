//! Offline acknowledgement by the local operator. The original UNCERTAIN
//! receipt stays in the outbox. Only the local recovery barrier changes.
use crate::{Delivery, Error, Journal, Result};
use franzfer_core::protocol::valid_id;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

fn verify_chain(db: &Connection, id: i64) -> Result<()> {
    // A move becomes uncertain after a single durable READY. Neither a
    // positive receipt nor another publication may be outstanding here.
    let valid: bool = db.query_row(
        "SELECT count(*)=2 AND sum(o.publication=i.publication AND
           ((o.seq=X'0000000000000001' AND o.stage='READY') OR
            (o.seq=X'0000000000000002' AND o.stage='UNCERTAIN')))=2
         FROM outbox o JOIN inbox i ON o.inbox_id=i.id
         WHERE i.id=?1 AND i.seq=X'0000000000000002'",
        [id],
        |r| r.get(0),
    )?;
    if !valid {
        return Err(Error::Conflict("invalid pickup receipt chain"));
    }
    Ok(())
}

impl Journal {
    /// Revalidate exceptions on startup, never on a per-file path.
    pub fn verify_pickups(&self) -> Result<()> {
        self.call(|db| {
            let tx = db.transaction()?;
            let mut query = tx.prepare(
                "SELECT id, transfer, path='', output IS NOT NULL AND output<>''
                 FROM inbox WHERE stage='EXTERNAL_PICKUP'",
            )?;
            let mut rows = query.query([])?;
            while let Some(row) = rows.next()? {
                if !row.get::<_, bool>(2)? || !row.get::<_, bool>(3)? {
                    return Err(Error::Conflict("invalid pickup paths"));
                }
                verify_chain(&tx, row.get(0)?)?;
                let transfer: [u8; 16] = row.get(1)?;
                let valid: bool = tx.query_row(
                    "SELECT count(*)=1 AND sum(actor<>'' AND result='OK'
                        AND substr(operation,1,7)='pickup/'
                        AND substr(operation,8,64) NOT GLOB '*[^0-9A-F]*'
                        AND substr(operation,72,1)='/'
                        AND length(operation) BETWEEN 73 AND 135
                        AND substr(operation,73,1) GLOB '[a-z]'
                        AND substr(operation,73) NOT GLOB '*[^a-z0-9_-]*')=1
                     FROM audit WHERE subject=?1",
                    [transfer],
                    |r| r.get(0),
                )?;
                if !valid {
                    return Err(Error::Conflict("missing or inconsistent pickup audit"));
                }
            }
            Ok(())
        })
    }

    /// Returns false for an exact retry. Never manufacture a successful Kafka
    /// receipt or delete a file. The caller holds all route locks throughout.
    pub fn confirm_pickup(
        &self,
        delivery: Delivery,
        seq: u64,
        evidence: [u8; 32],
        case_id: String,
        actor: String,
        now_ms: u64,
    ) -> Result<bool> {
        if self.is_remote() || self.scratch.is_some() || actor.is_empty() || !valid_id(&case_id) {
            return Err(Error::Conflict(
                "local operator and persistent journal required",
            ));
        }
        self.call(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let d = delivery;
            let (id, stage): (i64,String) = tx.query_row(
                "SELECT i.id, i.stage FROM inbox i
                 WHERE i.route=?1 AND i.sender=?2 AND i.recipient=?3 AND i.transfer=?4
                   AND i.revision=?5 AND i.publication=?6 AND i.digest=?7 AND i.size=?8
                   AND i.seq=?9 AND i.output IS NOT NULL AND i.output<>''",
                params![d.route, d.sender, d.recipient, d.transfer_id, d.revision.to_be_bytes(),
                        d.publication_id, d.manifest.sha256, d.manifest.size.to_be_bytes(), seq.to_be_bytes()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?.ok_or(Error::Conflict("pickup does not match uncertain handoff"))?;
            verify_chain(&tx, id)?;
            let operation: String = tx.query_row("SELECT 'pickup/' || hex(?1) || '/' || ?2", params![evidence,case_id], |r| r.get(0))?;
            let previous: Option<(String, String, String)> = tx.query_row(
                "SELECT operation, actor, result FROM audit WHERE subject=?1 ORDER BY id DESC LIMIT 1",
                [d.transfer_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            ).optional()?;
            if let Some((op, owner, result)) = previous {
                if stage == "EXTERNAL_PICKUP" && op == operation && owner == actor && result == "OK" {
                    return Ok(false);
                }
                return Err(Error::Conflict("different pickup evidence or actor"));
            }
            if stage != "UNCERTAIN" || tx.execute(
                "UPDATE inbox SET stage='EXTERNAL_PICKUP', path='' WHERE id=?1 AND stage='UNCERTAIN'",
                [id],
            )? != 1 {
                return Err(Error::Conflict("pickup requires an uncertain handoff"));
            }
            tx.execute(
                "INSERT INTO audit(subject,operation,result,actor,observed) VALUES(?1,?2,'OK',?3,?4)",
                params![d.transfer_id, operation, actor, now_ms.to_be_bytes()],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }
}
