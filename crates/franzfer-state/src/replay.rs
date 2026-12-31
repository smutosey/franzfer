//! SQLite FULL sender outbox for operator-requested Kafka replays.
use crate::{Error, Journal, Result, receipts::register_replay};
use franzfer_core::protocol::{Id, valid_id};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayJob {
    pub request: Id,
    pub transfer: Id,
    pub recipient: String,
    pub publication: Id,
    pub plan: Vec<u8>,
}

fn scope(transfer: Id, recipient: &str, reason: &str) -> Result<String> {
    if !valid_id(recipient)
        || reason.is_empty()
        || reason.len() > 128
        || reason.chars().any(char::is_control)
    {
        return Err(Error::Conflict("invalid replay request"));
    }
    Ok(format!(
        "retry/{:032x}/{recipient}/{reason}",
        u128::from_be_bytes(transfer)
    ))
}

fn pending(db: &Connection) -> Result<Option<ReplayJob>> {
    // LEFT JOIN keeps a broken reference visible as a decoding error.
    Ok(db
        .query_row(
            "SELECT p.request,r.transfer,r.recipient,p.publication,p.plan,
                 (SELECT count(*)=1 AND result='STARTED'
                     AND instr(operation,'retry/'||lower(hex(r.transfer))||'/'||r.recipient||'/')=1
                  FROM audit WHERE subject=p.request)
             FROM pending_replay p LEFT JOIN replays r ON r.id=p.publication",
            [],
            |r| {
                if !r.get::<_, bool>(5)? {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok(ReplayJob {
                    request: r.get(0)?,
                    transfer: r.get(1)?,
                    recipient: r.get(2)?,
                    publication: r.get(3)?,
                    plan: r.get(4)?,
                })
            },
        )
        .optional()?)
}

enum Status {
    New,
    Pending(ReplayJob),
    Complete,
}

fn status(db: &Connection, request: Id, operation: &str, actor: &str) -> Result<Status> {
    let existing: Option<(String, String, String)> = db
        .query_row(
            "SELECT operation,actor,result FROM audit WHERE subject=?1 ORDER BY id DESC LIMIT 1",
            [request],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((op, owner, result)) = existing else {
        return Ok(Status::New);
    };
    if op != operation || owner != actor {
        return Err(Error::Conflict("conflicting request ID"));
    }
    if result == "OK" {
        return Ok(Status::Complete);
    }
    if result == "STARTED"
        && let Some(job) = pending(db)?
        && job.request == request
    {
        return Ok(Status::Pending(job));
    }
    Err(Error::Conflict("previous replay requires reconciliation"))
}

impl Journal {
    /// Resolve a repeated command before opening the spool or contacting Kafka.
    pub fn replay_complete(
        &self,
        request: Id,
        transfer: Id,
        recipient: String,
        reason: String,
        actor: String,
    ) -> Result<bool> {
        let operation = scope(transfer, &recipient, &reason)?;
        self.call(move |db| {
            db.require_full()?;
            Ok(matches!(
                status(db, request, &operation, &actor)?,
                Status::Complete
            ))
        })
    }

    /// Return the original job on a duplicate request, or None after its ACK.
    /// Nothing may be published before the entire registration commits.
    pub fn start_replay(
        &self,
        job: ReplayJob,
        reason: String,
        actor: String,
        now: u64,
    ) -> Result<Option<ReplayJob>> {
        let operation = scope(job.transfer, &job.recipient, &reason)?;
        self.call(move |db| {
            db.require_full()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            match status(&tx, job.request, &operation, &actor)? {
                Status::Complete => return Ok(None),
                Status::Pending(original) => return Ok(Some(original)),
                Status::New => {}
            }
            if pending(&tx)?.is_some() {
                return Err(Error::Conflict("finish the pending replay first"));
            }
            // Pre-migration retries can lack a recoverable publication. Never
            // append another Begin behind a possibly unfinished old request.
            if tx.prepare(
                "SELECT 1 FROM audit a WHERE operation LIKE 'retry/%' AND result='STARTED'
                 AND NOT EXISTS(SELECT 1 FROM audit WHERE subject=a.subject AND result='OK')",
            )?.exists([])? {
                return Err(Error::Conflict("previous replay requires reconciliation"));
            }
            if tx.prepare("SELECT 1 FROM audit WHERE subject=?1 AND operation LIKE 'retire/%'")?
                .exists([job.transfer])? {
                return Err(Error::Conflict("spool retirement blocks replay"));
            }
            if !register_replay(&tx, job.transfer, job.publication, &job.recipient)? {
                return Err(Error::Conflict("replay publication already registered"));
            }
            tx.execute(
                "INSERT INTO audit(subject,operation,result,actor,observed) VALUES(?1,?2,'STARTED',?3,?4)",
                params![job.request, operation, actor, now.to_be_bytes()],
            )?;
            tx.execute(
                "INSERT INTO pending_replay VALUES(1,?1,?2,?3)",
                params![job.request, job.publication, job.plan],
            )?;
            tx.commit()?;
            Ok(Some(job))
        })
    }

    pub fn pending_replay(&self) -> Result<Option<ReplayJob>> {
        self.call(|db| {
            db.require_full()?;
            pending(db)
        })
    }

    /// Called only after Kafka has acknowledged the final record. The original
    /// registration in replays survives to match receipts and prevent cleanup.
    pub fn finish_replay(&self, job: ReplayJob, now: u64) -> Result<()> {
        self.call(move |db| {
            db.require_full()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if pending(&tx)?.as_ref() != Some(&job) {
                return Err(Error::Conflict("wrong pending replay"));
            }
            tx.execute("DELETE FROM pending_replay WHERE singleton=1", [])?;
            let n = tx.execute(
                "INSERT INTO audit(subject,operation,result,actor,observed)
                 SELECT subject,operation,'OK',actor,?2 FROM audit WHERE subject=?1 AND result='STARTED'
                 AND NOT EXISTS(SELECT 1 FROM audit WHERE subject=?1 AND result<>'STARTED')",
                params![job.request, now.to_be_bytes()],
            )?;
            if n != 1 {
                return Err(Error::Conflict("missing or closed replay request"));
            }
            tx.commit()?;
            Ok(())
        })
    }
}
