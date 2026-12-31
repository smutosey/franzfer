use crate::{Error, Journal, Result};
use franzfer_core::protocol::Id;
use rusqlite::{Transaction, params};

/// One storage owner and role per journal. The caller validates route membership
/// before recording receipts and waits for the broker commit before retirement.
#[derive(Clone, Copy, Debug)]
pub struct HistoryPolicy {
    pub recipient: bool,
    pub archived: bool,
    pub recipients: usize,
    /// Strict upper bound on every receipt timestamp, in epoch milliseconds.
    pub cutoff_ms: u64,
    /// Preserve the newest rows, including incomplete ones, in insertion order.
    pub keep: usize,
    /// None for offsets. Valkey archives a single transfer per transaction.
    pub ttl_secs: Option<u32>,
}

// The retained tail is computed before filtering. The boundary becomes NULL
// if the table has no older rows. Unsigned times compare as big-endian blobs
// only after checking their lengths. Reject any replay publication.
const INBOX: &str = "
SELECT i.id FROM inbox i
WHERE i.id <= (SELECT id FROM inbox ORDER BY id DESC LIMIT 1 OFFSET ?1)
  AND i.stage=?3 AND i.path='' AND i.output IS NOT NULL
  AND i.transfer NOT IN (SELECT context FROM incidents)
  AND i.publication NOT IN (SELECT context FROM incidents)
  AND i.publication NOT IN (SELECT publication FROM assemblies)
  AND i.transfer NOT IN (SELECT subject FROM audit)
  AND (?5 IS NULL OR 1+(SELECT count(*) FROM outbox WHERE inbox_id=i.id)<=?5)
  AND EXISTS (SELECT 1 FROM outbox o WHERE o.inbox_id=i.id AND o.seq=i.seq AND o.stage=i.stage)
  AND NOT EXISTS (
    SELECT 1 FROM outbox o WHERE o.inbox_id=i.id AND (
      o.ack<>1 OR o.publication<>i.publication OR o.event IN (SELECT context FROM incidents)
      OR o.stage NOT IN ('READY','DELIVERED',?3)
      OR length(o.seq)<>8 OR o.seq>i.seq OR o.seq=zeroblob(8)
      OR length(o.observed)<>8 OR o.observed>=?2))
ORDER BY i.id LIMIT ?4";

// One confirmed broadcast, no S3 binding, no targeted retry or audit request.
// Count all recipients, including those still at READY, then require a positive
// last receipt per recipient. A negative or contradictory past event vetoes GC.
pub(crate) const SENT: &str = "
SELECT t.id FROM transfers t JOIN publications p ON p.transfer=t.id AND p.target=''
WHERE t.rowid <= (SELECT rowid FROM transfers ORDER BY rowid DESC LIMIT 1 OFFSET ?1)
  AND t.stage='PUBLISHED' AND p.confirmed=1
  AND NOT EXISTS (SELECT 1 FROM publications WHERE transfer=t.id AND target<>'')
  AND NOT EXISTS (SELECT 1 FROM uploads WHERE publication=p.id)
  AND t.id NOT IN (SELECT transfer FROM replays)
  AND t.id NOT IN (SELECT context FROM incidents)
  AND p.id NOT IN (SELECT context FROM incidents)
  AND (?6 IS NULL OR t.id=?6)
  AND t.id NOT IN (SELECT subject FROM audit
      WHERE ?7 IS NULL OR operation<>?7 OR result<>'STARTED')
  AND lower(hex(t.id)) NOT IN (SELECT substr(operation,7,32) FROM audit WHERE operation LIKE 'retry/%')
  AND (?5 IS NULL OR 2+(SELECT count(*) FROM received_events WHERE transfer=t.id)<=?5)
  AND (SELECT count(DISTINCT recipient) FROM received_events WHERE transfer=t.id)=?3
  AND NOT EXISTS (
    SELECT 1 FROM received_events e WHERE e.transfer=t.id AND (
      e.publication<>p.id OR e.reason<>0 OR e.stage NOT IN (1,2,3)
      OR e.event IN (SELECT context FROM incidents)
      OR length(e.seq)<>8 OR e.seq=zeroblob(8)
      OR length(e.created)<>8 OR e.created>=?2 OR length(e.observed)<>8 OR e.observed>=?2
      OR EXISTS (SELECT 1 FROM received_events prev WHERE prev.transfer=e.transfer
          AND prev.recipient=e.recipient AND prev.seq<e.seq AND prev.stage>e.stage)
      OR (e.stage=1 AND NOT EXISTS (SELECT 1 FROM received_events success
          WHERE success.transfer=e.transfer AND success.recipient=e.recipient
            AND success.seq>e.seq AND success.stage IN (2,3)))))
ORDER BY t.rowid LIMIT ?4";

fn retire(tx: &Transaction<'_>, p: HistoryPolicy) -> Result<usize> {
    let limit = if p.ttl_secs.is_some() { 1 } else { 64 };
    // Include the inbox row or the transfer and broadcast rows in the
    // Valkey limit. Leave oversized groups intact and continue scanning.
    let rows = p.ttl_secs.map(|_| crate::backend::MAX_HISTORY_ROWS as i64);
    let cutoff = p.cutoff_ms.to_be_bytes();
    let keep = i64::try_from(p.keep).map_err(|_| Error::Conflict("history window too large"))?;
    if p.recipient {
        let stage = if p.archived { "ARCHIVED" } else { "DELIVERED" };
        let ids = tx
            .prepare(INBOX)?
            .query_map(params![keep, cutoff, stage, limit, rows], |r| {
                r.get::<_, i64>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut events = tx.prepare("DELETE FROM outbox WHERE inbox_id=?1")?;
        let mut inbox = tx.prepare("DELETE FROM inbox WHERE id=?1")?;
        for id in &ids {
            events.execute([id])?;
            inbox.execute([id])?;
        }
        Ok(ids.len())
    } else {
        if p.recipients == 0 {
            return Err(Error::Conflict("history requires known recipients"));
        }
        let recipients = i64::try_from(p.recipients)
            .map_err(|_| Error::Conflict("history recipient count too large"))?;
        let ids = tx
            .prepare(SENT)?
            .query_map(
                params![
                    keep,
                    cutoff,
                    recipients,
                    limit,
                    rows,
                    None::<Id>,
                    None::<String>
                ],
                |r| r.get::<_, Id>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut events = tx.prepare("DELETE FROM received_events WHERE transfer=?1")?;
        let mut publications = tx.prepare("DELETE FROM publications WHERE transfer=?1")?;
        let mut transfers = tx.prepare("DELETE FROM transfers WHERE id=?1")?;
        for id in &ids {
            events.execute([id])?;
            publications.execute([id])?;
            transfers.execute([id])?;
        }
        Ok(ids.len())
    }
}

impl Journal {
    /// Retire completed metadata only. Never removes spool or delivered files.
    pub fn retire_history(&self, policy: HistoryPolicy) -> Result<usize> {
        if self.is_remote() {
            return self.remote(|tx| crate::remote::history::retire(tx, policy));
        }
        self.call(move |db| {
            db.ensure_history_backend(policy.ttl_secs)?;
            let tx = db.transaction()?;
            if tx
                .prepare("SELECT 1 FROM positions WHERE next_safe<>committed")?
                .exists([])?
            {
                return Ok(0);
            }
            let count = retire(&tx, policy)?;
            tx.commit()?;
            Ok(count)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Backend;

    fn policy(recipient: bool) -> HistoryPolicy {
        HistoryPolicy {
            recipient,
            archived: false,
            recipients: 2,
            cutoff_ms: 256,
            keep: 0,
            ttl_secs: None,
        }
    }

    fn remaining(j: &Journal, recipient: bool) -> Result<Vec<i64>> {
        j.call(move |db| {
            let query = if recipient {
                "SELECT id FROM inbox ORDER BY id"
            } else {
                "SELECT rowid FROM transfers ORDER BY rowid"
            };
            Ok(db
                .prepare(query)?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    fn deliveries(j: &Journal, n: i64) -> Result<()> {
        j.call(move |db| {
            db.execute(
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<?1)
                 INSERT INTO inbox(id,route,sender,transfer,recipient,publication,revision,name,size,digest,path,stage,output,seq)
                 SELECT x,'route','sender',randomblob(16),'a',randomblob(16),zeroblob(8),'f',zeroblob(8),
                        zeroblob(32),'','DELIVERED','out',x'0000000000000002' FROM n", [n])?;
            db.execute_batch(
                "INSERT INTO outbox SELECT randomblob(16),id,publication,'READY',x'0000000000000001',zeroblob(8),1 FROM inbox;
                 INSERT INTO outbox SELECT randomblob(16),id,publication,stage,seq,x'00000000000000ff',1 FROM inbox;")?;
            Ok(())
        })
    }

    #[test]
    fn only_acknowledged_moved_deliveries_with_committed_positions() -> Result<()> {
        let j = Journal::alternative("history", true, Backend::Offsets)?;
        deliveries(&j, 11)?;
        j.call(|db| {
            db.execute_batch(
                "UPDATE outbox SET ack=0 WHERE inbox_id=2 AND stage='READY';
                 UPDATE inbox SET path='private' WHERE id=3;
                 UPDATE outbox SET observed=x'0000000000000100' WHERE inbox_id=4 AND stage='READY';
                 UPDATE outbox SET observed=x'01' WHERE inbox_id=5;
                 UPDATE inbox SET stage='ARCHIVED' WHERE id=6;
                 UPDATE outbox SET stage='ARCHIVED' WHERE inbox_id=6 AND stage='DELIVERED';
                 UPDATE inbox SET stage='UNCERTAIN' WHERE id=7;
                 UPDATE outbox SET publication=randomblob(16) WHERE inbox_id=8;
                 DELETE FROM outbox WHERE inbox_id=9 AND stage='DELIVERED';
                 INSERT INTO incidents(context,reason,observed) SELECT publication,'conflict',zeroblob(8) FROM inbox WHERE id=10;
                 INSERT INTO positions VALUES('c','g','t',0,zeroblob(8),2,1,1);")?;
            Ok(())
        })?;
        let mut p = policy(true);
        assert_eq!(j.retire_history(p)?, 0);
        j.call(|db| Ok(db.execute_batch("UPDATE positions SET committed=next_safe;")?))?;
        p.keep = 1;
        assert_eq!(j.retire_history(p)?, 1);
        assert_eq!(remaining(&j, true)?, (2..=11).collect::<Vec<_>>());
        p.archived = true;
        assert_eq!(j.retire_history(p)?, 1);
        assert_eq!(remaining(&j, true)?, [2, 3, 4, 5, 7, 8, 9, 10, 11]);
        assert_eq!(j.pending_counts()?.1, 1);
        Ok(())
    }

    #[test]
    fn published_needs_all_recipients_and_no_dispute_retry_or_object() -> Result<()> {
        let j = Journal::alternative("history", true, Backend::Offsets)?;
        j.call(|db| {
            db.execute_batch(
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<15)
                 INSERT INTO transfers SELECT randomblob(16),'route',zeroblob(8),'sender','source','spool/'||x,
                     zeroblob(32),zeroblob(8),'PUBLISHED' FROM n;
                 INSERT INTO publications SELECT randomblob(16),id,'',x'01',1 FROM transfers ORDER BY rowid;
                 INSERT INTO received_events SELECT randomblob(16),id,transfer,'a',0,zeroblob(8),zeroblob(8),
                     x'0000000000000001',1,0 FROM publications ORDER BY rowid;
                 INSERT INTO received_events SELECT randomblob(16),id,transfer,'a',0,zeroblob(8),x'00000000000000ff',
                     x'0000000000000002',2,0 FROM publications WHERE rowid<>2 ORDER BY rowid;
                 INSERT INTO received_events SELECT randomblob(16),id,transfer,'b',0,zeroblob(8),zeroblob(8),
                     x'0000000000000001',3,0 FROM publications WHERE rowid<>3;
                 UPDATE transfers SET stage='PUBLISHING' WHERE rowid=4;
                 UPDATE publications SET confirmed=0 WHERE rowid=5;
                 INSERT INTO uploads(publication,object_key,status) SELECT id,'key','OBJECT_READY' FROM publications WHERE rowid=6;
                 INSERT INTO replays(id,transfer,recipient) SELECT randomblob(16),id,'a' FROM transfers WHERE rowid=7;
                 INSERT INTO incidents(context,reason,observed) SELECT id,'receipt conflict',zeroblob(8) FROM transfers WHERE rowid=8;
                 INSERT INTO audit(subject,operation,result,actor,observed)
                     SELECT randomblob(16),'retry/'||lower(hex(id))||'/a/why','STARTED','operator',zeroblob(8) FROM transfers WHERE rowid=9;
                 UPDATE received_events SET stage=5,reason=1 WHERE rowid=10;
                 UPDATE received_events SET created=x'0000000000000100' WHERE rowid=11;
                 UPDATE received_events SET observed=x'8000000000000000' WHERE rowid=12;
                 UPDATE received_events SET created=x'00' WHERE rowid=13;
                 UPDATE received_events SET stage=3 WHERE rowid=14;")?;
            Ok(())
        })?;
        let mut p = policy(false);
        p.keep = 1;
        assert_eq!(j.retire_history(p)?, 1);
        assert_eq!(remaining(&j, false)?, (2..=15).collect::<Vec<_>>());
        p.keep = 0;
        assert_eq!(j.retire_history(p)?, 1);
        assert_eq!(j.retire_history(p)?, 0);
        assert_eq!(remaining(&j, false)?, (2..=14).collect::<Vec<_>>());
        assert!(
            j.retire_history(HistoryPolicy { recipients: 0, ..p })
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn batch_limits_and_backend_guard() -> Result<()> {
        let root = tempfile::tempdir()?;
        let ttl = HistoryPolicy {
            ttl_secs: Some(60),
            ..policy(true)
        };
        for j in [
            Journal::create(&root.path().join("db"), "history")?,
            Journal::alternative("history", true, Backend::Fjall(&root.path().join("kv")))?,
        ] {
            assert!(j.retire_history(policy(true)).is_err());
            assert!(j.retire_history(ttl).is_err());
        }
        let j = Journal::alternative("history", true, Backend::Offsets)?;
        deliveries(&j, 66)?;
        assert!(j.retire_history(ttl).is_err());
        // Exercise the Valkey selection limit without a network or a durable change.
        j.call(move |db| {
            let tx = db.transaction()?;
            assert_eq!(retire(&tx, ttl)?, 1);
            Ok(())
        })?;
        assert_eq!(j.retire_history(policy(true))?, 64);
        assert_eq!(remaining(&j, true)?, [65, 66]);
        Ok(())
    }
}
