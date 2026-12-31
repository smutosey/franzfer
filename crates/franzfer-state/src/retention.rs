//! Offline inspection. Keep the route locks until the operation completes.
use crate::{Error, Journal, Result, history::SENT};
use franzfer_core::protocol::names;
use franzfer_core::protocol::{Id, partition, valid_id};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use std::{collections::HashSet, path::Path};

pub struct Sender<'a> {
    pub owner: &'a str,
    pub route: &'a str,
    pub revision: u64,
    pub digest: [u8; 32],
    pub sender: &'a str,
    pub cluster: &'a str,
    pub partitions: u32,
    pub recipients: Vec<&'a str>,
}

pub struct Candidate {
    pub transfer: Id,
    pub publication: Id,
    pub spool: String,
    pub size: u64,
    pub digest: [u8; 32],
    pub plan: Vec<u8>,
}

pub fn candidates(
    path: &Path,
    scope: Sender<'_>,
    before_ms: u64,
    limit: usize,
) -> Result<Vec<Candidate>> {
    select(path, scope, before_ms, limit, None)
}

/// Recheck all holds for exactly one transfer. Only an existing intent for
/// this same operation may be resumed. The sender holds all directory locks.
pub fn retirement_candidate(
    path: &Path,
    scope: Sender<'_>,
    before_ms: u64,
    id: Id,
    operation: &str,
) -> Result<Candidate> {
    select(path, scope, before_ms, 1, Some((id, operation)))?
        .pop()
        .ok_or(Error::Conflict("transfer is not eligible for retirement"))
}

impl Journal {
    pub fn spool_retirement(&self, transfer: Id) -> Result<Option<(String, String, String)>> {
        self.call(move |db| {
            Ok(db
                .query_row(
                    "SELECT operation,actor,result FROM audit WHERE subject=?1
                 AND operation LIKE 'retire/%' ORDER BY id DESC LIMIT 1",
                    [transfer],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?)
        })
    }
}

fn select(
    path: &Path,
    scope: Sender<'_>,
    before_ms: u64,
    limit: usize,
    selected: Option<(Id, &str)>,
) -> Result<Vec<Candidate>> {
    let mut recipients = HashSet::new();
    if !(1..=128).contains(&limit)
        || before_ms == 0
        || scope.partitions == 0
        || scope.recipients.is_empty()
        || !scope
            .recipients
            .iter()
            .all(|r| valid_id(r) && recipients.insert(*r))
    {
        return Err(Error::Conflict("invalid retention scope or limit"));
    }
    // Do not call Journal::open (migrations) or use immutable=1 (live WAL).
    let mut db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let tx = db.transaction()?;
    if tx.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))? != 5
        || tx.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))? != "wal"
        || tx.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))? != "ok"
        || !tx
            .prepare(
                "SELECT 1 FROM storage, routes WHERE singleton=1 AND id=?1
             AND route=?2 AND revision=?3 AND digest=?4",
            )?
            .exists(params![
                scope.owner,
                scope.route,
                scope.revision.to_be_bytes(),
                scope.digest
            ])?
    {
        return Err(Error::Conflict("invalid retention journal or route"));
    }
    // A quarantined Kafka record may have no trustworthy transfer ID.
    if tx.prepare("SELECT 1 FROM incidents")?.exists([])? {
        return Err(Error::Conflict(
            "resolve journal incidents before retention review",
        ));
    }
    let group = names::receipt_group(scope.route, scope.sender);
    let topics: Vec<_> = scope
        .recipients
        .iter()
        .map(|r| names::receipt(scope.route, r))
        .collect();
    let mut positions = tx.prepare(
        "SELECT count(*) FROM positions WHERE cluster=?1 AND consumer_group=?2 AND topic=?3
         AND partition>=0 AND partition<?4 AND next_safe=committed AND committed>=0
         AND length(generation)=8 AND generation>zeroblob(8)",
    )?;
    let total: i64 = tx.query_row("SELECT count(*) FROM positions", [], |r| r.get(0))?;
    if total != i64::from(scope.partitions) * topics.len() as i64 {
        return Err(Error::Conflict("unexpected receipt positions"));
    }
    for topic in &topics {
        let valid: u32 = positions.query_row(
            params![scope.cluster, group, topic, scope.partitions],
            |r| r.get(0),
        )?;
        if valid != scope.partitions {
            return Err(Error::Conflict("missing or uncommitted receipt positions"));
        }
    }
    // SENT verifies every event and counts distinct recipients. Check their
    // identities too, and require a broker ACK on the actual receipt partition.
    let mut positive = tx.prepare(
        "SELECT 1 FROM received_events e JOIN positions p ON p.topic=?3 AND p.partition=?4
         WHERE e.transfer=?1 AND e.recipient=?2 AND e.stage IN (2,3)
           AND p.committed>0 AND p.broker_ack_seen=1",
    )?;
    let mut details = tx.prepare(
        "SELECT p.id,t.spool,t.size,t.digest,p.plan FROM transfers t
         JOIN publications p ON p.transfer=t.id AND p.target=''
         WHERE t.id=?1 AND t.route=?2 AND t.revision=?3 AND t.sender=?4",
    )?;
    let mut query = tx.prepare(SENT)?;
    let mut rows = query.query(params![
        0,
        before_ms.to_be_bytes(),
        topics.len() as i64,
        limit as i64,
        None::<i64>,
        selected.map(|s| s.0),
        selected.map(|s| s.1)
    ])?;
    let mut result = Vec::new();
    'transfer: while let Some(row) = rows.next()? {
        let id: Id = row.get(0)?;
        let part = partition(&id, scope.partitions).ok_or(Error::Conflict("invalid partition"))?;
        for (recipient, topic) in scope.recipients.iter().zip(&topics) {
            if !positive.exists(params![id, recipient, topic, part])? {
                continue 'transfer;
            }
        }
        result.push(details.query_row(
            params![id, scope.route, scope.revision.to_be_bytes(), scope.sender],
            |r| {
                Ok(Candidate {
                    transfer: id,
                    publication: r.get(0)?,
                    spool: r.get(1)?,
                    size: u64::from_be_bytes(r.get(2)?),
                    digest: r.get(3)?,
                    plan: r.get(4)?,
                })
            },
        )?);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sender() -> Sender<'static> {
        Sender {
            owner: "owner",
            route: "r",
            revision: 1,
            digest: [0; 32],
            sender: "s",
            cluster: "c",
            partitions: 1,
            recipients: vec!["a", "b"],
        }
    }

    #[test]
    fn r3_10_only_closed_originals_with_the_exact_recipients_in_wal() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("journal.sqlite");
        let j = Journal::create(&path, "owner")?;
        j.bind_route("r", 1, [0; 32])?;
        j.call(|db| {
            db.execute_batch(
                "INSERT INTO positions VALUES
                 ('c','franzfer.v1.receipts.r.s','franzfer.v1.receipt.r.a',0,x'0000000000000001',20,20,1),
                 ('c','franzfer.v1.receipts.r.s','franzfer.v1.receipt.r.b',0,x'0000000000000001',20,20,1);
                 WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<12)
                 INSERT INTO transfers SELECT randomblob(16),'r',x'0000000000000001','s','source',
                   'spool/'||x,zeroblob(32),zeroblob(8),'PUBLISHED' FROM n ORDER BY x;
                 INSERT INTO publications SELECT randomblob(16),id,'',x'01',1 FROM transfers ORDER BY rowid;
                 INSERT INTO received_events SELECT randomblob(16),id,transfer,'a',0,zeroblob(8),
                   zeroblob(8),x'0000000000000001',2,0 FROM publications ORDER BY rowid;
                 INSERT INTO received_events SELECT randomblob(16),id,transfer,'b',0,zeroblob(8),
                   zeroblob(8),x'0000000000000001',3,0 FROM publications WHERE rowid<>2 ORDER BY rowid;
                 UPDATE received_events SET recipient='wrong' WHERE rowid=3;
                 UPDATE received_events SET stage=1 WHERE rowid=4;
                 UPDATE received_events SET stage=5,reason=5 WHERE rowid=5;
                 UPDATE transfers SET stage='PLANNED' WHERE rowid=6;
                 UPDATE publications SET confirmed=0 WHERE rowid=7;
                 INSERT INTO replays(id,transfer,recipient) SELECT randomblob(16),id,'b' FROM transfers WHERE rowid=8;
                 INSERT INTO audit(subject,operation,result,actor,observed)
                   SELECT randomblob(16),'retry/'||lower(hex(id))||'/a/why','STARTED','operator',zeroblob(8)
                   FROM transfers WHERE rowid=9;
                 UPDATE received_events SET observed=x'000000000000000a' WHERE rowid=10;
                 UPDATE received_events SET publication=randomblob(16) WHERE rowid=11;"
            )?;
            Ok(())
        })?;
        // Keep the writer open: the last transactions are still in WAL.
        let inspect = || candidates(&path, sender(), 10, 128);
        assert_eq!(
            inspect()?
                .iter()
                .map(|r| r.spool.as_str())
                .collect::<Vec<_>>(),
            ["spool/1", "spool/12"]
        );
        assert_eq!(candidates(&path, sender(), 10, 1)?.len(), 1);
        for limit in [0, 129] {
            assert!(candidates(&path, sender(), 10, limit).is_err());
        }
        let mut wrong = sender();
        wrong.digest = [1; 32];
        assert!(candidates(&path, wrong, 10, 1).is_err());
        let change = |sql: &'static str| j.call(move |db| Ok(db.execute_batch(sql)?));
        change("UPDATE positions SET broker_ack_seen=0")?;
        assert!(inspect()?.is_empty());
        change("UPDATE positions SET broker_ack_seen=1,next_safe=21")?;
        assert!(inspect().is_err());
        change(
            "UPDATE positions SET next_safe=20; UPDATE positions SET topic='wrong' WHERE rowid=1",
        )?;
        assert!(inspect().is_err());
        change("UPDATE positions SET topic='franzfer.v1.receipt.r.a' WHERE rowid=1")?;
        assert_eq!(inspect()?.len(), 2);
        j.incident(b"unknown offset".to_vec(), "quarantined".into(), 1)?;
        assert!(inspect().is_err());
        Ok(())
    }

    #[test]
    fn r3_10_missing_or_old_database_is_never_created_or_migrated() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("journal.sqlite");
        assert!(candidates(&path, sender(), 10, 1).is_err());
        assert!(!path.exists());
        let db = Connection::open(&path)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA user_version=2;")?;
        assert!(candidates(&path, sender(), 10, 1).is_err());
        assert_eq!(
            db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?,
            2
        );
        Ok(())
    }
}
