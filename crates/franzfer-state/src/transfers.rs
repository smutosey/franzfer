use crate::{Error, Journal, Result, remote::transfers as remote};
use franzfer_core::protocol::Id;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transfer {
    pub id: Id,
    pub route: String,
    pub revision: u64,
    pub sender: String,
    pub source: String,
    pub spool: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedPlan {
    pub id: Id,
    pub digest: [u8; 32],
    pub size: u64,
    pub publication_id: Id,
    pub plan: Vec<u8>,
}

fn capture(db: &Connection, id: Id, digest: [u8; 32], size: u64) -> Result<bool> {
    let args = params![id, digest, size.to_be_bytes()];
    if db.execute(
        "UPDATE transfers SET digest=?2,size=?3,stage='CAPTURED' WHERE id=?1 AND stage='CLAIM_INTENT'",
        args,
    )? == 1 {
        return Ok(true);
    }
    let same = db
        .query_row(
            "SELECT digest=?2 AND size=?3 FROM transfers WHERE id=?1",
            args,
            |r| r.get::<_, bool>(0),
        )
        .optional()?;
    if same != Some(true) {
        return Err(Error::Conflict("snapshot differs or is missing"));
    }
    Ok(false)
}

fn store_plan(tx: &Transaction<'_>, id: Id, publication_id: Id, plan: &[u8]) -> Result<bool> {
    if plan.is_empty() {
        return Err(Error::Conflict("empty publication plan"));
    }
    let args = params![id, publication_id, plan];
    if tx.execute(
        "UPDATE transfers SET stage='PLANNED' WHERE id=?1 AND stage='CAPTURED'",
        [id],
    )? == 0
    {
        let same = tx
            .query_row(
                "SELECT id=?2 AND plan=?3 FROM publications WHERE transfer=?1 AND target=''",
                args,
                |r| r.get::<_, bool>(0),
            )
            .optional()?;
        if same != Some(true) {
            return Err(Error::Conflict("conflicting plan or transfer not captured"));
        }
        return Ok(false);
    }
    tx.execute(
        "INSERT INTO publications(transfer,id,plan) VALUES(?1,?2,?3)",
        args,
    )?;
    Ok(true)
}

fn verify_revision(
    db: &Connection,
    route: &str,
    revision: [u8; 8],
    digest: [u8; 32],
) -> Result<()> {
    let previous: Option<[u8; 32]> = db
        .query_row(
            "SELECT digest FROM routes WHERE route=?1 AND revision=?2",
            params![route, revision],
            |r| r.get(0),
        )
        .optional()?;
    match previous {
        None => Err(Error::Conflict("missing route revision")),
        Some(old) if old != digest => Err(Error::Conflict("route revision changed")),
        Some(_) => Ok(()),
    }
}

impl Journal {
    /// A claim can still be in the input directory. Completed publications
    /// have their own retention policy and need no snapshot to resume sending.
    pub fn pending_snapshot_count(&self) -> Result<i64> {
        self.call(|db| {
            Ok(db.query_row(
                "SELECT count(*) FROM transfers WHERE stage IN ('CAPTURED','PLANNED','PUBLISHING')",
                [],
                |r| r.get(0),
            )?)
        })
    }

    /// Validate a page of sender snapshots and count those needed for recovery.
    pub fn verify_spool_batch(
        &self,
        route: &str,
        revision: u64,
        sender: &str,
        files: Vec<(Id, String, u64)>,
    ) -> Result<i64> {
        let route = route.to_owned();
        let sender = sender.to_owned();
        self.call(move |db| {
            let mut pending = 0;
            let mut query = db.prepare_cached(
                "SELECT stage IN ('CAPTURED','PLANNED','PUBLISHING') FROM transfers
                 WHERE id=?1 AND route=?2 AND revision=?3 AND sender=?4 AND spool=?5
                   AND ((stage='CLAIM_INTENT' AND size IS NULL) OR size=?6)",
            )?;
            for (id, path, size) in files {
                let needed: Option<bool> = query
                    .query_row(
                        params![
                            id,
                            route,
                            revision.to_be_bytes(),
                            sender,
                            path,
                            size.to_be_bytes()
                        ],
                        |row| row.get(0),
                    )
                    .optional()?;
                pending += i64::from(
                    needed.ok_or(Error::Conflict("untracked or inconsistent spool snapshot"))?,
                );
            }
            Ok(pending)
        })
    }

    pub fn transfer(&self, id: Id) -> Result<Transfer> {
        if self.is_remote() {
            return self.remote(move |tx| remote::transfer(tx, id));
        }
        self.call(move |db| {
            Ok(db.query_row(
                "SELECT route,revision,sender,source,spool FROM transfers WHERE id=?1",
                [id],
                |r| {
                    Ok(Transfer {
                        id,
                        route: r.get(0)?,
                        revision: u64::from_be_bytes(r.get(1)?),
                        sender: r.get(2)?,
                        source: r.get(3)?,
                        spool: r.get(4)?,
                    })
                },
            )?)
        })
    }
    /// Reopen an initialized SQLite route without ever creating a missing binding.
    pub fn verify_sqlite_route(&self, route: &str, revision: u64, digest: [u8; 32]) -> Result<()> {
        let route = route.to_owned();
        self.call(move |db| verify_revision(db, &route, revision.to_be_bytes(), digest))
    }

    pub fn bind_route(&self, route: &str, revision: u64, digest: [u8; 32]) -> Result<bool> {
        if self.is_remote() {
            return self.remote(move |tx| remote::bind_route(tx, route, revision, digest));
        }
        let route = route.to_owned();
        self.autocommit(move |db| {
            let revision = revision.to_be_bytes();
            if db.execute(
                "INSERT INTO routes VALUES(?1,?2,?3) ON CONFLICT(route,revision) DO NOTHING",
                params![route, revision, digest],
            )? == 1
            {
                return Ok(true);
            }
            verify_revision(db, &route, revision, digest)?;
            Ok(false)
        })
    }

    pub fn claim(&self, t: Transfer) -> Result<bool> {
        if self.is_remote() {
            return self.remote(move |tx| remote::claim(tx, t));
        }
        self.autocommit(move |db| {
            let args = params![t.id, t.route, t.revision.to_be_bytes(), t.sender, t.source, t.spool];
            if db.execute("INSERT INTO transfers(id,route,revision,sender,source,spool,stage) VALUES(?1,?2,?3,?4,?5,?6,'CLAIM_INTENT') ON CONFLICT(id) DO NOTHING", args)? == 1 {
                return Ok(true);
            }
            if !db.query_row("SELECT route=?2 AND revision=?3 AND sender=?4 AND source=?5 AND spool=?6 FROM transfers WHERE id=?1", args, |r| r.get::<_, bool>(0))? {
                return Err(Error::Conflict("transfer ID conflict"));
            }
            Ok(false)
        })
    }

    /// Reserve new transfers only. Even an identical existing claim aborts the batch.
    pub fn claim_batch(&self, transfers: Vec<Transfer>) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| remote::claim_batch(tx, transfers));
        }
        self.call(move |db| {
            let tx = db.transaction()?;
            {
                let mut insert = tx.prepare(
                    "INSERT INTO transfers(id,route,revision,sender,source,spool,stage)
                     VALUES(?1,?2,?3,?4,?5,?6,'CLAIM_INTENT')",
                )?;
                for t in transfers {
                    insert.execute(params![
                        t.id,
                        t.route,
                        t.revision.to_be_bytes(),
                        t.sender,
                        t.source,
                        t.spool
                    ])?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Commit the whole batch or none of it. Exact retries preserve existing stages.
    pub fn plan_batch(&self, plans: Vec<CapturedPlan>) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| remote::plan_batch(tx, plans));
        }
        self.call(move |db| {
            let tx = db.transaction()?;
            for p in plans {
                capture(&tx, p.id, p.digest, p.size)?;
                store_plan(&tx, p.id, p.publication_id, &p.plan)?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    pub fn captured(&self, id: Id, digest: [u8; 32], size: u64) -> Result<bool> {
        if self.is_remote() {
            return self.remote(move |tx| remote::capture(tx, id, digest, size));
        }
        self.autocommit(move |db| capture(db, id, digest, size))
    }

    /// Persist the snapshot and its first publication together. Also resumes an
    /// existing CAPTURED job. An identical stored plan returns false.
    pub fn captured_plan(
        &self,
        id: Id,
        digest: [u8; 32],
        size: u64,
        publication_id: Id,
        plan: Vec<u8>,
    ) -> Result<bool> {
        if self.is_remote() {
            return self.remote(move |tx| {
                remote::capture(tx, id, digest, size)?;
                remote::store_plan(tx, id, publication_id, plan)
            });
        }
        self.call(move |db| {
            let tx = db.transaction()?;
            capture(&tx, id, digest, size)?;
            let inserted = store_plan(&tx, id, publication_id, &plan)?;
            tx.commit()?;
            Ok(inserted)
        })
    }

    pub fn stage(&self, id: Id) -> Result<Option<String>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::stage(tx, id));
        }
        self.call(move |db| {
            Ok(db
                .query_row("SELECT stage FROM transfers WHERE id=?1", [id], |r| {
                    r.get(0)
                })
                .optional()?)
        })
    }

    pub fn unfinished(&self) -> Result<Vec<Transfer>> {
        if self.is_remote() {
            return self.remote(remote::unfinished);
        }
        self.call(|db| {
            let mut query = db.prepare("SELECT id,route,revision,sender,source,spool FROM transfers WHERE stage IN ('CLAIM_INTENT','CAPTURED','PLANNED','PUBLISHING') ORDER BY rowid")?;
            Ok(query
                .query_map([], |r| {
                    Ok(Transfer {
                        id: r.get(0)?,
                        route: r.get(1)?,
                        revision: u64::from_be_bytes(r.get(2)?),
                        sender: r.get(3)?,
                        source: r.get(4)?,
                        spool: r.get(5)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    /// The immutable plan itself is the durable publication job.
    pub fn plan(&self, id: Id, publication_id: Id, plan: Vec<u8>) -> Result<bool> {
        if self.is_remote() {
            return self.remote(move |tx| remote::store_plan(tx, id, publication_id, plan));
        }
        self.call(move |db| {
            let tx = db.transaction()?;
            let inserted = store_plan(&tx, id, publication_id, &plan)?;
            tx.commit()?;
            Ok(inserted)
        })
    }

    pub fn plan_for(&self, id: Id) -> Result<Option<(Id, Vec<u8>)>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::plan_for(tx, id));
        }
        self.call(move |db| {
            Ok(db
                .query_row(
                    "SELECT id,plan FROM publications WHERE transfer=?1 AND target=''",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?)
        })
    }

    pub fn published(&self, id: Id, publication_id: Id) -> Result<bool> {
        Ok(self.published_batch(vec![(id, publication_id)])? != 0)
    }

    /// Only broker-acknowledged originals may be included. A conflicting
    /// publication rolls back the entire group. Exact retries are no-ops.
    pub fn published_batch(&self, publications: Vec<(Id, Id)>) -> Result<usize> {
        if self.is_remote() {
            return self.remote(move |tx| remote::published_batch(tx, publications));
        }
        self.call(move |db| {
            let tx = db.transaction()?;
            let mut changed = 0;
            for (id, publication_id) in publications {
                let args = params![id, publication_id];
                let confirmed = tx
                    .query_row(
                        "SELECT confirmed FROM publications WHERE transfer=?1 AND id=?2 AND target=''",
                        args,
                        |r| r.get::<_, bool>(0),
                    )
                    .optional()?;
                match confirmed {
                    Some(true) => continue,
                    Some(false) => {}
                    None => return Err(Error::Conflict("unknown publication")),
                }
                if tx.execute(
                    "UPDATE transfers SET stage='PUBLISHED' WHERE id=?1 AND stage IN ('PLANNED','PUBLISHING')",
                    [id],
                )? != 1 {
                    return Err(Error::Conflict("unexpected publication stage"));
                }
                tx.execute("UPDATE publications SET confirmed=1 WHERE transfer=?1 AND id=?2", args)?;
                changed += 1;
            }
            tx.commit()?;
            Ok(changed)
        })
    }
}

impl Journal {
    /// An unconfirmed publication joined with this version is the durable Claim outbox.
    pub fn object_ready(
        &self,
        id: Id,
        publication: Id,
        key: String,
        version: String,
    ) -> Result<()> {
        self.object_ready_batch(vec![(id, publication, key, version)])
    }

    pub fn object_ready_batch(&self, bindings: Vec<(Id, Id, String, String)>) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| remote::object_ready_batch(tx, bindings));
        }
        self.call(move|db|{
            let tx=db.transaction()?;
            for (id, publication, key, version) in bindings {
            if key.is_empty() || version.is_empty() || version == "null" {
                return Err(Error::Conflict("invalid S3 binding"));
            }
            let args=params![publication,key,version,id];
            tx.execute("INSERT INTO uploads(publication,object_key,version_id,status)
            SELECT id,?2,?3,'OBJECT_READY' FROM publications WHERE id=?1 AND transfer=?4 AND confirmed=0
            ON CONFLICT(publication) DO NOTHING",args)?;
            let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM uploads JOIN publications ON publication=id WHERE publication=?1 AND object_key=?2 AND version_id=?3 AND transfer=?4)",args,|r|r.get(0))?;
            if !valid{return Err(Error::Conflict("object binding changed"));}
            tx.execute("UPDATE transfers SET stage='PUBLISHING' WHERE id=?1 AND stage='PLANNED'",[id])?;
            }
            tx.commit()?;Ok(())
        })
    }

    /// Includes transfers whose local snapshot has already been removed.
    pub fn object_inventory(&self) -> Result<Vec<(Id, String, String)>> {
        if self.is_remote() {
            return self.remote(remote::object_inventory);
        }
        self.call(|db| {
            let mut query = db.prepare("SELECT transfer, object_key, version_id FROM uploads JOIN publications ON id=publication")?;
            Ok(query.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn object_version(&self, id: Id, key: String) -> Result<Option<String>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::object_version(tx, id, &key));
        }
        self.call(move|db|Ok(db.query_row("SELECT version_id FROM uploads JOIN publications ON id=publication WHERE transfer=?1 AND object_key=?2",params![id,key],|r|r.get(0)).optional()?))
    }

    pub fn incident(&self, context: Vec<u8>, reason: String, now: u64) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| remote::incident(tx, context, reason, now));
        }
        self.autocommit(move|db|{
            db.execute("INSERT INTO incidents(context,reason,observed) SELECT ?1,?2,?3 WHERE NOT EXISTS(SELECT 1 FROM incidents WHERE context=?1 AND reason=?2)",params![context,reason,now.to_be_bytes()])?;
            Ok(())
        })
    }
}

impl Journal {
    pub fn start_request(
        &self,
        id: Id,
        operation: String,
        actor: String,
        now: u64,
    ) -> Result<Option<String>> {
        if self.is_remote() {
            return self.remote(move |tx| remote::start_request(tx, id, operation, actor, now));
        }
        self.call(move|db|{
            let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let previous:Option<(String,String,String)>=tx.query_row("SELECT operation,actor,result FROM audit WHERE subject=?1 ORDER BY id DESC LIMIT 1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            if let Some((op,owner,result))=previous{
                if op!=operation || owner!=actor{return Err(Error::Conflict("conflicting request ID"))}
                return Ok(Some(result))
            }
            tx.execute("INSERT INTO audit(subject,operation,result,actor,observed) VALUES(?1,?2,'STARTED',?3,?4)",params![id,operation,actor,now.to_be_bytes()])?;
            tx.commit()?;Ok(None)
        })
    }
    pub fn end_request(&self, id: Id, success: bool, now: u64) -> Result<()> {
        if self.is_remote() {
            return self.remote(move |tx| remote::end_request(tx, id, success, now));
        }
        self.autocommit(move|db|{
            let count=db.execute("INSERT INTO audit(subject,operation,result,actor,observed)
                SELECT subject,operation,?2,actor,?3 FROM audit WHERE subject=?1 AND result='STARTED'
                AND NOT EXISTS(SELECT 1 FROM audit WHERE subject=?1 AND result<>'STARTED')",
                params![id,if success{"OK"}else{"UNKNOWN"},now.to_be_bytes()])?;
            if count!=1{return Err(Error::Conflict("unknown or closed operation"))} Ok(())
        })
    }
}
