//! Offline sender retention under the state, exchange and archive locks.
use crate::{
    archive,
    config::{Config, JournalBackend, Mode},
    fs, now, send,
};
use anyhow::{Context, Result, ensure};
use franzfer_core::{
    protocol::{Id, partition},
    sha256,
};
use franzfer_state::retention::{Candidate, Sender, candidates, retirement_candidate};
use serde_json::{Value, json};
use std::path::Path;

fn verify(c: &Config, root: &Path, row: &Candidate, before_ms: u64) -> Result<()> {
    verify_files(c, root, row, before_ms, false)
}

fn verify_files(
    c: &Config,
    root: &Path,
    row: &Candidate,
    before_ms: u64,
    resuming: bool,
) -> Result<()> {
    // Unknown fields or a different encoding disqualify an offline review
    // without changing what the sender can resume.
    let plan: send::Plan = serde_json::from_slice(&row.plan)?;
    ensure!(
        serde_json::to_vec(&plan)? == row.plan
            && !plan.object
            && plan.chunk == c.chunk_bytes
            && plan.created < before_ms
            && u32::try_from(plan.partition).ok() == partition(&row.transfer, c.partitions)
            && row.size <= c.max_file_bytes,
        "invalid or recent publication plan"
    );
    let name = format!("{}.bin", hex::encode(row.transfer));
    let spool = c.state.join("spool").join(name);
    ensure!(spool == Path::new(&row.spool), "unexpected spool path");
    let copy = archive::destination(
        root,
        row.transfer,
        c.archive_layout.map(|_| plan.created),
        false,
    )?;
    if resuming
        && std::fs::symlink_metadata(&spool)
            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
    {
        ensure!(
            send::input_length(&copy)? == row.size
                && sha256(fs::regular(&copy)?)? == (row.digest, row.size),
            "archive verification failed"
        );
        return Ok(());
    }
    ensure!(
        send::input_length(&spool)? == row.size && send::input_length(&copy)? == row.size,
        "invalid file length"
    );
    let spool = fs::regular(&spool)?;
    let copy = fs::regular(&copy)?;
    #[cfg(unix)]
    {
        // A bind mount can alias the same inode without increasing nlink.
        use std::os::unix::fs::MetadataExt;
        let (a, b) = (spool.metadata()?, copy.metadata()?);
        ensure!(
            (a.dev(), a.ino()) != (b.dev(), b.ino()),
            "archive aliases spool"
        );
    }
    for file in [spool, copy] {
        ensure!(
            sha256(file)? == (row.digest, row.size),
            "file digest mismatch"
        );
    }
    Ok(())
}

fn scope<'a>(c: &'a Config, owner: &'a str, before_ms: u64) -> Result<(&'a Path, Sender<'a>)> {
    ensure!(c.receipts, "sender retention requires delivery receipts");
    ensure!(
        c.recipient.is_none()
            && c.mode == Mode::KafkaOnly
            && c.kafka()
            && c.journal_backend == JournalBackend::Sqlite
            && !c.process_durability,
        "retention requires a Kafka-only sender with SQLite FULL"
    );
    ensure!(
        before_ms > 0 && before_ms <= now(),
        "invalid retention cutoff"
    );
    let root = c
        .sender_archive_dir
        .as_deref()
        .context("sender_archive_dir required")?;
    fs::root(root)?;
    fs::root(&c.state.join("spool"))?;
    fs::separate(&root.canonicalize()?, &c.state.canonicalize()?)?;
    let scope = Sender {
        owner,
        route: &c.route,
        revision: c.revision,
        digest: c.digest()?,
        sender: &c.sender,
        cluster: &c.cluster,
        partitions: c.partitions,
        recipients: c.recipients.iter().map(|r| r.id.as_str()).collect(),
    };
    Ok((root, scope))
}

pub fn dry_run(
    c: &Config,
    path: &Path,
    owner: &str,
    before_ms: u64,
    limit: usize,
) -> Result<Value> {
    let (root, scope) = scope(c, owner, before_ms)?;
    let rows = candidates(path, scope, before_ms, limit)?;
    let mut verified = Vec::new();
    for item in &rows {
        if verify(c, root, item, before_ms).is_ok() {
            verified.push(json!({
                "transfer": hex::encode(item.transfer),
                "publication": hex::encode(item.publication),
                "size": item.size,
                "sha256": hex::encode(item.digest),
            }));
        }
    }
    Ok(json!({
        "dry_run": true,
        "before_ms": before_ms,
        "limit": limit,
        "unverified": rows.len() - verified.len(),
        "candidates": verified,
    }))
}

/// A transfer can be retired only once, so its ID is also the audit subject.
/// If unlink or directory sync fails, the same request must recheck the holds
/// and archive before closing its durable STARTED record.
pub fn retire(
    c: &Config,
    path: &Path,
    owner: &str,
    before_ms: u64,
    transfer: Id,
    reason: &str,
) -> Result<Value> {
    let (root, scope) = scope(c, owner, before_ms)?;
    ensure!(
        !reason.trim().is_empty() && reason.len() <= 128 && !reason.chars().any(char::is_control),
        "invalid retirement reason"
    );
    let actor = crate::control::actor()?;
    let op = format!("retire/{before_ms}/{reason}");
    let journal = franzfer_state::Journal::open(path, owner)?;
    crate::storage::verify_route(c, &journal)?;
    let result = json!({"transfer":hex::encode(transfer),"retired":true});
    let previous = journal.spool_retirement(transfer)?;
    if let Some((old, who, status)) = &previous {
        ensure!(
            old == &op && who == &actor,
            "conflicting retirement request"
        );
        if status == "OK" {
            return Ok(result);
        }
        ensure!(status == "STARTED", "retirement requires reconciliation");
    }
    let row = retirement_candidate(path, scope, before_ms, transfer, &op)?;
    verify_files(c, root, &row, before_ms, previous.is_some())?;
    if previous.is_none() {
        ensure!(
            journal.start_request(transfer, op, actor, now())?.is_none(),
            "unexpected retirement request"
        );
    }
    let spool = c
        .state
        .join("spool")
        .join(format!("{}.bin", hex::encode(transfer)));
    #[cfg(test)]
    tests::barrier(c, "before")?;
    match std::fs::remove_file(spool) {
        Ok(()) => {}
        Err(e) if previous.is_some() && e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    #[cfg(test)]
    tests::barrier(c, "after")?;
    fs::sync(&c.state.join("spool"))?;
    journal.end_request(transfer, true, now())?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ArchiveLayout;
    use franzfer_core::protocol::{Body, Envelope, Reason, Stage};
    use franzfer_state::{Journal, Partition, Transfer};
    use std::{
        env, fs as disk,
        process::Command,
        thread,
        time::{Duration, Instant},
    };

    const ID: Id = [1; 16];
    const CONFIG: &str = "FRANZFER_TEST_RETIRE_CONFIG";
    const STOP: &str = "FRANZFER_TEST_RETIRE_STOP";

    pub(super) fn barrier(c: &Config, point: &str) -> Result<()> {
        if env::var(STOP).as_deref() == Ok(point) {
            disk::File::create_new(c.state.join("barrier"))?;
            thread::sleep(Duration::from_secs(60));
            anyhow::bail!("parent did not terminate retirement");
        }
        Ok(())
    }

    fn setup(dir: &Path) -> Result<Config> {
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        c.state = dir.join("state");
        c.archive_layout = Some(ArchiveLayout::UtcYmd);
        let root = dir.join("archive");
        c.sender_archive_dir = Some(root.clone());
        disk::create_dir(&root)?;
        disk::create_dir_all(c.state.join("spool"))?;
        let path = c.state.join("journal.sqlite");
        let j = Journal::create(&path, "owner")?;
        j.bind_route(&c.route, c.revision, c.digest()?)?;
        let id = [1; 16];
        let publication = [2; 16];
        let name = format!("{}.bin", hex::encode(id));
        let spool = c.state.join("spool").join(&name);
        disk::write(&spool, b"abc")?;
        let (digest, size) = sha256(&b"abc"[..])?;
        j.claim(Transfer {
            id,
            route: c.route.clone(),
            revision: c.revision,
            sender: c.sender.clone(),
            source: "private-name".into(),
            spool: spool.to_string_lossy().into_owned(),
        })?;
        let plan = send::Plan {
            created: 1,
            partition: 0,
            object: false,
            chunk: c.chunk_bytes,
        };
        j.captured_plan(id, digest, size, publication, serde_json::to_vec(&plan)?)?;
        j.published(id, publication)?;
        for (i, recipient) in c.recipients.iter().enumerate() {
            j.fence(
                Partition {
                    cluster: c.cluster.clone(),
                    group: format!("franzfer.v1.receipts.{}.{}", c.route, c.sender),
                    topic: format!("franzfer.v1.receipt.{}.{}", c.route, recipient.id),
                    partition: 0,
                },
                1,
                1,
            )?;
            j.record_receipt(Envelope {
                minor: 0,
                route: c.route.clone(),
                revision: c.revision,
                sender: c.sender.clone(),
                transfer_id: id,
                publication_id: publication,
                target: Some(recipient.id.clone()),
                created_ms: 2,
                body: Body::Receipt {
                    event_id: [3 + i as u8; 16],
                    seq: 1,
                    stage: Stage::Delivered,
                    reason: Reason::None,
                    sha256: digest,
                    observed_ms: 2,
                },
            })?;
        }
        drop(j);
        Ok(c)
    }

    #[test]
    fn r3_12_retire_spool_crash() -> Result<()> {
        let apply =
            |c: &Config| retire(c, &c.state.join("journal.sqlite"), "owner", 3, ID, "policy");
        if let Ok(config) = env::var(CONFIG) {
            apply(&serde_json::from_str(&config)?)?;
            anyhow::bail!("missed retirement barrier");
        }
        for stop in ["before", "after"] {
            let tmp = tempfile::tempdir()?;
            let c = setup(tmp.path())?;
            let db = c.state.join("journal.sqlite");
            let copy = archive::path(&c, c.sender_archive_dir.as_deref().unwrap(), ID, 1)?;
            let spool = c.state.join("spool").join(copy.file_name().unwrap());
            disk::write(&copy, b"abc")?;
            let mut child = Command::new(env::current_exe()?)
                .args(["--exact", "retention::tests::r3_12_retire_spool_crash"])
                .env(CONFIG, serde_json::to_string(&c)?)
                .env(STOP, stop)
                .spawn()?;
            let deadline = Instant::now() + Duration::from_secs(20);
            while !c.state.join("barrier").exists() {
                if let Some(status) = child.try_wait()? {
                    anyhow::bail!("{stop}: retirement exited early ({status})");
                }
                if Instant::now() >= deadline {
                    child.kill()?;
                    child.wait()?;
                    anyhow::bail!("{stop}: retirement barrier timeout");
                }
                thread::sleep(Duration::from_millis(10));
            }
            child.kill()?;
            assert!(!child.wait()?.success());
            assert!(c.state.join("journal.sqlite-wal").metadata()?.len() > 0);
            let status = || -> Result<String> {
                Ok(Journal::open(&db, "owner")?
                    .spool_retirement(ID)?
                    .unwrap()
                    .2)
            };
            assert_eq!(status()?, "STARTED");
            assert_eq!(spool.try_exists()?, stop == "before");
            assert_eq!(disk::read(&copy)?, b"abc");
            // Even after unlink the same request must recheck the independent copy.
            let held = tmp.path().join("held");
            disk::rename(&copy, &held)?;
            assert!(apply(&c).is_err());
            assert_eq!(status()?, "STARTED");
            assert_eq!(spool.try_exists()?, stop == "before");
            disk::rename(held, &copy)?;
            let result = apply(&c)?;
            assert_eq!(apply(&c)?, result);
            assert_eq!(status()?, "OK");
            assert!(!spool.try_exists()?);
            assert_eq!(disk::read(&copy)?, b"abc");
        }
        Ok(())
    }

    #[tokio::test]
    async fn r3_10_retirement_fences_retries_and_resumes_after_unlink() -> Result<()> {
        for cut in ["normal", "intent", "unlink", "retry"] {
            let tmp = tempfile::tempdir()?;
            let c = setup(tmp.path())?;
            let root = c.sender_archive_dir.as_deref().unwrap();
            let copy = archive::path(&c, root, ID, 1)?;
            let spool = c
                .state
                .join("spool")
                .join(format!("{}.bin", hex::encode(ID)));
            let db = c.state.join("journal.sqlite");
            let apply = || retire(&c, &db, "owner", 3, ID, "policy");
            assert!(apply().is_err());
            disk::write(&copy, b"bad")?;
            assert!(apply().is_err());
            disk::write(&copy, b"abc")?;
            assert!(retire(&c, &db, "owner", 2, ID, "policy").is_err());
            let j = Journal::open(&db, "owner")?;
            assert!(j.spool_retirement(ID)?.is_none());
            if cut == "retry" {
                j.start_request(
                    [9; 16],
                    format!("retry/{}/archive/hold", hex::encode(ID)),
                    crate::control::actor()?,
                    1,
                )?;
                drop(j);
                assert!(apply().is_err());
                assert_eq!(disk::read(&spool)?, b"abc");
                continue;
            }
            if cut != "normal" {
                j.start_request(ID, "retire/3/policy".into(), crate::control::actor()?, 1)?;
                if cut == "unlink" {
                    disk::remove_file(&spool)?;
                }
                let request = crate::control::Command::Retry {
                    transfer: ID,
                    recipient: "archive".into(),
                    request: [9; 16],
                    reason: "hold".into(),
                };
                assert!(
                    crate::control::apply(&c, &j, request)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("retirement")
                );
            }
            drop(j);
            let result = apply()?;
            assert_eq!(apply()?, result);
            assert!(retire(&c, &db, "owner", 3, ID, "changed").is_err());
            assert!(!spool.try_exists()?);
            assert_eq!(disk::read(copy)?, b"abc");
            assert_eq!(dry_run(&c, &db, "owner", 3, 32)?["candidates"], json!([]));
            let j = Journal::open(&db, "owner")?;
            assert_eq!(j.spool_retirement(ID)?.unwrap().2, "OK");
            assert_eq!(j.stage(ID)?.as_deref(), Some("PUBLISHED"));
        }
        Ok(())
    }

    #[test]
    fn r3_10_requires_two_identical_independent_files_and_never_repairs_them() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut c = setup(tmp.path())?;
        let root = c.sender_archive_dir.clone().unwrap();
        let path = c.state.join("journal.sqlite");
        let id = ID;
        let publication = [2; 16];
        let spool = c
            .state
            .join("spool")
            .join(format!("{}.bin", hex::encode(id)));
        let (digest, size) = sha256(&b"abc"[..])?;
        let plan = send::Plan {
            created: 1,
            partition: 0,
            object: false,
            chunk: c.chunk_bytes,
        };
        let inspect = || dry_run(&c, &path, "owner", 3, 32);
        assert_eq!(inspect()?["unverified"], 1);
        assert!(!root.join("1970").exists());
        let copy = archive::path(&c, &root, id, 1)?;
        disk::write(&copy, b"abc")?;
        let report = inspect()?;
        assert_eq!(report["candidates"][0]["transfer"], hex::encode(id));
        assert_eq!(report["candidates"][0]["sha256"], hex::encode(digest));
        assert!(!report.to_string().contains("private-name"));
        assert_eq!(dry_run(&c, &path, "owner", 2, 1)?["candidates"], json!([]));
        let mut row = Candidate {
            transfer: id,
            publication,
            spool: spool.to_string_lossy().into_owned(),
            size,
            digest,
            plan: serde_json::to_vec(&plan)?,
        };
        assert!(verify(&c, &root, &row, plan.created).is_err());
        row.plan.pop();
        row.plan.extend_from_slice(br#","future":true}"#);
        assert!(verify(&c, &root, &row, 3).is_err());
        row.plan = serde_json::to_vec(&plan)?;
        row.spool = copy.to_string_lossy().into_owned();
        assert!(verify(&c, &root, &row, 3).is_err());
        disk::write(&copy, b"xyz")?;
        assert_eq!(inspect()?["candidates"], json!([]));
        assert_eq!(disk::read(&copy)?, b"xyz");
        disk::write(&spool, b"xyz")?;
        disk::write(&copy, b"abc")?;
        assert_eq!(inspect()?["candidates"], json!([]));
        disk::write(&spool, b"abc")?;
        disk::remove_file(&copy)?;
        disk::hard_link(&spool, &copy)?;
        assert_eq!(inspect()?["candidates"], json!([]));
        assert_eq!(disk::read(&spool)?, b"abc");
        assert_eq!(disk::read(&copy)?, b"abc");
        assert_eq!(
            Journal::open(&path, "owner")?.history()?.len(),
            c.recipients.len()
        );
        c.process_durability = true;
        assert!(dry_run(&c, &path, "owner", 3, 1).is_err());
        c.process_durability = false;
        c.sender_archive_dir = None;
        assert!(dry_run(&c, &path, "owner", 3, 1).is_err());
        Ok(())
    }
}
