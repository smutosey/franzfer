//! Kill the SQLite writer between the claim and the next durable plan.
use super::{capture_sources, move_new, regular, resume_capture, sync_capture, sync_file};
use crate::send::Plan;
use anyhow::{Result, bail};
use franzfer_core::{protocol::Id, sha256};
use franzfer_state::{CapturedPlan, Journal, Transfer};
use std::{
    env, fs,
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};

const ROOT: &str = "FRANZFER_TEST_CAPTURE_ROOT";
const STOP: &str = "FRANZFER_TEST_CAPTURE_STOP";
const FIRST: Id = [1; 16];
const NEXT: Id = [2; 16];
const LIMIT: u64 = 4096;

fn transfer(dir: &Path, id: Id) -> Transfer {
    let name = format!("{}.bin", hex::encode(id));
    Transfer {
        id,
        route: "packages".into(),
        revision: 1,
        sender: "gateway".into(),
        source: dir.join("input").join(&name).to_str().unwrap().into(),
        spool: dir.join("spool").join(name).to_str().unwrap().into(),
    }
}

fn plan(t: &Transfer, publication_id: Id) -> Result<CapturedPlan> {
    let (digest, size) = sha256(regular(Path::new(&t.spool))?)?;
    Ok(CapturedPlan {
        id: t.id,
        digest,
        size,
        publication_id,
        plan: serde_json::to_vec(&Plan {
            created: 1,
            partition: 0,
            object: false,
            chunk: 1024,
        })?,
    })
}

fn sender(dir: &Path, stop: &str) -> Result<()> {
    let db = Journal::create(&dir.join("journal"), "storage")?;
    let first = transfer(dir, FIRST);
    let next = transfer(dir, NEXT);
    db.claim_batch(vec![first.clone()])?;
    capture_sources(
        &[(Path::new(&first.source), Path::new(&first.spool))],
        LIMIT,
        1,
    )?;
    let publication = [3; 16];
    db.plan_batch(vec![plan(&first, publication)?])?;
    assert_eq!(db.published_batch(vec![(FIRST, publication)])?, 1);
    db.claim_batch(vec![next.clone()])?;

    let (src, dst) = (Path::new(&next.source), Path::new(&next.spool));
    sync_file(src, LIMIT)?;
    if stop != "before_move" {
        move_new(src, dst)?;
    }
    if stop == "after_sync" {
        sync_capture(src, dst)?;
    }
    // Keep the journal open. The parent must kill us without a WAL checkpoint.
    fs::File::create_new(dir.join("barrier"))?;
    thread::sleep(Duration::from_secs(60));
    bail!("parent did not terminate sender")
}

fn kill_at(dir: &Path, stop: &str) -> Result<()> {
    let mut child = Command::new(env::current_exe()?)
        .args(["--exact", "fs::crash::r3_12_capture_crash"])
        .env(ROOT, dir)
        .env(STOP, stop)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !dir.join("barrier").exists() {
        if let Some(status) = child.try_wait()? {
            bail!("{stop}: sender exited early ({status})");
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            bail!("{stop}: barrier timeout");
        }
        thread::sleep(Duration::from_millis(10));
    }
    child.kill()?;
    assert!(!child.wait()?.success());
    assert!(dir.join("journal-wal").metadata()?.len() > 0);
    Ok(())
}

#[test]
fn r3_12_capture_crash() -> Result<()> {
    if let Some(dir) = env::var_os(ROOT) {
        return sender(Path::new(&dir), &env::var(STOP)?);
    }
    for stop in ["before_move", "after_move", "after_sync"] {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        fs::create_dir(dir.join("input"))?;
        fs::create_dir(dir.join("spool"))?;
        let first = transfer(dir, FIRST);
        let next = transfer(dir, NEXT);
        fs::write(&first.source, b"previous")?;
        fs::write(&next.source, b"next file")?;
        kill_at(dir, stop)?;

        let path = dir.join("journal");
        let db = Journal::open(&path, "storage")?;
        assert_eq!(db.stage(FIRST)?.as_deref(), Some("PUBLISHED"));
        assert!(!db.published(FIRST, [3; 16])?);
        assert_eq!(db.stage(NEXT)?.as_deref(), Some("CLAIM_INTENT"));
        assert_eq!(db.plan_for(NEXT)?, None);
        assert_eq!(db.unfinished()?, vec![next.clone()]);
        let (src, dst) = (Path::new(&next.source), Path::new(&next.spool));
        assert_eq!(src.try_exists()?, stop == "before_move");
        assert_eq!(dst.try_exists()?, stop != "before_move");
        for _ in 0..2 {
            resume_capture(src, dst, LIMIT)?;
            assert!(!src.try_exists()?);
            assert_eq!(fs::read(dst)?, b"next file");
        }
        assert_eq!(fs::read(&first.spool)?, b"previous");
        assert_eq!(fs::read_dir(dir.join("input"))?.count(), 0);
        assert_eq!(fs::read_dir(dir.join("spool"))?.count(), 2);

        let planned = plan(&next, [4; 16])?;
        db.plan_batch(vec![planned.clone()])?;
        drop(db);
        let db = Journal::open(&path, "storage")?;
        assert_eq!(db.stage(FIRST)?.as_deref(), Some("PUBLISHED"));
        assert_eq!(db.stage(NEXT)?.as_deref(), Some("PLANNED"));
        assert_eq!(db.unfinished()?, vec![next]);
        assert_eq!(
            db.plan_for(NEXT)?,
            Some((planned.publication_id, planned.plan))
        );
        assert!(!db.captured(NEXT, planned.digest, planned.size)?);
    }
    Ok(())
}
