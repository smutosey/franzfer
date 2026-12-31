//! Kill a sender with a live SQLite writer at each durable send boundary.
use franzfer_core::protocol::Id;
use franzfer_state::{Journal, Transfer};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

const ID: Id = [1; 16];
const PUBLICATION: Id = [2; 16];
const PLAN: &[u8] = b"immutable-test-plan";
const KEY: &str = "files/snapshot";
const VERSION: &str = "v1";
const ROOT: &str = "FRANZFER_TEST_SEND_CRASH_ROOT";
const STOP: &str = "FRANZFER_TEST_SEND_CRASH_STAGE";

fn transfer() -> Transfer {
    Transfer {
        id: ID,
        route: "packages".into(),
        revision: 1,
        sender: "gateway".into(),
        source: "input.enc".into(),
        spool: "snapshot".into(),
    }
}

fn sender(dir: &Path, boundary: &str) {
    let db = Journal::create(&dir.join("journal"), "storage").unwrap();
    assert!(db.claim(transfer()).unwrap());
    assert!(db.captured(ID, [3; 32], 4096).unwrap());
    if boundary != "CAPTURED" {
        assert!(db.plan(ID, PUBLICATION, PLAN.to_vec()).unwrap());
    }
    if matches!(boundary, "PUBLISHING" | "PUBLISHED") {
        db.object_ready(ID, PUBLICATION, KEY.into(), VERSION.into())
            .unwrap();
    }
    if matches!(boundary, "PUBLISHED" | "KAFKA_PUBLISHED") {
        assert!(db.published(ID, PUBLICATION).unwrap());
    }
    // A normal return would run Drop and let SQLite checkpoint the WAL.
    std::fs::File::create_new(dir.join("barrier")).unwrap();
    std::thread::sleep(Duration::from_secs(60));
    panic!("parent did not terminate sender");
}

fn kill_at(dir: &Path, boundary: &str) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "r3_12_sender_crash"])
        .env(ROOT, dir)
        .env(STOP, boundary)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !dir.join("barrier").exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("{boundary}: sender exited early: {status}");
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("{boundary}: barrier timeout");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    assert!(dir.join("journal-wal").metadata().unwrap().len() > 0);
}

fn check(db: &Journal, stage: &str, with_object: bool) {
    assert_eq!(db.stage(ID).unwrap().as_deref(), Some(stage));
    assert_eq!(db.transfer(ID).unwrap(), transfer());
    assert_eq!(
        db.unfinished().unwrap(),
        if stage == "PUBLISHED" {
            vec![]
        } else {
            vec![transfer()]
        }
    );
    assert_eq!(
        db.plan_for(ID).unwrap(),
        (stage != "CAPTURED").then(|| (PUBLICATION, PLAN.to_vec()))
    );
    assert_eq!(
        db.object_version(ID, KEY.into()).unwrap().as_deref(),
        with_object.then_some(VERSION)
    );
}

#[test]
fn r3_12_sender_crash() {
    if let Some(path) = std::env::var_os(ROOT) {
        return sender(Path::new(&path), &std::env::var(STOP).unwrap());
    }
    for boundary in [
        "CAPTURED",
        "PLANNED",
        "PUBLISHING",
        "PUBLISHED",
        "KAFKA_PUBLISHED",
    ] {
        let dir = tempfile::tempdir().unwrap();
        kill_at(dir.path(), boundary);
        let path = dir.path().join("journal");
        let kafka_only = boundary == "KAFKA_PUBLISHED";
        let stage = if kafka_only { "PUBLISHED" } else { boundary };
        {
            let db = Journal::open(&path, "storage").unwrap();
            check(&db, stage, matches!(boundary, "PUBLISHING" | "PUBLISHED"));
            assert!(!db.captured(ID, [3; 32], 4096).unwrap());
            assert!(db.captured(ID, [4; 32], 4096).is_err());
            assert_eq!(
                db.plan(ID, PUBLICATION, PLAN.to_vec()).unwrap(),
                stage == "CAPTURED"
            );
            assert!(db.plan(ID, PUBLICATION, b"changed".to_vec()).is_err());
            assert!(db.plan(ID, [9; 16], PLAN.to_vec()).is_err());
            if !kafka_only {
                db.object_ready(ID, PUBLICATION, KEY.into(), VERSION.into())
                    .unwrap();
                assert!(
                    db.object_ready(ID, PUBLICATION, KEY.into(), "v2".into())
                        .is_err()
                );
            }
            assert!(db.published(ID, [9; 16]).is_err());
            assert_eq!(db.published(ID, PUBLICATION).unwrap(), stage != "PUBLISHED");
        }
        let db = Journal::open(&path, "storage").unwrap();
        check(&db, "PUBLISHED", !kafka_only);
        assert!(!db.published(ID, PUBLICATION).unwrap());
    }
}
