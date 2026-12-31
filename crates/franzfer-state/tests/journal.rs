use franzfer_core::protocol::{Body, Manifest, Stage};
use franzfer_state::{Delivery, Journal, Partition, Transfer};

fn delivery() -> Delivery {
    Delivery {
        route: "packages".into(),
        sender: "gateway".into(),
        revision: u64::MAX,
        transfer_id: [1; 16],
        publication_id: [2; 16],
        recipient: "archive".into(),
        manifest: Manifest {
            name: "input".into(),
            size: u64::MAX,
            sha256: [5; 32],
            business_id: None,
        },
        path: "durable".into(),
    }
}

#[test]
fn timing_distinguishes_autocommit_explicit_commit_and_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let db = Journal::create(&dir.path().join("db"), "timings").unwrap();
    let t = db.timing();
    assert!(t.phases().iter().all(|(_, p)| *p == (0, 0)));
    db.settings().unwrap();
    assert!(!db.ack([0; 16]).unwrap());
    assert_eq!(db.ack_batch(vec![[0; 16]]).unwrap(), 0);
    assert!(db.plan([3; 16], [4; 16], vec![1]).is_err());
    assert!(db.mark_ready(delivery(), 1).unwrap());

    let phases = t.phases();
    let counts = phases.map(|(name, (count, _))| (name, count));
    assert_eq!(
        counts,
        [
            ("journal_queue", 5),
            ("journal_begin", 3),
            ("journal_transaction", 3),
            ("journal_commit", 2),
            ("journal_autocommit", 1),
            ("journal_backend", 0),
        ]
    );
    let (calls, elapsed) = t.read();
    assert_eq!(calls, 5);
    let worker_ns: u64 = t.worker().iter().map(|(_, ns)| ns).sum();
    let sql_ns: u64 = phases[1..].iter().map(|(_, (_, ns))| ns).sum();
    let (_, (_, queue_ns)) = phases[0];
    assert!(sql_ns <= worker_ns);
    assert!(worker_ns + queue_ns <= elapsed);
}

#[test]
fn r3_04_refuses_wrong_or_corrupt_storage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    assert!(Journal::open(&path, "expected").is_err());
    assert!(!path.exists());
    drop(Journal::create(&path, "expected").unwrap());
    assert!(Journal::create(&path, "new").is_err());
    assert!(Journal::open(&path, "other").is_err());
    drop(Journal::open(&path, "expected").unwrap());
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("PRAGMA user_version=999")
        .unwrap();
    assert!(Journal::open(&path, "expected").is_err());
    std::fs::write(&path, b"broken").unwrap();
    assert!(Journal::open(&path, "expected").is_err());
    assert_eq!(std::fs::read(path).unwrap(), b"broken");
}

#[test]
fn r3_04_migration_rolls_back_on_invalid_sql() {
    let mut db = rusqlite::Connection::open_in_memory().unwrap();
    {
        let tx = db.transaction().unwrap();
        tx.execute_batch(include_str!("../migrations/001.sql"))
            .unwrap();
        assert!(
            tx.execute_batch("CREATE TABLE inbox (duplicate TEXT)")
                .is_err()
        );
    }
    let schema: i64 = db
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(schema, 0);
    db.execute_batch(include_str!("../migrations/001.sql"))
        .unwrap();
}

#[test]
fn r3_05_publication_plan_is_immutable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Journal::create(&path, "first").unwrap();
    let t = Transfer {
        id: [7; 16],
        route: "packages".into(),
        sender: "gateway".into(),
        revision: u64::MAX,
        source: "pending".into(),
        spool: "copy".into(),
    };
    assert!(db.bind_route("packages", t.revision, [1; 32]).unwrap());
    assert!(!db.bind_route("packages", t.revision, [1; 32]).unwrap());
    assert!(db.bind_route("packages", t.revision, [7; 32]).is_err());
    db.claim(t.clone()).unwrap();
    let mut changed = t.clone();
    changed.source = "other".into();
    assert!(db.claim(changed).is_err());
    assert!(db.plan(t.id, [1; 16], vec![2]).is_err());
    assert!(db.captured(t.id, [7; 32], u64::MAX).unwrap());
    assert!(db.captured(t.id, [8; 32], u64::MAX).is_err());
    assert!(db.plan(t.id, [1; 16], vec![2]).unwrap());
    assert!(!db.plan(t.id, [1; 16], vec![2]).unwrap());
    assert!(db.plan(t.id, [1; 16], vec![3]).is_err());
    drop(db);
    let db = Journal::open(&path, "first").unwrap();
    assert_eq!(db.plan_for(t.id).unwrap(), Some(([1; 16], vec![2])));
    assert!(db.published(t.id, [3; 16]).is_err());
    assert!(db.published(t.id, [1; 16]).unwrap());
    assert!(!db.published(t.id, [1; 16]).unwrap());
    assert_eq!(db.stage(t.id).unwrap().as_deref(), Some("PUBLISHED"));
    assert!(db.unfinished().unwrap().is_empty());
}

#[test]
fn r3_05_ready_and_outbox_are_atomic_and_recoverable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Journal::create(&path, "id").unwrap();
    let d = delivery();
    let ext = rusqlite::Connection::open(&path).unwrap();
    ext.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'simulated failure'); END;").unwrap();
    assert!(db.mark_ready(d.clone(), 0).is_err());
    assert!(db.pending_deliveries().unwrap().is_empty());
    ext.execute_batch("DROP TRIGGER fail;").unwrap();
    assert!(db.mark_ready(d.clone(), 1).unwrap());
    let first = db.outbox().unwrap();
    assert_eq!(first.len(), 1);
    drop(db);
    let db = Journal::open(&path, "id").unwrap();
    assert!(!db.mark_ready(d.clone(), 2).unwrap());
    assert_eq!(first, db.outbox().unwrap());
    let mut changed = d.clone();
    changed.manifest.name = "other".into();
    assert!(db.mark_ready(changed, 2).is_err());
    assert!(db.mark_delivered(d.clone(), 2).is_err());
    assert!(db.output_intent(d.clone(), "out".into()).unwrap());
    assert!(db.output_intent(d.clone(), "other".into()).is_err());
    assert_eq!(
        db.pending_deliveries().unwrap(),
        [(d.clone(), "OUTPUT_INTENT".to_owned(), Some("out".into()))]
    );
    assert!(db.mark_delivered(d.clone(), 3).unwrap());
    assert!(!db.mark_delivered(d.clone(), 4).unwrap());
    assert!(db.mark_archived(d, u64::MAX).unwrap());
    assert!(db.pending_deliveries().unwrap().is_empty());
    let events = db.outbox().unwrap();
    assert_eq!(events.len(), 3);
    for (index, event) in events.iter().enumerate() {
        let Body::Receipt {
            event_id,
            seq,
            stage,
            ..
        } = event.body
        else {
            panic!()
        };
        assert_eq!(seq, index as u64 + 1);
        assert_eq!(
            stage,
            [Stage::Ready, Stage::Delivered, Stage::Archived][index]
        );
        assert!(db.ack(event_id).unwrap());
        assert!(!db.ack(event_id).unwrap());
    }
    assert!(db.outbox().unwrap().is_empty());
}

#[test]
fn r3_05_missing_offset_only_allowed_until_broker_ack() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Journal::create(&path, "id").unwrap();
    let p = Partition {
        cluster: "test".into(),
        group: "archive".into(),
        topic: "packages".into(),
        partition: 0,
    };
    db.fence_initial(p.clone(), 1, 7).unwrap();
    db.advance(p.clone(), 1, 8, 7).unwrap();
    assert_eq!(
        db.position_for_start(p.clone(), true).unwrap(),
        Some((1, 8, 7))
    );
    db.fence_initial(p.clone(), 2, 7).unwrap();
    db.advance(p.clone(), 2, 8, 8).unwrap();
    drop(db);
    let db = Journal::open(&path, "id").unwrap();
    assert!(db.position_for_start(p.clone(), true).is_err());
    assert_eq!(db.position(p.clone()).unwrap(), Some((2, 8, 8)));
    assert!(db.fence_initial(p.clone(), 3, 8).is_err());
    db.fence(p.clone(), 3, 8).unwrap();
    let other = Partition { partition: 1, ..p };
    db.fence(other.clone(), 1, 0).unwrap();
    assert!(db.fence_initial(other, 2, 0).is_err());
}

#[test]
fn r3_05_rejects_stale_positions() {
    let dir = tempfile::tempdir().unwrap();
    let db = Journal::create(&dir.path().join("db"), "id").unwrap();
    let p = Partition {
        cluster: "test".into(),
        group: "archive".into(),
        topic: "packages".into(),
        partition: 0,
    };
    db.fence(p.clone(), 4, 40).unwrap();
    assert!(db.advance(p.clone(), 4, 41, 41).is_err());
    db.advance(p.clone(), 4, 41, 40).unwrap();
    db.advance(p.clone(), 4, 41, 41).unwrap();
    assert!(db.fence(p.clone(), 5, 42).is_err());
    db.fence(p.clone(), 5, 41).unwrap();
    assert_eq!(db.position(p.clone()).unwrap(), Some((5, 41, 41)));
    db.advance(p.clone(), 5, 49, 41).unwrap();
    db.advance(p.clone(), 5, 43, 43).unwrap();
    assert_eq!(db.position(p.clone()).unwrap(), Some((5, 49, 43)));
    assert!(db.advance(p.clone(), 5, 49, 42).is_err());
    assert!(db.fence(p.clone(), 6, 42).is_err());
    assert!(db.advance(p, 4, 43, 41).is_err());
}

#[test]
fn r3_05_concurrent_duplicate_and_uncertain() {
    let dir = tempfile::tempdir().unwrap();
    let db = Journal::create(&dir.path().join("db"), "id").unwrap();
    std::thread::scope(|s| {
        let first = s.spawn(|| db.mark_ready(delivery(), 1).unwrap());
        let second = s.spawn(|| db.mark_ready(delivery(), 2).unwrap());
        assert_ne!(first.join().unwrap(), second.join().unwrap());
    });
    db.output_intent(delivery(), "out".into()).unwrap();
    db.mark_uncertain(delivery(), 3).unwrap();
    assert!(db.mark_delivered(delivery(), 4).is_err());
    assert_eq!(db.pending_deliveries().unwrap()[0].1, "UNCERTAIN");
    assert_eq!(db.outbox().unwrap().len(), 2);
}

#[test]
fn ready_with_intent_is_atomic_and_authorizes_only_once() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal");
    let db = Journal::create(&path, "archive")?;
    let sql = rusqlite::Connection::open(&path)?;
    sql.execute_batch(
        "CREATE TRIGGER fail_intent BEFORE UPDATE OF stage ON inbox
         WHEN NEW.stage='OUTPUT_INTENT'
         BEGIN SELECT RAISE(ABORT,'simulated write failure'); END;",
    )?;
    assert!(db.ready_with_intent(delivery(), "out".into(), 1).is_err());
    assert!(db.known_delivery(delivery())?.is_none());
    assert!(db.outbox()?.is_empty());
    sql.execute_batch("DROP TRIGGER fail_intent")?;
    assert!(db.ready_with_intent(delivery(), "out".into(), 2)?);
    assert!(!db.ready_with_intent(delivery(), "out".into(), 3)?);
    assert!(db.ready_with_intent(delivery(), "other".into(), 3).is_err());
    let mut conflicting = delivery();
    conflicting.manifest.sha256[0] ^= 1;
    assert!(db.ready_with_intent(conflicting, "out".into(), 3).is_err());
    assert_eq!(
        db.pending_deliveries()?,
        [(delivery(), "OUTPUT_INTENT".into(), Some("out".into()))]
    );
    assert!(db.mark_delivered(delivery(), 4)?);
    assert!(!db.ready_with_intent(delivery(), "out".into(), 5)?);
    let events = db.outbox()?;
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[0].body,
        Body::Receipt {
            seq: 1,
            stage: Stage::Ready,
            observed_ms: 2,
            ..
        }
    ));
    assert!(matches!(
        events[1].body,
        Body::Receipt {
            seq: 2,
            stage: Stage::Delivered,
            observed_ms: 4,
            ..
        }
    ));
    Ok(())
}

#[test]
fn ack_batch_rolls_back_after_first_update() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal");
    let j = Journal::create(&path, "archive")?;
    j.mark_ready(delivery(), 1)?;
    j.output_intent(delivery(), "out".into())?;
    j.mark_delivered(delivery(), 2)?;
    let ids = j
        .outbox()?
        .into_iter()
        .map(|e| match e.body {
            Body::Receipt { event_id, .. } => event_id,
            _ => unreachable!(),
        })
        .collect::<Vec<_>>();
    assert_eq!(ids.len(), 2);
    drop(j);
    rusqlite::Connection::open(&path)?.execute_batch(
        "CREATE TRIGGER fail_second BEFORE UPDATE OF ack ON outbox
         WHEN OLD.stage='DELIVERED'
         BEGIN SELECT RAISE(ABORT,'simulated write failure'); END;",
    )?;
    let j = Journal::open(&path, "archive")?;
    assert!(j.ack_batch(ids.clone()).is_err());
    drop(j);
    rusqlite::Connection::open(&path)?.execute_batch("DROP TRIGGER fail_second")?;
    let j = Journal::open(&path, "archive")?;
    assert_eq!(j.outbox()?.len(), 2);
    assert_eq!(j.ack_batch(ids.clone())?, 2);
    assert_eq!(j.ack_batch(ids)?, 0);
    drop(j);
    assert!(Journal::open(&path, "archive")?.outbox()?.is_empty());
    Ok(())
}

#[test]
fn restart_between_safe_prefix_and_commit_response() -> Result<(), Box<dyn std::error::Error>> {
    for broker in [40, 56] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("journal");
        let p = Partition {
            cluster: "test".into(),
            group: "archive".into(),
            topic: "packages".into(),
            partition: 0,
        };
        let j = Journal::create(&path, "archive")?;
        j.fence(p.clone(), 1, 40)?;
        j.advance(p.clone(), 1, 56, 40)?;
        drop(j);
        let j = Journal::open(&path, "archive")?;
        assert!(j.fence(p.clone(), 2, 57).is_err());
        j.fence(p.clone(), 2, broker)?;
        assert_eq!(j.position(p.clone())?, Some((2, 56, broker)));
        assert!(j.advance(p.clone(), 1, 56, 56).is_err());
        j.advance(p.clone(), 2, 56, 56)?;
        assert_eq!(j.position(p)?, Some((2, 56, 56)));
    }
    Ok(())
}

#[test]
fn local_receipts_recover_without_a_publish_queue() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal");
    let mut db = Journal::create(&path, "archive")?;
    db.disable_receipts()?;
    db.ready_with_intent_batch(vec![(delivery(), "out".into())], 11)?;
    assert_eq!(db.pending_counts()?, (1, 0, 0));
    drop(db);

    let mut db = Journal::open(&path, "archive")?;
    db.disable_receipts()?;
    assert_eq!(
        db.pending_deliveries()?,
        [(delivery(), "OUTPUT_INTENT".into(), Some("out".into()))]
    );
    assert!(!db.ready_with_intent(delivery(), "out".into(), 12)?);
    db.mark_moved_batch(vec![delivery()], 13)?;
    drop(db);

    let mut db = Journal::open(&path, "archive")?;
    db.disable_receipts()?;
    let mut moved = delivery();
    moved.path.clear();
    assert_eq!(db.pending_archives()?, [moved.clone()]);
    assert!(db.mark_archived(moved.clone(), 14)?);
    assert!(!db.mark_archived(moved, 15)?);
    assert!(db.pending_archives()?.is_empty());
    let mut replay = delivery();
    replay.publication_id = [9; 16];
    assert!(db.replay_receipt(replay.clone(), 16)?);
    assert!(!db.replay_receipt(replay, 17)?);
    assert_eq!(db.ready_at(&delivery())?, 11);
    assert!(db.outbox()?.is_empty());
    assert!(db.outbox_page(1)?.is_empty());
    assert_eq!(db.pending_counts()?, (0, 0, 0));
    let sql = rusqlite::Connection::open(&path)?;
    let count: i64 = sql.query_row("SELECT count(*) FROM outbox WHERE ack=2", [], |r| r.get(0))?;
    assert_eq!(count, 4);
    let event: [u8; 16] = sql.query_row("SELECT event FROM outbox LIMIT 1", [], |r| r.get(0))?;
    assert!(!db.ack(event)?);
    assert_eq!(db.ack_batch(vec![event])?, 0);
    Ok(())
}

#[test]
fn local_receipts_require_full_and_no_pending_events() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal");
    let mut db = Journal::create(&path, "archive")?;
    db.mark_ready(delivery(), 1)?;
    let pending = db.outbox()?;
    assert_eq!(pending.len(), 1);
    assert!(db.disable_receipts().is_err());
    assert_eq!(db.outbox()?, pending);
    let Body::Receipt { event_id, .. } = pending[0].body else {
        panic!()
    };
    assert!(db.ack(event_id)?);
    drop(db);
    let mut normal = Journal::open_process_durable(&path, "archive")?;
    assert!(normal.disable_receipts().is_err());
    let mut offsets = Journal::alternative("archive", true, franzfer_state::Backend::Offsets)?;
    assert!(offsets.disable_receipts().is_err());
    Ok(())
}

#[test]
fn process_durability_only_changes_the_requested_connection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    drop(Journal::create(&path, "owner").unwrap());
    {
        let j = Journal::open_process_durable(&path, "owner").unwrap();
        assert_eq!(j.settings().unwrap(), ("wal".into(), 1, true));
    }
    let j = Journal::open(&path, "owner").unwrap();
    assert_eq!(j.settings().unwrap(), ("wal".into(), 2, true));
}
