use franzfer_state::{Journal, Partition, Result};

fn partition(index: i32) -> Partition {
    Partition {
        cluster: "lab".into(),
        group: "reader".into(),
        topic: "files".into(),
        partition: index,
    }
}

fn count(db: &Journal, phase: &str) -> u64 {
    db.timing()
        .phases()
        .into_iter()
        .find(|(name, _)| *name == phase)
        .map(|(_, (calls, _))| calls)
        .unwrap()
}

#[test]
fn q7_sixteen_partitions_commit_once_per_phase_and_survive_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal.sqlite");
    let db = Journal::create(&path, "owner")?;
    assert_eq!(db.settings()?, ("wal".into(), 2, true));
    for i in 0..16 {
        db.fence_initial(partition(i), 1, 0)?;
    }
    let phase = |ack| (0..16).map(|i| (partition(i), 1, 9, ack)).collect();
    let before = count(&db, "journal_autocommit");
    db.advance_batch(phase(0))?;
    assert_eq!(count(&db, "journal_commit"), 1);
    assert_eq!(count(&db, "journal_autocommit"), before);
    drop(db);

    let db = Journal::open(&path, "owner")?;
    for i in 0..16 {
        assert_eq!(db.position_for_start(partition(i), true)?, Some((1, 9, 0)));
    }
    db.advance_batch(phase(9))?;
    assert_eq!(count(&db, "journal_commit"), 1);
    assert_eq!(count(&db, "journal_autocommit"), 0);
    drop(db);

    let db = Journal::open(&path, "owner")?;
    for i in 0..16 {
        assert_eq!(db.position(partition(i))?, Some((1, 9, 9)));
        assert!(db.position_for_start(partition(i), true).is_err());
    }
    // Same 16 partitions, one more checkpoint using the old per-row calls.
    for ack in [9, 10] {
        for i in 0..16 {
            db.advance(partition(i), 1, 10, ack)?;
        }
    }
    assert_eq!(count(&db, "journal_autocommit"), 32);
    Ok(())
}

#[test]
fn q7_duplicate_cannot_manufacture_a_safe_prefix_and_single_keeps_autocommit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Journal::create(&dir.path().join("journal"), "owner")?;
    let p = partition(0);
    db.fence_initial(p.clone(), 1, 0)?;
    let before = count(&db, "journal_autocommit");
    db.advance_batch(vec![])?;
    assert!(
        db.advance_batch(vec![(p.clone(), 1, 9, 0), (p.clone(), 1, 9, 9)])
            .is_err()
    );
    assert_eq!(db.position(p.clone())?, Some((1, 0, 0)));
    db.advance_batch(vec![(p.clone(), 1, 9, 0)])?;
    db.advance_batch(vec![(p.clone(), 1, 9, 9)])?;
    assert_eq!(db.position(p)?, Some((1, 9, 9)));
    assert_eq!(count(&db, "journal_autocommit") - before, 2);
    assert_eq!(count(&db, "journal_commit"), 0);
    Ok(())
}

#[test]
fn q7_stale_generation_rolls_back_both_pre_ack_and_post_ack_phases() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Journal::create(&dir.path().join("journal"), "owner")?;
    for i in 0..2 {
        db.fence_initial(partition(i), 2, 0)?;
    }
    let phase = |generation, ack| {
        vec![
            (partition(0), 2, 9, ack),
            (partition(1), generation, 9, ack),
        ]
    };
    assert!(db.advance_batch(phase(1, 0)).is_err());
    assert_eq!(db.position(partition(0))?, Some((2, 0, 0)));
    db.advance_batch(phase(2, 0))?;
    assert!(db.advance_batch(phase(1, 9)).is_err());
    assert!(
        db.advance_batch(vec![(partition(0), 2, 9, 9), (partition(1), 2, 10, 10)])
            .is_err()
    );
    for i in 0..2 {
        assert_eq!(db.position_for_start(partition(i), true)?, Some((2, 9, 0)));
    }
    db.advance_batch(phase(2, 9))?;
    assert_eq!(count(&db, "journal_commit"), 2);
    Ok(())
}
