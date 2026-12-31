use franzfer_state::{CapturedPlan, Error, Journal, Transfer};

fn transfer(n: u8) -> Transfer {
    Transfer {
        id: [n; 16],
        route: "packages".into(),
        revision: 1,
        sender: "gateway".into(),
        source: format!("input-{n}.enc"),
        spool: format!("snapshot-{n}"),
    }
}

fn plan(n: u8) -> CapturedPlan {
    CapturedPlan {
        id: transfer(n).id,
        digest: [n; 32],
        size: u64::from(n),
        publication_id: [n + 10; 16],
        plan: vec![0, n],
    }
}

#[test]
fn sender_batches_roll_back_conflicts_and_retry_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    let pair = |n| (transfer(n).id, plan(n).publication_id);
    let binding = |n| (pair(n).0, pair(n).1, format!("key-{n}"), format!("v-{n}"));
    {
        let db = Journal::create(&path, "storage").unwrap();
        db.claim_batch(vec![transfer(1), transfer(2)]).unwrap();
        db.plan_batch(vec![plan(1), plan(2)]).unwrap();
        assert!(db.object_ready_batch(vec![binding(1), binding(3)]).is_err());
        assert_eq!(db.object_version(pair(1).0, "key-1".into()).unwrap(), None);
        assert_eq!(db.stage(pair(1).0).unwrap().as_deref(), Some("PLANNED"));
        db.object_ready_batch(vec![binding(1), binding(2)]).unwrap();
        assert!(db.published_batch(vec![pair(1), pair(3)]).is_err());
    }
    let db = Journal::open(&path, "storage").unwrap();
    assert_eq!(db.unfinished().unwrap(), [transfer(1), transfer(2)]);
    assert_eq!(db.stage(pair(1).0).unwrap().as_deref(), Some("PUBLISHING"));
    db.object_ready_batch(vec![binding(1), binding(2)]).unwrap();
    assert_eq!(db.published_batch(vec![pair(1), pair(2)]).unwrap(), 2);
    assert_eq!(db.published_batch(vec![pair(1), pair(2)]).unwrap(), 0);
    assert!(db.unfinished().unwrap().is_empty());
}

#[test]
fn claim_batch_is_new_only_and_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    {
        let db = Journal::create(&path, "storage").unwrap();
        db.claim(transfer(1)).unwrap();
        for conflict in [
            transfer(1),
            transfer(2),
            Transfer {
                source: transfer(1).source,
                ..transfer(3)
            },
            Transfer {
                spool: transfer(2).spool,
                ..transfer(3)
            },
        ] {
            assert!(db.claim_batch(vec![transfer(2), conflict]).is_err());
            assert_eq!(db.unfinished().unwrap(), [transfer(1)]);
        }
        db.claim_batch(vec![transfer(2), transfer(3)]).unwrap();
    }
    let db = Journal::open(&path, "storage").unwrap();
    assert_eq!(
        db.unfinished().unwrap(),
        [transfer(1), transfer(2), transfer(3)]
    );
    for n in 1..=3 {
        assert_eq!(
            db.stage(transfer(n).id).unwrap().as_deref(),
            Some("CLAIM_INTENT")
        );
    }
}

#[test]
fn plan_batch_recovers_mixed_stages_and_replays_without_regression() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    let batch = vec![plan(1), plan(2), plan(3)];
    {
        let db = Journal::create(&path, "storage").unwrap();
        db.claim_batch(vec![transfer(1), transfer(2), transfer(3)])
            .unwrap();
        db.captured(plan(2).id, plan(2).digest, plan(2).size)
            .unwrap();
        db.plan_batch(vec![plan(3)]).unwrap();
        db.published(plan(3).id, plan(3).publication_id).unwrap();
        let collision = CapturedPlan {
            publication_id: plan(1).publication_id,
            ..plan(2)
        };
        assert!(db.plan_batch(vec![plan(1), collision]).is_err());
        let changed = CapturedPlan {
            plan: vec![99],
            ..plan(3)
        };
        assert!(matches!(
            db.plan_batch(vec![plan(1), plan(2), changed]),
            Err(Error::Conflict(_))
        ));
    }
    {
        let db = Journal::open(&path, "storage").unwrap();
        assert_eq!(
            db.stage(plan(1).id).unwrap().as_deref(),
            Some("CLAIM_INTENT")
        );
        assert_eq!(db.stage(plan(2).id).unwrap().as_deref(), Some("CAPTURED"));
        assert_eq!(db.plan_for(plan(1).id).unwrap(), None);
        assert_eq!(db.plan_for(plan(2).id).unwrap(), None);
        db.plan_batch(batch.clone()).unwrap();
    }
    let db = Journal::open(&path, "storage").unwrap();
    for p in &batch {
        assert_eq!(
            db.plan_for(p.id).unwrap(),
            Some((p.publication_id, p.plan.clone()))
        );
    }
    db.plan_batch(batch).unwrap();
    assert_eq!(db.unfinished().unwrap(), [transfer(1), transfer(2)]);
    assert_eq!(db.stage(plan(3).id).unwrap().as_deref(), Some("PUBLISHED"));
}

#[test]
fn captured_plan_rolls_back_even_after_the_stage_update() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    let id = transfer(2).id;
    let used = [7; 16];
    let publication = [8; 16];
    let digest = [3; 32];
    let plan = vec![1, 0, 3];
    {
        let db = Journal::create(&path, "storage").unwrap();
        db.claim(transfer(1)).unwrap();
        db.claim(transfer(2)).unwrap();
        assert!(
            db.captured_plan(transfer(1).id, digest, 1, used, plan.clone())
                .unwrap()
        );
        assert!(matches!(
            db.captured_plan(id, digest, 2, publication, vec![]),
            Err(Error::Conflict(_))
        ));
        // The INSERT fails after both stage updates because publication IDs are unique.
        assert!(matches!(
            db.captured_plan(id, digest, 2, used, plan.clone()),
            Err(Error::Sql(_))
        ));
    }
    let db = Journal::open(&path, "storage").unwrap();
    assert_eq!(db.stage(id).unwrap().as_deref(), Some("CLAIM_INTENT"));
    assert_eq!(db.plan_for(id).unwrap(), None);
    assert_eq!(
        db.plan_for(transfer(1).id).unwrap(),
        Some((used, plan.clone()))
    );
    assert!(
        db.captured_plan(id, digest, 2, publication, plan.clone())
            .unwrap()
    );
    assert_eq!(db.stage(id).unwrap().as_deref(), Some("PLANNED"));
    drop(db);
    let db = Journal::open(&path, "storage").unwrap();
    assert!(
        !db.captured_plan(id, digest, 2, publication, plan.clone())
            .unwrap()
    );
    for (hash, size, pid, bytes) in [
        ([4; 32], 2, publication, plan.clone()),
        (digest, 3, publication, plan.clone()),
        (digest, 2, [9; 16], plan.clone()),
        (digest, 2, publication, vec![5]),
    ] {
        assert!(matches!(
            db.captured_plan(id, hash, size, pid, bytes),
            Err(Error::Conflict(_))
        ));
    }
    assert!(db.published(id, publication).unwrap());
    assert!(
        !db.captured_plan(id, digest, 2, publication, plan.clone())
            .unwrap()
    );
    assert_eq!(db.plan_for(id).unwrap(), Some((publication, plan)));
    assert_eq!(db.stage(id).unwrap().as_deref(), Some("PUBLISHED"));
}

#[test]
fn captured_plan_resumes_an_existing_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let db = Journal::create(&dir.path().join("journal"), "storage").unwrap();
    let id = transfer(1).id;
    let publish = || db.captured_plan(id, [3; 32], u64::MAX, [7; 16], vec![1]);
    assert!(matches!(publish(), Err(Error::Conflict(_))));
    db.claim(transfer(1)).unwrap();
    assert!(db.captured(id, [3; 32], u64::MAX).unwrap());
    assert!(publish().unwrap());
    assert!(!db.captured(id, [3; 32], u64::MAX).unwrap());
    assert!(!db.plan(id, [7; 16], vec![1]).unwrap());
    assert!(!publish().unwrap());
}
