use franzfer_core::protocol::{Body, Manifest, Reason, Stage};
use franzfer_state::{Delivery, Journal, Partition, ReplayJob, Transfer};

fn prepare(dir: &tempfile::TempDir) -> (Journal, Delivery) {
    let db = Journal::create(&dir.path().join("db"), "test").unwrap();
    let t = Transfer {
        id: [4; 16],
        sender: "gateway".into(),
        route: "packages".into(),
        revision: 1,
        source: "pending".into(),
        spool: "copy".into(),
    };
    db.claim(t.clone()).unwrap();
    db.captured(t.id, [7; 32], 321).unwrap();
    db.plan(t.id, [2; 16], vec![8]).unwrap();
    assert_eq!(db.transfer(t.id).unwrap(), t);
    let d = Delivery {
        route: t.route,
        sender: t.sender,
        transfer_id: t.id,
        publication_id: [2; 16],
        revision: t.revision,
        recipient: "archive".into(),
        manifest: Manifest {
            name: "file".into(),
            size: 321,
            sha256: [7; 32],
            business_id: None,
        },
        path: "durable".into(),
    };
    (db, d)
}

fn receipt_partition(recipient: &str) -> Partition {
    Partition {
        cluster: "lab".into(),
        group: "franzfer.v1.receipts.packages.gateway".into(),
        topic: format!("franzfer.v1.receipt.packages.{recipient}"),
        partition: 0,
    }
}

fn retry(d: &Delivery, n: u8) -> ReplayJob {
    ReplayJob {
        transfer: d.transfer_id,
        recipient: d.recipient.clone(),
        request: [n; 16],
        publication: [n + 1; 16],
        plan: vec![n, 4, 2],
    }
}

fn start(db: &Journal, job: ReplayJob) -> franzfer_state::Result<Option<ReplayJob>> {
    db.start_replay(job, "ticket".into(), "actor".into(), 12)
}

#[test]
fn q4_reopen_reuses_plan_until_ack_and_serializes_requests() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    let a = retry(&d, 10);
    let b = retry(&d, 20);
    assert!(start(&db, a.clone()).is_err());
    db.published(d.transfer_id, d.publication_id).unwrap();
    assert_eq!(start(&db, a.clone()).unwrap().as_ref(), Some(&a));
    drop(db);

    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    assert_eq!(db.pending_replay().unwrap().as_ref(), Some(&a));
    let mut again = b.clone();
    again.request = a.request;
    assert_eq!(start(&db, again).unwrap().as_ref(), Some(&a));
    assert!(start(&db, b.clone()).is_err());
    assert!(db.end_request(a.request, true, 13).is_err());
    let mut altered = a.clone();
    altered.plan.push(9);
    assert!(db.finish_replay(altered, 13).is_err());
    let done = |db: &Journal, reason: &str, actor: &str| {
        db.replay_complete(
            a.request,
            a.transfer,
            a.recipient.clone(),
            reason.into(),
            actor.into(),
        )
    };
    assert!(done(&db, "changed", "actor").is_err());
    assert!(done(&db, "ticket", "other").is_err());
    assert!(!done(&db, "ticket", "actor").unwrap());
    db.finish_replay(a.clone(), 14).unwrap();
    drop(db);

    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    assert!(done(&db, "ticket", "actor").unwrap());
    assert!(db.pending_replay().unwrap().is_none());
    assert!(start(&db, a.clone()).unwrap().is_none());
    assert_eq!(start(&db, b.clone()).unwrap(), Some(b));
    assert_eq!(
        db.plan_for(d.transfer_id).unwrap(),
        Some((d.publication_id, vec![8]))
    );
}

#[test]
fn q4_registration_and_ack_rollback_leave_no_partial_state() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.published(d.transfer_id, d.publication_id).unwrap();
    let job = retry(&d, 10);
    let mut invalid = job.clone();
    invalid.plan.clear();
    assert!(start(&db, invalid).is_err());
    start(&db, job.clone()).unwrap();
    let sql = rusqlite::Connection::open(dir.path().join("db")).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_ack BEFORE INSERT ON audit
        BEGIN SELECT RAISE(ABORT,'simulated failure'); END;",
    )
    .unwrap();
    assert!(db.finish_replay(job.clone(), 13).is_err());
    assert_eq!(db.pending_replay().unwrap(), Some(job));
}

#[test]
fn q4_old_unresolved_request_cannot_be_replaced_after_migration() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.published(d.transfer_id, d.publication_id).unwrap();
    let job = retry(&d, 10);
    let scope = format!(
        "retry/{:032x}/archive/ticket",
        u128::from_be_bytes(d.transfer_id)
    );
    db.start_request(job.request, scope, "actor".into(), 1)
        .unwrap();
    drop(db);
    let path = dir.path().join("db");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "DROP TRIGGER replay_requires_ack; DROP INDEX audit_subject;
         DROP TABLE verified_original; DROP TABLE pending_replay; PRAGMA user_version=3;",
        )
        .unwrap();
    let db = Journal::open(&path, "test").unwrap();
    assert!(db.pending_replay().unwrap().is_none());
    assert!(start(&db, job).is_err());
    assert!(start(&db, retry(&d, 20)).is_err());
}

#[test]
fn outbox_pages_preserve_event_order_across_partial_ack_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    for recipient in ["archive", "mirror", "backup"] {
        let mut copy = d.clone();
        copy.recipient = recipient.into();
        db.ready_with_intent_batch(vec![(copy.clone(), "out".into())], 12)
            .unwrap();
        db.mark_moved_batch(vec![copy], 12).unwrap();
    }
    let all = db.outbox().unwrap();
    assert_eq!(all.len(), 6);
    assert!(db.outbox_page(0).is_err());
    #[cfg(target_pointer_width = "64")]
    assert!(db.outbox_page(usize::MAX).is_err());
    let first = db.outbox_page(3).unwrap();
    assert_eq!(first, all[..3]);
    let event = |index: usize| match &all[index].body {
        Body::Receipt { event_id, .. } => *event_id,
        _ => panic!("expected receipt"),
    };
    assert_eq!(db.ack_batch(vec![event(0), event(1)]).unwrap(), 2);
    drop(db);

    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    assert_eq!(db.outbox_page(3).unwrap(), all[2..5]);
    assert_eq!(db.outbox().unwrap(), all[2..]);
    db.ack_batch(vec![event(2), event(3), event(4)]).unwrap();
    assert_eq!(db.outbox_page(3).unwrap(), all[5..]);
    assert!(db.ack(event(5)).unwrap());
    assert!(db.outbox_page(3).unwrap().is_empty());
}

#[test]
fn sqlite_outbox_does_not_decode_rows_beyond_page() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.mark_ready(d.clone(), 12).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_delivered(d, 13).unwrap();
    let events = db.outbox().unwrap();
    let sql = rusqlite::Connection::open(dir.path().join("db")).unwrap();
    let changed = sql
        .execute(
            "UPDATE outbox SET stage='INVALID' WHERE stage='DELIVERED'",
            [],
        )
        .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(db.outbox_page(1).unwrap(), events[..1]);
    assert!(db.outbox_page(2).is_err());
    assert!(db.outbox().is_err());
}

#[test]
fn receipt_prefix_survives_reopen_without_implying_a_broker_ack() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.mark_ready(d.clone(), 12).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_delivered(d, 13).unwrap();
    let events = db.outbox().unwrap();
    let p = receipt_partition("archive");
    db.fence_initial(p.clone(), 1, 10).unwrap();
    let timing = db.timing();
    let commits = || {
        timing
            .phases()
            .into_iter()
            .find(|(name, _)| *name == "journal_commit")
            .unwrap()
            .1
            .0
    };
    let before = commits();
    db.record_receipts_and_advance(&events, vec![(p.clone(), 1, 12, 10)])
        .unwrap();
    assert_eq!(commits(), before + 1);
    drop(db);

    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    assert_eq!(db.position(p.clone()).unwrap(), Some((1, 12, 10)));
    assert_eq!(db.history().unwrap(), events);
    // A restart before the first Kafka ACK can still use the initial offset.
    db.fence_initial(p.clone(), 2, 10).unwrap();
    db.record_receipts_and_advance(&events[..1], vec![(p.clone(), 2, 11, 10)])
        .unwrap();
    assert_eq!(db.position(p.clone()).unwrap(), Some((2, 12, 10)));
    assert_eq!(db.history().unwrap(), events);
    db.advance(p.clone(), 2, 12, 12).unwrap();
    assert!(db.fence_initial(p, 3, 12).is_err());
}

#[test]
fn receipt_prefix_rolls_back_receipts_and_all_partitions_on_error() {
    let dir = tempfile::tempdir().unwrap();
    let (db, mut d) = prepare(&dir);
    db.mark_ready(d.clone(), 12).unwrap();
    d.recipient = "crypto".into();
    db.mark_ready(d, 13).unwrap();
    let events = db.outbox().unwrap();
    let a = receipt_partition("archive");
    let b = receipt_partition("crypto");
    db.fence(a.clone(), 1, 10).unwrap();
    db.fence(b.clone(), 2, 20).unwrap();
    let prefix = |generation, next, committed| {
        vec![
            (a.clone(), 1, 11, 10),
            (b.clone(), generation, next, committed),
        ]
    };
    let valid = prefix(2, 21, 20);
    assert!(db.record_receipts_and_advance(&[], valid.clone()).is_err());
    assert!(db.record_receipts_and_advance(&events, vec![]).is_err());
    for invalid in [prefix(1, 21, 20), prefix(2, 21, 21), prefix(2, 19, 20)] {
        assert!(db.record_receipts_and_advance(&events, invalid).is_err());
        assert!(db.history().unwrap().is_empty());
        assert_eq!(db.position(a.clone()).unwrap(), Some((1, 10, 10)));
        assert_eq!(db.position(b.clone()).unwrap(), Some((2, 20, 20)));
    }

    let mut invalid = events.clone();
    invalid[1].publication_id = [99; 16];
    assert!(
        db.record_receipts_and_advance(&invalid, valid.clone())
            .is_err()
    );
    assert!(db.history().unwrap().is_empty());
    assert_eq!(db.position(a.clone()).unwrap(), Some((1, 10, 10)));
    assert_eq!(db.position(b.clone()).unwrap(), Some((2, 20, 20)));
    db.record_receipts_and_advance(&events, valid).unwrap();
    assert_eq!(db.history().unwrap(), events);
    assert_eq!(db.position(a).unwrap(), Some((1, 11, 10)));
    assert_eq!(db.position(b).unwrap(), Some((2, 21, 20)));
}

#[test]
fn receipt_batch_is_atomic_and_single_retry_records_incident() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.mark_ready(d.clone(), 12).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_delivered(d, 13).unwrap();
    let events = db.outbox().unwrap();
    let mut conflict = events[0].clone();
    conflict.created_ms ^= 1;
    let sql = rusqlite::Connection::open(dir.path().join("db")).unwrap();
    let incidents = || {
        sql.query_row(
            "SELECT count(*) FROM incidents WHERE reason='receipt conflict'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let mut invalid = events.clone();
    invalid.push(conflict.clone());
    assert!(db.record_receipts_batch(&invalid).is_err());
    assert!(db.history().unwrap().is_empty());
    assert_eq!(incidents(), 0);
    db.record_receipts_batch(&[]).unwrap();
    db.record_receipts_batch(&events).unwrap();
    db.record_receipts_batch(&events).unwrap();
    assert!(!db.record_receipt(events[0].clone()).unwrap());
    assert!(db.record_receipt(conflict.clone()).is_err());
    assert_eq!(incidents(), 1);
    drop(db);
    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    assert!(db.record_receipt(conflict).is_err());
    assert_eq!(incidents(), 1);
    assert_eq!(db.history().unwrap(), events);
    assert_eq!(db.receipts().unwrap(), [events[1].clone()]);
}

#[test]
fn receipt_batch_rolls_back_on_second_write_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.mark_ready(d.clone(), 12).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_delivered(d, 13).unwrap();
    let events = db.outbox().unwrap();
    let sql = rusqlite::Connection::open(dir.path().join("db")).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER fail_second BEFORE INSERT ON received_events
         WHEN NEW.stage=2 BEGIN SELECT RAISE(ABORT,'simulated write failure'); END;",
    )
    .unwrap();
    assert!(db.record_receipts_batch(&events).is_err());
    assert!(db.history().unwrap().is_empty());
    sql.execute_batch("DROP TRIGGER fail_second").unwrap();
    db.record_receipts_batch(&events).unwrap();
    assert_eq!(db.history().unwrap(), events);
}

#[test]
fn r4_09_out_of_order_duplicate_and_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.mark_ready(d.clone(), 12).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_delivered(d.clone(), 13).unwrap();
    let mut second = d.clone();
    second.recipient = "crypto".into();
    db.mark_ready(second, 14).unwrap();
    let events = db.outbox().unwrap();
    assert!(db.record_receipt(events[1].clone()).unwrap());
    assert!(db.record_receipt(events[0].clone()).unwrap());
    assert!(!db.record_receipt(events[0].clone()).unwrap());
    assert!(db.record_receipt(events[2].clone()).unwrap());
    assert_eq!(db.history().unwrap().len(), 3);
    assert_eq!(
        db.receipts().unwrap(),
        [events[1].clone(), events[2].clone()]
    );
    assert_eq!(
        db.receipts_for(d.transfer_id).unwrap(),
        db.receipts().unwrap()
    );
    let mut conflict = events[0].clone();
    if let Body::Receipt { event_id, .. } = &mut conflict.body {
        *event_id = [9; 16];
    }
    assert!(db.record_receipt(conflict.clone()).is_err());
    if let Body::Receipt {
        stage, seq, reason, ..
    } = &mut conflict.body
    {
        *seq = 3;
        *stage = Stage::Rejected;
        *reason = Reason::Policy;
    }
    assert!(db.record_receipt(conflict).is_err());
    assert_eq!(db.history().unwrap().len(), 3);
    db.published(d.transfer_id, d.publication_id).unwrap();
    assert!(db.replay(d.transfer_id, [1; 16], d.recipient).is_err());
}

#[test]
fn r4_10_directed_replay_returns_an_ack_not_another_file() {
    let dir = tempfile::tempdir().unwrap();
    let (db, mut d) = prepare(&dir);
    db.published(d.transfer_id, d.publication_id).unwrap();
    db.mark_ready(d.clone(), 1).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_delivered(d.clone(), 2).unwrap();
    d.publication_id = [6; 16];
    d.path = "different-temporary-path".into();
    db.replay(d.transfer_id, d.publication_id, d.recipient.clone())
        .unwrap();
    assert_eq!(
        db.known_delivery(d.clone()).unwrap().as_deref(),
        Some("DELIVERED")
    );
    assert!(!db.mark_ready(d.clone(), 3).unwrap());
    assert!(db.replay_receipt(d.clone(), 4).unwrap());
    assert!(!db.replay_receipt(d.clone(), 5).unwrap());
    assert!(db.pending_deliveries().unwrap().is_empty());
    let e = db.outbox().unwrap().pop().unwrap();
    assert_eq!(e.publication_id, d.publication_id);
    assert!(matches!(
        e.body,
        Body::Receipt {
            seq: 3,
            stage: Stage::Delivered,
            ..
        }
    ));
    let mut bad = e.clone();
    bad.target = Some("crypto".into());
    assert!(db.record_receipt(bad).is_err());
    let mut bad = e.clone();
    if let Body::Receipt { sha256, .. } = &mut bad.body {
        *sha256 = [2; 32];
    }
    assert!(db.record_receipt(bad).is_err());
    assert!(db.record_receipt(e).unwrap());
    assert_eq!(
        db.plan_for(d.transfer_id).unwrap(),
        Some(([2; 16], vec![8]))
    );
    d.manifest.name = "changed".into();
    assert!(db.known_delivery(d).is_err());
}

#[test]
fn r4_09_reused_event_fences_both_transfers_without_advancing_the_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.published(d.transfer_id, d.publication_id).unwrap();
    db.mark_ready(d.clone(), 1).unwrap();
    let event = db.outbox().unwrap().remove(0);
    db.record_receipt(event.clone()).unwrap();

    let mut other = db.transfer(d.transfer_id).unwrap();
    other.id = [10; 16];
    other.source = "second".into();
    other.spool = "other-copy".into();
    db.claim(other.clone()).unwrap();
    db.captured(other.id, d.manifest.sha256, d.manifest.size)
        .unwrap();
    db.plan(other.id, [11; 16], vec![8]).unwrap();
    db.published(other.id, [11; 16]).unwrap();
    let mut collision = event.clone();
    collision.transfer_id = other.id;
    collision.publication_id = [11; 16];
    let p = receipt_partition("archive");
    db.fence(p.clone(), 1, 25).unwrap();
    assert!(
        db.record_receipts_and_advance(
            std::slice::from_ref(&collision),
            vec![(p.clone(), 1, 26, 25)],
        )
        .is_err()
    );
    assert!(db.record_receipt(collision).is_err());
    drop(db);
    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    assert_eq!(db.position(p).unwrap(), Some((1, 25, 25)));
    assert_eq!(db.history().unwrap(), [event]);
    for transfer in [d.transfer_id, other.id] {
        assert!(db.replay(transfer, [12; 16], d.recipient.clone()).is_err());
    }
}

#[test]
fn r4_09_digest_conflict_requires_an_authorized_publication() {
    let dir = tempfile::tempdir().unwrap();
    let (db, d) = prepare(&dir);
    db.published(d.transfer_id, d.publication_id).unwrap();
    db.mark_ready(d.clone(), 1).unwrap();
    let mut event = db.outbox().unwrap().remove(0);
    if let Body::Receipt { sha256, .. } = &mut event.body {
        sha256[0] ^= 1;
    }
    event.publication_id = [15; 16];
    assert!(db.record_receipt(event.clone()).is_err());
    db.replay(d.transfer_id, event.publication_id, d.recipient.clone())
        .unwrap();
    event.target = Some("crypto".into());
    assert!(db.record_receipt(event.clone()).is_err());
    db.replay(d.transfer_id, [16; 16], d.recipient.clone())
        .unwrap();
    event.target = Some(d.recipient.clone());
    assert!(db.record_receipt(event.clone()).is_err());
    drop(db);
    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    assert!(db.history().unwrap().is_empty());
    assert!(
        db.replay(d.transfer_id, event.publication_id, d.recipient)
            .is_err()
    );
}

#[test]
fn r4_10_lost_ack_and_delayed_original_preserve_replay_identity_and_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let (db, mut d) = prepare(&dir);
    db.published(d.transfer_id, d.publication_id).unwrap();
    db.mark_ready(d.clone(), 1).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_delivered(d.clone(), 2).unwrap();
    let original = db.outbox().unwrap();
    assert!(
        db.replay(d.transfer_id, d.publication_id, d.recipient.clone())
            .is_err()
    );
    d.publication_id = [20; 16];
    db.replay(d.transfer_id, d.publication_id, d.recipient.clone())
        .unwrap();
    assert!(db.replay_receipt(d.clone(), 3).unwrap());
    let replay = db.outbox().unwrap().pop().unwrap();
    assert!(db.record_receipt(replay.clone()).unwrap());
    drop(db);

    // Both the registration response and the outbox ACK were lost.
    let db = Journal::open(&dir.path().join("db"), "test").unwrap();
    db.replay(d.transfer_id, d.publication_id, d.recipient.clone())
        .unwrap();
    assert!(
        db.replay(d.transfer_id, d.publication_id, "crypto".into())
            .is_err()
    );
    assert!(!db.replay_receipt(d.clone(), 4).unwrap());
    let pending = db.outbox().unwrap();
    assert_eq!(&pending[..2], &original);
    assert_eq!(&pending[2..], std::slice::from_ref(&replay));
    db.record_receipts_batch(&pending).unwrap();
    assert_eq!(db.history().unwrap().len(), 3);
    assert_eq!(
        db.receipts().unwrap().as_slice(),
        std::slice::from_ref(&replay)
    );
    let Body::Receipt {
        event_id,
        seq,
        stage,
        ..
    } = replay.body
    else {
        unreachable!()
    };
    assert_eq!((seq, stage), (3, Stage::Delivered));
    assert!(db.ack(event_id).unwrap());
    assert!(!db.replay_receipt(d.clone(), 5).unwrap());
    assert_eq!(db.outbox().unwrap(), original);
    assert!(db.pending_deliveries().unwrap().is_empty());
    assert_eq!(
        db.plan_for(d.transfer_id).unwrap(),
        Some(([2; 16], vec![8]))
    );
}

#[test]
fn r4_10_uncertain_blocks_replay_and_an_unproven_positive_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let (db, mut d) = prepare(&dir);
    db.published(d.transfer_id, d.publication_id).unwrap();
    db.mark_ready(d.clone(), 1).unwrap();
    db.output_intent(d.clone(), "out".into()).unwrap();
    db.mark_uncertain(d.clone(), 2).unwrap();
    let events = db.outbox().unwrap();
    db.record_receipt(events[1].clone()).unwrap();
    db.record_receipt(events[0].clone()).unwrap();
    d.publication_id = [30; 16];
    assert!(db.replay_receipt(d.clone(), 3).is_err());
    assert!(
        db.replay(d.transfer_id, d.publication_id, d.recipient)
            .is_err()
    );
    db.replay(d.transfer_id, [31; 16], "crypto".into()).unwrap();
    let mut success = events[0].clone();
    if let Body::Receipt {
        event_id,
        seq,
        stage,
        ..
    } = &mut success.body
    {
        *event_id = [32; 16];
        *seq = 3;
        *stage = Stage::Delivered;
    }
    assert!(db.record_receipt(success).is_err());
    assert_eq!(db.receipts().unwrap(), [events[1].clone()]);
    assert_eq!(db.outbox().unwrap(), events);
}
