//! Public journal behavior around the Valkey history transaction. The store
//! tests in backend/valkey.rs check the actual archive bytes and expiration.
use franzfer_core::{
    new_id,
    protocol::{Body, Envelope, Id, Manifest},
};
use franzfer_state::{
    Backend, CapturedPlan, Delivery, Error, HistoryPolicy, Journal, Partition, Result, Transfer,
};

fn delivery(n: u8) -> Delivery {
    Delivery {
        route: "reports".into(),
        sender: "gateway".into(),
        transfer_id: [n; 16],
        recipient: "archive".into(),
        publication_id: [n + 10; 16],
        revision: u64::MAX,
        manifest: Manifest {
            name: format!("report-{n}"),
            size: 42,
            sha256: [n; 32],
            business_id: None,
        },
        path: format!("inbox/{n}"),
    }
}

fn event_id(e: &Envelope) -> Id {
    let Body::Receipt { event_id, .. } = e.body else {
        panic!("expected receipt");
    };
    event_id
}

fn policy(recipient: bool) -> HistoryPolicy {
    HistoryPolicy {
        recipient,
        archived: false,
        recipients: 1,
        cutoff_ms: 100,
        keep: 0,
        ttl_secs: Some(60),
    }
}

fn partition(topic: &str) -> Partition {
    Partition {
        cluster: "lab".into(),
        group: "journal".into(),
        topic: topic.into(),
        partition: 0,
    }
}

fn receive(open: impl Fn(bool) -> Result<Journal>) -> Result<Vec<Envelope>> {
    let db = open(true)?;
    let p = policy(true);
    let offset = partition("files");
    db.fence(offset.clone(), 1, 0)?;
    db.ready_with_intent_batch(
        vec![(delivery(2), "out/2".into()), (delivery(1), "out/1".into())],
        10,
    )?;
    let ready = db.outbox()?;
    let mut wrong = delivery(1);
    wrong.path.clear();
    assert!(db.mark_moved_batch(vec![delivery(2), wrong], 20).is_err());
    drop(db);

    let db = open(false)?;
    assert_eq!(db.outbox()?, ready);
    assert_eq!(db.pending_deliveries()?.len(), 2);
    db.mark_moved_batch(vec![delivery(2), delivery(1)], 20)?;
    let mut archived = delivery(2);
    archived.path.clear();
    assert!(db.mark_archived(archived, 21)?);
    let mut events = db.outbox()?;
    assert_eq!(events.len(), 5);
    // A missing READY acknowledgement blocks even a confirmed DELIVERED.
    let pending = event_id(&ready[1]);
    let ids = events
        .iter()
        .map(event_id)
        .filter(|id| *id != pending)
        .collect();
    assert_eq!(db.ack_batch(ids)?, 4);
    assert_eq!(db.retire_history(p)?, 0);
    assert!(db.ack(pending)?);
    db.advance(offset.clone(), 1, 2, 0)?;
    assert_eq!(db.retire_history(p)?, 0);
    db.advance(offset, 1, 2, 2)?;
    for ttl_secs in [None, Some(0)] {
        assert!(db.retire_history(HistoryPolicy { ttl_secs, ..p }).is_err());
    }
    assert_eq!(db.retire_history(HistoryPolicy { cutoff_ms: 20, ..p })?, 0);
    assert_eq!(db.retire_history(HistoryPolicy { keep: 1, ..p })?, 0);
    assert_eq!(db.retire_history(p)?, 1);
    assert_eq!(db.retire_history(p)?, 0);
    assert_eq!(db.known_delivery(delivery(1))?, None);
    assert_eq!(db.known_delivery(delivery(2))?.as_deref(), Some("ARCHIVED"));
    assert_eq!(
        db.retire_history(HistoryPolicy {
            archived: true,
            ..p
        })?,
        1
    );

    // Retain a live inbox path, a targeted replay, an incident and an
    // uncertain installation, even when every event has been acknowledged.
    db.ready_with_intent_batch(
        (3..=6).map(|n| (delivery(n), format!("out/{n}"))).collect(),
        10,
    )?;
    assert!(db.mark_delivered(delivery(3), 20)?);
    db.mark_moved_batch(vec![delivery(4), delivery(5)], 20)?;
    assert!(db.mark_uncertain(delivery(6), 20)?);
    db.incident(delivery(5).publication_id.to_vec(), "hold".into(), 21)?;
    events.extend(db.outbox()?);
    let replay = Delivery {
        publication_id: [90; 16],
        ..delivery(4)
    };
    assert!(db.replay_receipt(replay.clone(), 22)?);
    assert!(!db.replay_receipt(replay, 23)?);
    assert_eq!(
        db.ack_batch(db.outbox()?.iter().map(event_id).collect())?,
        9
    );
    drop(db);

    let db = open(false)?;
    assert_eq!(db.retire_history(p)?, 0);
    assert_eq!(db.known_delivery(delivery(1))?, None);
    assert_eq!(db.known_delivery(delivery(2))?, None);
    assert_eq!(db.pending_archives()?.len(), 3);
    assert_eq!(db.pending_counts()?, (1, 0, 0));
    Ok(events)
}

fn send(open: impl Fn(bool) -> Result<Journal>, events: Vec<Envelope>) -> Result<()> {
    let db = open(true)?;
    let p = policy(false);
    let offset = partition("receipts");
    db.fence(offset.clone(), 1, 0)?;
    let jobs: Vec<_> = (1..=6).map(delivery).collect();
    db.claim_batch(
        jobs.iter()
            .map(|d| Transfer {
                id: d.transfer_id,
                route: d.route.clone(),
                revision: d.revision,
                sender: d.sender.clone(),
                source: d.manifest.name.clone(),
                spool: format!("spool/{}", d.manifest.name),
            })
            .collect(),
    )?;
    db.plan_batch(
        jobs.iter()
            .map(|d| CapturedPlan {
                id: d.transfer_id,
                digest: d.manifest.sha256,
                size: d.manifest.size,
                publication_id: d.publication_id,
                plan: vec![1],
            })
            .collect(),
    )?;
    db.object_ready(
        delivery(3).transfer_id,
        delivery(3).publication_id,
        "key".into(),
        "v1".into(),
    )?;
    assert_eq!(
        db.published_batch(
            jobs.iter()
                .map(|d| (d.transfer_id, d.publication_id))
                .collect()
        )?,
        jobs.len()
    );

    let id = delivery(1).transfer_id;
    let (first, rest): (Vec<_>, Vec<_>) = events.into_iter().partition(|e| e.transfer_id == id);
    assert_eq!(first.len(), 2);
    assert!(matches!(
        db.record_receipts_and_advance(&first, vec![(offset.clone(), 2, 2, 0)]),
        Err(Error::StalePosition)
    ));
    drop(db);

    let db = open(false)?;
    assert!(db.history()?.is_empty());
    assert_eq!(db.position(offset.clone())?, Some((1, 0, 0)));
    db.record_receipts_batch(&first[..1])?;
    assert_eq!(db.retire_history(p)?, 0);
    db.record_receipts_and_advance(&first[1..], vec![(offset.clone(), 1, 2, 0)])?;
    assert_eq!(db.retire_history(p)?, 0);
    db.advance(offset, 1, 2, 2)?;
    assert!(
        db.retire_history(HistoryPolicy { recipients: 0, ..p })
            .is_err()
    );
    assert_eq!(db.retire_history(HistoryPolicy { recipients: 2, ..p })?, 0);
    assert_eq!(db.retire_history(HistoryPolicy { cutoff_ms: 20, ..p })?, 0);
    assert_eq!(db.retire_history(p)?, 1);
    assert_eq!(db.stage(id)?, None);
    assert_eq!(db.plan_for(id)?, None);
    assert!(db.receipts_for(id)?.is_empty());

    db.replay(delivery(4).transfer_id, [90; 16], "archive".into())?;
    let subject = u128::from_be_bytes(delivery(5).transfer_id);
    db.start_request(
        new_id(),
        format!("retry/{subject:032x}/archive/hold"),
        "operator".into(),
        21,
    )?;
    db.record_receipts_batch(&rest)?;
    // Only the archived transfer is eligible. The remaining jobs have an
    // S3 version, a replay, a retry audit entry or a negative receipt.
    assert_eq!(db.retire_history(p)?, 1);
    drop(db);

    let db = open(false)?;
    assert_eq!(db.retire_history(p)?, 0);
    assert_eq!(db.stage(id)?, None);
    let archived = delivery(2).transfer_id;
    assert_eq!(db.stage(archived)?, None);
    assert_eq!(
        db.object_version(delivery(3).transfer_id, "key".into())?
            .as_deref(),
        Some("v1")
    );
    let retained: Vec<_> = rest
        .into_iter()
        .filter(|e| e.transfer_id != archived)
        .collect();
    assert_eq!(db.history()?, retained);
    Ok(())
}

fn exercise(variable: &str, aof: bool) -> Result<()> {
    let address = std::env::var(variable).expect("missing disposable Valkey address");
    let password = std::env::var("FRANZFER_TEST_VALKEY_PASSWORD").ok();
    let run = u128::from_be_bytes(new_id());
    let open = |owner: &str, create| {
        let namespace = format!("history-{run:032x}-{owner}");
        Journal::alternative(
            owner,
            create,
            Backend::Valkey {
                address: &address,
                password: password.as_deref(),
                namespace: &namespace,
                aof,
            },
        )
    };
    let events = receive(|create| open("receiver", create))?;
    send(|create| open("sender", create), events)?;
    // This integration binary runs only native Valkey tests. The SQLite
    // high-water mark detects even a temporary connection that was closed.
    // SAFETY: sqlite3_memory_highwater(0) takes no pointers and does not reset statistics.
    let peak = unsafe { rusqlite::ffi::sqlite3_memory_highwater(0) };
    eprintln!("Valkey aof={aof}, SQLite peak allocation {peak} bytes");
    assert_eq!(peak, 0);
    Ok(())
}

#[test]
#[ignore = "requires disposable FRANZFER_TEST_VALKEY with appendfsync always and TTL permissions"]
fn valkey_aof_history() -> Result<()> {
    exercise("FRANZFER_TEST_VALKEY", true)
}

#[test]
#[ignore = "requires disposable FRANZFER_TEST_VALKEY_RAM without persistence and with TTL permissions"]
fn valkey_ram_history() -> Result<()> {
    exercise("FRANZFER_TEST_VALKEY_RAM", false)
}
