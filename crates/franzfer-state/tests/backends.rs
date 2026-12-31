//! Exercise only the public Journal API, including reopening the projection.
use franzfer_core::{
    new_id,
    protocol::{Body, Envelope, Id, Manifest, Stage},
};
use franzfer_state::{
    Backend, CapturedPlan, Delivery, Error, Journal, Partition, Result, Transfer,
};

const OWNER: &str = "gateway-storage";
const GENERATION: u64 = u64::MAX - 1;
const INITIAL: i64 = i64::MAX - 10;

fn transfer(n: u8) -> Transfer {
    Transfer {
        id: [n; 16],
        route: "packages".into(),
        revision: u64::MAX,
        sender: "gateway".into(),
        source: format!("архив-{n}.enc"),
        spool: format!("spool/{n}"),
    }
}

fn plan(n: u8) -> CapturedPlan {
    CapturedPlan {
        id: [n; 16],
        digest: [n; 32],
        size: u64::MAX - u64::from(n),
        publication_id: [n + 1; 16],
        plan: vec![0, n, 255, 13, 10],
    }
}

fn delivery(n: u8) -> Delivery {
    let t = transfer(n);
    let p = plan(n);
    Delivery {
        route: t.route,
        sender: t.sender,
        transfer_id: t.id,
        recipient: "archive".into(),
        publication_id: p.publication_id,
        revision: t.revision,
        manifest: Manifest {
            name: t.source,
            size: p.size,
            sha256: p.digest,
            business_id: (n == 2).then(|| "Реестр №2".into()),
        },
        path: format!("inbox/{n}"),
    }
}

fn event_id(event: &Envelope) -> Id {
    match &event.body {
        Body::Receipt { event_id, .. } => *event_id,
        _ => panic!("expected receipt"),
    }
}

fn lifecycle(open: impl Fn(&str, bool) -> Result<Journal>, persistent: bool) -> Result<()> {
    // Offsets has no store. Exercise the same transitions within one process.
    let checkpoint = |db: Journal| {
        if !persistent {
            return Ok(db);
        }
        drop(db);
        open(OWNER, false)
    };
    let partition = Partition {
        cluster: "lab".into(),
        group: "archive".into(),
        topic: "transfers".into(),
        partition: 7,
    };
    // Deliberately insert in descending ID order. Queries must retain rowid
    // order, including after appending new events to a restored projection.
    let pair = |n| (transfer(n).id, plan(n).publication_id);
    let deliveries = vec![delivery(200), delivery(2)];
    let entries = vec![
        (delivery(200), "out/200".to_owned()),
        (delivery(2), "out/2".to_owned()),
    ];

    if persistent {
        assert!(open(OWNER, false).is_err());
    }
    let db = open(OWNER, true)?;
    assert!(db.bind_route("packages", u64::MAX, [9; 32])?);
    db.fence_initial(partition.clone(), GENERATION, INITIAL)?;
    let peer = Partition {
        partition: 8,
        ..partition.clone()
    };
    db.fence_initial(peer.clone(), GENERATION, INITIAL)?;
    db.claim_batch(vec![transfer(200), transfer(2)])?;
    assert!(db.claim_batch(vec![transfer(4), transfer(2)]).is_err());
    let db = checkpoint(db)?;
    assert_eq!(db.unfinished()?, [transfer(200), transfer(2)]);
    assert_eq!(db.pending_counts()?, (0, 0, 2));
    assert_eq!(db.stage(transfer(4).id)?, None);
    assert!(!db.bind_route("packages", u64::MAX, [9; 32])?);
    assert!(db.bind_route("packages", u64::MAX, [8; 32]).is_err());
    db.plan_batch(vec![plan(200), plan(2)])?;
    db.object_ready(pair(200).0, pair(200).1, "key".into(), "ver".into())?;
    assert_eq!(db.published_batch(vec![pair(200), pair(2)])?, 2);
    db.ready_with_intent_batch(entries.clone(), u64::MAX - 1)?;
    let batch = |generation, ack| {
        vec![
            (partition.clone(), GENERATION, INITIAL + 2, ack),
            (peer.clone(), generation, INITIAL + 2, ack),
        ]
    };
    assert!(db.advance_batch(batch(GENERATION - 1, INITIAL)).is_err());
    assert_eq!(
        db.position(partition.clone())?,
        Some((GENERATION, INITIAL, INITIAL))
    );
    db.advance_batch(batch(GENERATION, INITIAL))?;
    let ready = db.outbox()?;
    assert_eq!(ready.len(), 2);
    let mut wrong = delivery(2);
    wrong.path = "other/inbox".into();
    assert!(
        db.mark_delivered_batch(vec![delivery(200), wrong], 1)
            .is_err()
    );
    let db = if persistent {
        drop(db);
        assert!(matches!(
            open("wrong-storage", false),
            Err(Error::Conflict("wrong storage ID"))
        ));
        assert!(open(OWNER, true).is_err());
        open(OWNER, false)?
    } else {
        db
    };
    assert_eq!(
        db.position(partition.clone())?,
        Some((GENERATION, INITIAL + 2, INITIAL))
    );
    assert!(
        db.advance(partition.clone(), GENERATION - 1, INITIAL + 2, INITIAL)
            .is_err()
    );
    assert!(
        db.advance(partition.clone(), GENERATION, INITIAL + 3, INITIAL + 3)
            .is_err()
    );
    assert!(
        db.advance_batch(batch(GENERATION - 1, INITIAL + 2))
            .is_err()
    );
    assert_eq!(
        db.position_for_start(partition.clone(), true)?,
        Some((GENERATION, INITIAL + 2, INITIAL))
    );
    db.advance_batch(batch(GENERATION, INITIAL + 2))?;
    assert_eq!(
        db.position(peer)?,
        Some((GENERATION, INITIAL + 2, INITIAL + 2))
    );
    assert_eq!(db.transfer(transfer(200).id)?, transfer(200));
    assert_eq!(db.plan_for(pair(2).0)?, Some((pair(2).1, plan(2).plan)));
    assert_eq!(
        db.object_version(pair(200).0, "key".into())?.as_deref(),
        Some("ver")
    );
    assert_eq!(db.published_batch(vec![pair(200), pair(2)])?, 0);
    assert!(db.ready_with_intent_batch(entries.clone(), 2).is_err());
    let pending = entries
        .into_iter()
        .map(|(d, path)| (d, "OUTPUT_INTENT".to_owned(), Some(path)))
        .collect::<Vec<_>>();
    assert_eq!(db.pending_deliveries()?, pending);
    assert_eq!(db.pending_counts()?, (2, 2, 0));
    assert_eq!(db.outbox()?, ready);
    db.mark_delivered_batch(deliveries.clone(), u64::MAX)?;
    let events = db.outbox()?;
    assert_eq!(events.len(), 4);
    assert_eq!(&events[..2], ready.as_slice());
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.transfer_id, deliveries[index % 2].transfer_id);
        let Body::Receipt { seq, stage, .. } = &event.body else {
            panic!("expected receipt");
        };
        let expected = if index < 2 {
            (1, Stage::Ready)
        } else {
            (2, Stage::Delivered)
        };
        assert_eq!((*seq, *stage), expected);
    }

    // A conflicting entry rolls back all earlier receipts in the same batch.
    let mut conflict = events[0].clone();
    conflict.created_ms ^= 1;
    assert!(
        db.record_receipts_batch(&[events[0].clone(), conflict.clone()])
            .is_err()
    );
    let db = checkpoint(db)?;
    assert!(db.history()?.is_empty());
    assert!(db.pending_deliveries()?.is_empty());
    assert_eq!(db.pending_archives()?, deliveries);
    assert_eq!(db.outbox()?, events);
    assert!(db.mark_delivered_batch(deliveries, 3).is_err());
    assert!(
        db.fence_initial(partition.clone(), GENERATION + 1, INITIAL + 2)
            .is_err()
    );
    // Delayed READY must not supersede DELIVERED or reorder receipt history.
    let history: Vec<_> = events.iter().rev().cloned().collect();
    let receipt_partition = Partition {
        group: "franzfer.v1.receipts.packages.gateway".into(),
        topic: "franzfer.v1.receipt.packages.archive".into(),
        ..partition.clone()
    };
    db.fence(receipt_partition.clone(), GENERATION, INITIAL)?;
    db.record_receipts_and_advance(
        &history,
        vec![(receipt_partition.clone(), GENERATION, INITIAL + 4, INITIAL)],
    )?;
    db.record_receipts_batch(&history)?;
    assert_eq!(
        db.ack_batch(vec![event_id(&events[0]), event_id(&events[2])])?,
        2
    );
    let db = checkpoint(db)?;
    assert_eq!(
        db.position(receipt_partition)?,
        Some((GENERATION, INITIAL + 4, INITIAL))
    );
    assert_eq!(db.outbox()?, [events[1].clone(), events[3].clone()]);
    assert!(!db.ack(event_id(&events[0]))?);
    assert_eq!(db.ack_batch(events.iter().map(event_id).collect())?, 2);
    assert!(!db.record_receipt(events[0].clone())?);
    // Unlike the batch failure above, a single contradiction commits an
    // incident even though the operation returns an error. It fences replay.
    db.replay(pair(200).0, [40; 16], "archive".into())?;
    assert!(db.record_receipt(conflict).is_err());
    let db = checkpoint(db)?;
    assert!(db.replay(pair(200).0, [41; 16], "archive".into()).is_err());
    assert_eq!(db.history()?, history);
    assert_eq!(db.receipts()?, history[..2]);
    for event in &history[..2] {
        assert_eq!(
            db.receipts_for(event.transfer_id)?,
            std::slice::from_ref(event)
        );
    }
    assert!(db.receipts_for([0; 16])?.is_empty());
    assert_eq!(db.pending_counts()?, (0, 0, 0));
    assert!(db.outbox()?.is_empty());
    assert_eq!(
        db.position(partition.clone())?,
        Some((GENERATION, INITIAL + 2, INITIAL + 2))
    );
    drop(db);
    if !persistent {
        let fresh = open(OWNER, false)?;
        assert!(fresh.history()?.is_empty());
        assert!(fresh.pending_archives()?.is_empty());
        assert_eq!(fresh.position(partition)?, None);
        assert_eq!(fresh.stage(pair(200).0)?, None);
    }
    Ok(())
}

#[test]
fn fjall_restores_the_journal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal");
    lifecycle(
        |id, create| Journal::alternative(id, create, Backend::Fjall(&path)),
        true,
    )
}

#[test]
fn offsets_keeps_no_local_history_on_restart() -> Result<()> {
    lifecycle(
        |id, create| Journal::alternative(id, create, Backend::Offsets),
        false,
    )
}

fn private_dir() -> Result<tempfile::TempDir> {
    let dir = tempfile::tempdir()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

#[test]
fn disk_projection_preserves_fjall_and_volatile_offsets_semantics() -> Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("kv");
    lifecycle(
        |id, create| {
            Journal::alternative_on_disk(id, create, Backend::Fjall(&path), dir.path(), 16, 0)
        },
        true,
    )?;
    // A different projection policy does not change the stored KV schema.
    let reopened = Journal::alternative(OWNER, false, Backend::Fjall(&path))?;
    assert_eq!(reopened.receipts()?.len(), 2);
    drop(reopened);
    lifecycle(
        |id, create| Journal::alternative_on_disk(id, create, Backend::Offsets, dir.path(), 16, 0),
        false,
    )
}

#[test]
fn projection_after_abrupt_exit_is_discarded_not_recovered() -> Result<()> {
    const CHILD: &str = "FRANZFER_TEST_ABRUPT_PROJECTION_DIR";
    let open = |path: &std::path::Path| {
        Journal::alternative_on_disk(OWNER, false, Backend::Offsets, path, 16, 0)
    };
    if let Some(dir) = std::env::var_os(CHILD) {
        let db = open(std::path::Path::new(&dir))?;
        db.claim_batch(vec![transfer(12)])?;
        // Skip all Rust destructors, leaving a nonempty working database.
        std::process::exit(0);
    }
    let dir = private_dir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "projection_after_abrupt_exit_is_discarded_not_recovered",
        ])
        .env(CHILD, dir.path())
        .status()?;
    assert!(status.success());
    let scratch = dir.path().join(".projection-v1");
    assert_eq!(std::fs::read_dir(&scratch)?.count(), 2);
    let db = open(dir.path())?;
    assert!(db.unfinished()?.is_empty());
    assert!(open(dir.path()).is_err());
    assert_eq!(db.settings()?, ("memory".into(), 0, true));
    drop(db);
    assert_eq!(std::fs::read_dir(&scratch)?.count(), 1);
    assert!(scratch.join("owner.lock").is_file());
    Ok(())
}

#[test]
fn projection_refuses_disk_pressure_and_unrelated_files() -> Result<()> {
    let dir = private_dir()?;
    let open = |mib, reserve| {
        Journal::alternative_on_disk(OWNER, false, Backend::Offsets, dir.path(), mib, reserve)
    };
    assert!(open(15, 0).is_err());
    assert!(open(65537, 0).is_err());
    assert!(open(16, u64::MAX).is_err());
    let foreign = dir.path().join(".projection-v1/unknown.sqlite");
    std::fs::write(&foreign, b"private")?;
    assert!(open(16, 0).is_err());
    assert_eq!(std::fs::read(&foreign)?, b"private");
    Ok(())
}

fn valkey(variable: &str, aof: bool) -> Result<()> {
    let address = std::env::var(variable).expect("missing disposable Valkey address");
    let password = std::env::var("FRANZFER_TEST_VALKEY_PASSWORD").ok();
    let namespace = format!("journal-test-{:032x}", u128::from_be_bytes(new_id()));
    let open = |id: &str, create| {
        Journal::alternative(
            id,
            create,
            Backend::Valkey {
                address: &address,
                password: password.as_deref(),
                namespace: &namespace,
                aof,
            },
        )
    };
    // Only the client restarts. RAM mode requires the same live server.
    lifecycle(open, true)?;
    let owner = open(OWNER, false)?;
    let stale = open(OWNER, false)?;
    assert!(owner.bind_route("next", 2, [1; 32])?);
    assert!(stale.bind_route("next", 2, [2; 32]).is_err());
    assert!(matches!(stale.settings(), Err(Error::Stopped)));
    drop((owner, stale));
    assert!(!open(OWNER, false)?.bind_route("next", 2, [1; 32])?);
    Ok(())
}

#[test]
#[ignore = "requires disposable FRANZFER_TEST_VALKEY with appendfsync always"]
fn valkey_aof_restores_the_journal() -> Result<()> {
    valkey("FRANZFER_TEST_VALKEY", true)
}

#[test]
#[ignore = "requires disposable FRANZFER_TEST_VALKEY_RAM without persistence"]
fn valkey_ram_restores_while_the_server_is_alive() -> Result<()> {
    valkey("FRANZFER_TEST_VALKEY_RAM", false)
}

// These tests own a unique namespace on an operator-supplied disposable AOF lab.
fn discovery_lifecycle(sentinel: Option<&str>, seeds: &[String], nodes: &[String]) -> Result<()> {
    let namespace = format!("discovery-test-{:032x}", u128::from_be_bytes(new_id()));
    lifecycle(
        |id, create| {
            Journal::alternative(
                id,
                create,
                Backend::ValkeyDiscovery(franzfer_state::ValkeyDiscovery {
                    seeds,
                    nodes,
                    sentinel,
                    password: None,
                    sentinel_password: None,
                    ca: None,
                    namespace: &namespace,
                    aof: true,
                }),
            )
        },
        true,
    )
}

#[test]
#[ignore = "requires disposable Sentinel, its service name and an allowed loopback primary"]
fn valkey_sentinel_restores_the_journal() -> Result<()> {
    let service = std::env::var("FRANZFER_TEST_SENTINEL_SERVICE").expect("missing service");
    discovery_lifecycle(
        Some(&service),
        &[std::env::var("FRANZFER_TEST_SENTINEL").expect("missing Sentinel address")],
        &[std::env::var("FRANZFER_TEST_VALKEY").expect("missing primary address")],
    )
}

#[test]
#[ignore = "requires a disposable comma-separated list of loopback Valkey Cluster primaries"]
fn valkey_cluster_restores_the_journal() -> Result<()> {
    let nodes: Vec<_> = std::env::var("FRANZFER_TEST_VALKEY_CLUSTER")
        .expect("missing cluster addresses")
        .split(',')
        .map(str::to_owned)
        .collect();
    discovery_lifecycle(None, &nodes[..1], &nodes)
}
