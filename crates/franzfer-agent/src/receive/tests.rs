use super::*;
use std::fs as disk;

mod contracts;
mod crash;
mod interrupted;

fn staged(root: &Path) -> Result<(Config, Journal, Delivery)> {
    let template = include_str!("../../../../deploy/examples/franzfer.toml")
        .replace("/srv/franzfer", &root.to_string_lossy().replace('\\', "/"));
    let c: Config = toml::from_str(&format!(
        "recipient=\"archive\"\narchive_local=true\n{template}"
    ))?;
    disk::create_dir(&c.exchange)?;
    disk::create_dir(&c.state)?;
    for dir in fs::storage_dirs(&c) {
        disk::create_dir(c.state.join(dir))?;
    }
    let j = Journal::create(&root.join("test.db"), "owner")?;
    let transfer_id = [1; 16];
    let path = c
        .state
        .join("inbox")
        .join(format!("{}.bin", hex::encode(transfer_id)));
    disk::write(&path, b"abc")?;
    let (sha256, size) = sha256(fs::regular(&path)?)?;
    let d = Delivery {
        route: c.route.clone(),
        sender: c.sender.clone(),
        recipient: "archive".into(),
        revision: c.revision,
        publication_id: [2; 16],
        transfer_id,
        path: path.to_str().unwrap().into(),
        manifest: Manifest {
            name: "sample.enc".into(),
            size,
            sha256,
            business_id: None,
        },
    };
    Ok((c, j, d))
}

fn fixture(root: &Path) -> Result<(Config, Journal, Delivery)> {
    let (c, j, d) = staged(root)?;
    j.mark_ready(d.clone(), now())?;
    Ok((c, j, d))
}

#[test]
fn larger_receipt_batch_only_for_kafka_sqlite_full() -> Result<()> {
    use crate::config::{JournalBackend, Mode};
    use std::time::{Duration, Instant};

    let tmp = tempfile::tempdir()?;
    let (mut c, _j, _) = staged(tmp.path())?;
    let mut batch = ReceiptBatch {
        count: 31,
        first: None,
    };
    assert!(!batch.due(&c));
    batch.add();
    assert!(batch.due(&c));
    let digest = c.digest()?;
    c.receipt_batch_files = Some(64);
    assert_eq!(c.digest()?, digest);
    assert!(!batch.due(&c));
    c.receipt_batch_files = Some(1);
    assert!(batch.due(&c));
    c.receipt_batch_files = None;
    batch.count = 1;
    batch.first = Some(Instant::now() - Duration::from_secs(1));
    assert!(batch.due(&c));
    for mode in [Mode::Auto, Mode::S3Only] {
        c.mode = mode;
        assert_eq!(receipt_batch_files(&c), 16);
    }
    c.mode = Mode::KafkaOnly;
    c.process_durability = true;
    assert_eq!(receipt_batch_files(&c), 16);
    c.process_durability = false;
    for backend in [
        JournalBackend::Offsets,
        JournalBackend::Fjall,
        JournalBackend::Valkey,
    ] {
        c.journal_backend = backend;
        assert_eq!(receipt_batch_files(&c), 16);
    }
    Ok(())
}

#[test]
fn sqlite_acknowledges_sixty_four_events_idempotently() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = staged(tmp.path())?;
    let files: Vec<_> = (0..32)
        .map(|i| Delivery {
            transfer_id: [i; 16],
            publication_id: [i + 32; 16],
            ..d.clone()
        })
        .collect();
    let intents = files
        .iter()
        .enumerate()
        .map(|(i, file)| (file.clone(), format!("out-{i}")));
    j.ready_with_intent_batch(intents.collect(), now())?;
    j.mark_delivered_batch(files, now())?;
    let ids: Vec<_> = j
        .outbox()?
        .into_iter()
        .map(|e| match e.body {
            Body::Receipt { event_id, .. } => event_id,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(ids.len(), 2 * receipt_batch_files(&c));
    assert_eq!(j.ack_batch(ids.clone())?, 64);
    assert_eq!(j.ack_batch(ids)?, 0);
    assert!(j.outbox()?.is_empty());
    Ok(())
}

fn inline(d: &Delivery, index: u8) -> kafka::Record {
    let mut manifest = d.manifest.clone();
    manifest.name = format!("file-{index}.enc");
    kafka::Record {
        wire_bytes: 150,
        key: ("data".into(), 0),
        offset: i64::from(index),
        data: Envelope {
            route: d.route.clone(),
            revision: d.revision,
            sender: d.sender.clone(),
            transfer_id: [index; 16],
            publication_id: [index + 10; 16],
            minor: 0,
            target: None,
            created_ms: 123,
            body: Body::Inline {
                manifest,
                data: b"abc".to_vec(),
            },
        },
    }
}

fn multipart(d: &Delivery, id: u8) -> [kafka::Record; 3] {
    let mut records = std::array::from_fn(|_| inline(d, id));
    let mut manifest = d.manifest.clone();
    manifest.name = format!("file-{id}.enc");
    records[0].data.body = Body::Begin {
        manifest,
        chunk_bytes: 3,
        part_count: 1,
    };
    records[1].data.body = Body::Chunk {
        index: 0,
        data: b"abc".to_vec(),
    };
    records[2].data.body = Body::End {
        part_count: 1,
        sha256: d.manifest.sha256,
    };
    records
}

#[tokio::test]
async fn publication_reservation_cannot_cross_partitions_or_topics() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.partitions = 2;
    let mut a = Assemblies::new();
    let [begin, chunk, end] = multipart(&d, 2);
    for r in [&begin, &begin, &chunk] {
        assert!(matches!(
            receive(&c, &j, &mut a, r, &|| Ok(())).await?,
            Accepted::Partial
        ));
    }
    let [foreign, ..] = multipart(&d, 3);
    let mut replay = inline(&d, 2);
    replay.data.target = c.recipient.clone();
    replay.key.0 = replay.data.topic();
    for mut r in [foreign, inline(&d, 3), replay] {
        r.data.publication_id = begin.data.publication_id;
        r.key.1 = partition(&r.data.transfer_id, c.partitions).unwrap() as i32;
        let err = receive(&c, &j, &mut a, &r, &|| Ok(()))
            .await
            .err()
            .context("accepted foreign publication")?;
        assert!(err.to_string().contains("reserved by another assembly"));
        assert!(a.reserved.contains_key(&begin.data.publication_id));
        assert_eq!(a.active.len(), 1);
    }
    assert!(matches!(
        receive(&c, &j, &mut a, &end, &|| Ok(())).await?,
        Accepted::Staged(_)
    ));
    assert!(a.reserved.is_empty());
    Ok(())
}

#[tokio::test]
async fn claim_cannot_release_an_unfinished_publication() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = fixture(tmp.path())?;
    let mut a = Assemblies::new();
    let mut r = inline(&d, 3);
    r.data.body = Body::Begin {
        manifest: d.manifest.clone(),
        chunk_bytes: 3,
        part_count: 1,
    };
    assert!(matches!(
        receive(&c, &j, &mut a, &r, &|| Ok(())).await?,
        Accepted::Partial
    ));
    r.data.transfer_id = d.transfer_id;
    r.data.body = Body::Claim {
        manifest: d.manifest,
        profile: "p".into(),
        object_key: "k".into(),
        version_id: "v".into(),
    };
    let result = receive(&c, &j, &mut a, &r, &|| Ok(())).await;
    assert!(
        result
            .err()
            .is_some_and(|e| e.to_string().contains("Claim conflicts"))
    );
    assert!(a.reserved.contains_key(&r.data.publication_id));
    Ok(())
}

#[test]
fn carry_only_the_unfinished_suffix() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (_, _, d) = staged(tmp.path())?;
    let mut chunk = inline(&d, 3);
    chunk.data.body = Body::Chunk {
        index: 0,
        data: vec![0],
    };
    assert!(chunk.continuation());
    let mut window = vec![inline(&d, 1), inline(&d, 2), chunk];
    assert!(!window[0].continuation());
    let ready = kafka::ready_prefix(&window);
    assert_eq!(ready, 2);
    window.drain(..ready);
    assert_eq!(window[0].offset, 3);
    assert_eq!(kafka::ready_prefix(&window), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_move_wave_can_discard_parts_and_replay_private_files() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    let pair = [inline(&d, 2), inline(&d, 3)];
    let inbox = c.state.join("inbox");
    let mut begin = inline(&d, 4);
    begin.data.body = Body::Begin {
        manifest: d.manifest.clone(),
        chunk_bytes: 2,
        part_count: 2,
    };
    let mut wave = Assemblies {
        defer_inbox_sync: true,
        ..Default::default()
    };
    assert!(matches!(
        receive(&c, &j, &mut wave, &begin, &|| Ok(())).await?,
        Accepted::Partial
    ));
    assert_eq!(disk::read_dir(c.state.join("stage"))?.count(), 0);
    assert_eq!(disk::read_dir(&inbox)?.count(), 2);
    drop(wave);
    let mut results = receive_batch(&c, &j, &Assemblies::new(), &pair).await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| matches!(r, Ok(Accepted::Staged(_)))));
    assert!(publish_wave(&c, &j, &mut results, || bail!("revoked")).is_err());
    assert!(j.pending_deliveries()?.is_empty());
    drop(results);
    drop(j);
    fs::clear_incomplete(&inbox)?;
    assert_eq!(disk::read_dir(&inbox)?.count(), 3);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    assert!(j.outbox()?.is_empty());
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
    let mut results = receive_batch(&c, &j, &Assemblies::new(), &pair).await;
    publish_wave(&c, &j, &mut results, || Ok(()))?;
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 2);
    assert_eq!(j.outbox()?.len(), 4);
    Ok(())
}

#[tokio::test]
async fn r4_07_late_file_cannot_authorize_ready_after_revocation() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    let mut r = inline(&d, 2);
    let p = franzfer_state::Partition {
        cluster: c.cluster.clone(),
        group: "receiver".into(),
        topic: r.key.0.clone(),
        partition: r.key.1,
    };
    j.fence(p.clone(), 1, r.offset)?;
    let start = r.offset;
    let bytes = [42u8; 32];
    let (digest, size) = sha256(&bytes[..])?;
    let mut assemblies = Assemblies::new();
    r.data.body = Body::Begin {
        manifest: Manifest {
            size,
            sha256: digest,
            ..d.manifest
        },
        chunk_bytes: 1,
        part_count: 32,
    };
    receive(&c, &j, &mut assemblies, &r, &|| Ok(())).await?;
    for index in 0..32 {
        r.offset += 1;
        r.data.body = Body::Chunk {
            index,
            data: vec![42],
        };
        receive(&c, &j, &mut assemblies, &r, &|| Ok(())).await?;
    }
    r.offset += 1;
    r.data.body = Body::End {
        part_count: 32,
        sha256: digest,
    };
    assert!(r.expensive());
    // Hold the final result after the disk barrier. A second generation
    // acquires the cursor before the original owner may register READY.
    let inbox = c
        .state
        .join("inbox")
        .join(format!("{}.bin", hex::encode(r.data.transfer_id)));
    let handover = || -> Result<()> {
        std::thread::scope(|scope| {
            scope
                .spawn(|| -> Result<()> {
                    assert_eq!(disk::read(&inbox)?, bytes);
                    assert!(j.pending_deliveries()?.is_empty());
                    j.fence(p.clone(), 2, start)?;
                    Ok(())
                })
                .join()
                .unwrap()
        })?;
        ensure!(j.position(p.clone())? == Some((1, start, start)), "revoked");
        Ok(())
    };
    let err = receive(&c, &j, &mut assemblies, &r, &handover)
        .await
        .err()
        .context("stale READY")?;
    assert_eq!(err.to_string(), "revoked");
    assert_eq!(j.position(p)?, Some((2, start, start)));
    assert!(j.pending_deliveries()?.is_empty());
    assert!(j.outbox()?.is_empty());
    recover(&c, &j, || Ok(()))?;
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn full_inbox_rechecks_inline_before_reusing_an_unregistered_file() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    c.max_file_bytes = d.manifest.size;
    c.spool_quota = d.manifest.size;
    assert_eq!(fs::capacity(&c)?, 0);
    let record = inline(&d, 1);
    let output = c.exchange.join("file-1.enc");
    disk::write(&d.path, b"bad")?;
    assert!(
        receive(&c, &j, &mut Assemblies::new(), &record, &|| Ok(()))
            .await
            .is_err()
    );
    assert_eq!(disk::read(&d.path)?, b"bad");
    assert!(j.outbox()?.is_empty());
    assert!(!output.exists());

    disk::write(&d.path, b"abc")?;
    let Accepted::Staged(prepared) =
        receive(&c, &j, &mut Assemblies::new(), &record, &|| Ok(())).await?
    else {
        panic!("expected verified inbox file")
    };
    assert_eq!(disk::read_dir(c.state.join("stage"))?.count(), 0);
    assert!(j.outbox()?.is_empty());
    publish(&c, &j, *prepared, || Ok(()))?;
    assert_eq!(disk::read(output)?, b"abc");
    assert!(!Path::new(&d.path).exists());
    assert_eq!(j.outbox()?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn full_inbox_replay_requires_matching_chunks_coverage_and_digest() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.max_file_bytes = d.manifest.size;
    c.spool_quota = d.manifest.size;
    let mut begin = inline(&d, 1);
    begin.data.body = Body::Begin {
        manifest: d.manifest.clone(),
        chunk_bytes: 2,
        part_count: 2,
    };
    let chunk = |index, bytes: &[u8]| {
        let mut r = inline(&d, 1);
        r.data.body = Body::Chunk {
            index,
            data: bytes.to_vec(),
        };
        r
    };
    let mut end = inline(&d, 1);
    end.data.body = Body::End {
        part_count: 2,
        sha256: d.manifest.sha256,
    };
    let first = chunk(0, b"ab");
    let last = chunk(1, b"c");
    let bad = chunk(0, b"xy");
    for invalid in [&bad, &end] {
        let mut a = Assemblies::new();
        for record in [&begin, &last] {
            assert!(matches!(
                receive(&c, &j, &mut a, record, &|| Ok(())).await?,
                Accepted::Partial
            ));
        }
        assert!(receive(&c, &j, &mut a, invalid, &|| Ok(())).await.is_err());
        assert_eq!(disk::read(&d.path)?, b"abc");
        assert!(j.outbox()?.is_empty());
    }
    let replay = async || -> Result<Assemblies> {
        let mut a = Assemblies::new();
        for record in [&begin, &last, &begin, &first, &first] {
            assert!(matches!(
                receive(&c, &j, &mut a, record, &|| Ok(())).await?,
                Accepted::Partial
            ));
        }
        assert_eq!(disk::read_dir(c.state.join("stage"))?.count(), 0);
        Ok(a)
    };
    let mut a = replay().await?;
    disk::write(&d.path, b"xyz")?;
    assert!(receive(&c, &j, &mut a, &end, &|| Ok(())).await.is_err());
    assert!(j.outbox()?.is_empty());
    disk::write(&d.path, b"abc")?;

    let mut a = replay().await?;
    let Accepted::Staged(prepared) = receive(&c, &j, &mut a, &end, &|| Ok(())).await? else {
        panic!("expected verified inbox file")
    };
    publish(&c, &j, *prepared, || Ok(()))?;
    let output = c.exchange.join(&d.manifest.name);
    assert_eq!(disk::read(&output)?, b"abc");
    disk::remove_file(&output)?;
    let mut a = replay().await?;
    assert!(matches!(
        receive(&c, &j, &mut a, &end, &|| Ok(())).await?,
        Accepted::Complete
    ));
    assert!(!output.exists());
    assert_eq!(disk::read(&d.path)?, b"abc");
    assert_eq!(j.outbox()?.len(), 2);
    let mut retry = inline(&d, 1);
    retry.data.target = c.recipient.clone();
    retry.data.publication_id = [77; 16];
    retry.data.body = Body::Inline {
        manifest: d.manifest,
        data: b"abc".to_vec(),
    };
    let err = receive(&c, &j, &mut a, &retry, &|| bail!("revoked"))
        .await
        .err()
        .context("stale receipt")?;
    assert_eq!(err.to_string(), "revoked");
    assert_eq!(j.outbox()?.len(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn move_wave_retires_only_delivered_sources_and_suppresses_replay() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    let pair = [inline(&d, 2), inline(&d, 3)];
    let mut results = receive_batch(&c, &j, &Assemblies::new(), &pair).await;
    assert_eq!(results.len(), 2);
    let inbox = c.state.join("inbox");
    assert_eq!(disk::read_dir(&inbox)?.count(), 3);
    publish_wave(&c, &j, &mut results, || Ok(()))?;
    for i in [2, 3] {
        let path = c.exchange.join(format!("file-{i}.enc"));
        assert_eq!(disk::read(&path)?, b"abc");
        disk::remove_file(path)?;
    }
    assert_eq!(disk::read_dir(&inbox)?.count(), 1);
    drop(j);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    recover(&c, &j, || Ok(()))?;
    let results = receive_batch(&c, &j, &Assemblies::new(), &pair).await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| matches!(r, Ok(Accepted::Complete))));
    assert_eq!(j.outbox()?.len(), 4);
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
    assert_eq!(disk::read_dir(&inbox)?.count(), 1);
    Ok(())
}

#[test]
fn move_recovery_rechecks_content_and_does_not_replace() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = fixture(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    let dst = c.exchange.join(&d.manifest.name);
    disk::write(&dst, b"other")?;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert_eq!(disk::read(&dst)?, b"other");
    disk::remove_file(&dst)?;
    disk::write(&d.path, b"bad")?;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert!(!dst.exists());
    disk::write(&d.path, b"abc")?;
    recover(&c, &j, || Ok(()))?;
    assert!(!Path::new(&d.path).exists());
    assert_eq!(disk::read(&dst)?, b"abc");
    assert_eq!(j.known_delivery(d)?.as_deref(), Some("DELIVERED"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_wave_confirms_only_after_all_installs() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.receive_workers = 2;
    let pair = [inline(&d, 2), inline(&d, 3)];
    assert_eq!(independent_prefix(&pair, 2, 5).1, 3);
    assert_eq!(independent_prefix(&pair, 2, 6).1, 6);
    let mut results = receive_batch(&c, &j, &Assemblies::new(), &pair).await;
    assert_eq!(results.len(), 2);
    publish_wave(&c, &j, &mut results, || Ok(()))?;
    assert!(results.iter().all(|r| matches!(r, Ok(Accepted::Complete))));
    for i in [2, 3] {
        let path = c.exchange.join(format!("file-{i}.enc"));
        assert_eq!(disk::read(&path)?, b"abc");
        disk::remove_file(path)?;
    }
    let events = j.outbox()?;
    assert_eq!(events.len(), 4);
    for (i, event) in events.iter().enumerate() {
        assert_eq!(event.transfer_id, [(2 + i % 2) as u8; 16]);
        let Body::Receipt { stage, seq, .. } = event.body else {
            unreachable!()
        };
        assert_eq!(
            (stage, seq),
            if i < 2 {
                (Stage::Ready, 1)
            } else {
                (Stage::Delivered, 2)
            }
        );
    }
    drop(j);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    recover(&c, &j, || Ok(()))?;
    assert_eq!(events, j.outbox()?);
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_install_or_failed_commit_fences_entire_wave() -> Result<()> {
    for conflict in [true, false] {
        let tmp = tempfile::tempdir()?;
        let (mut c, j, d) = staged(tmp.path())?;
        c.archive_local = false;
        c.receive_workers = 2;
        let pair = [inline(&d, 2), inline(&d, 3)];
        let mut results = receive_batch(&c, &j, &Assemblies::new(), &pair).await;
        let first = c.exchange.join("file-2.enc");
        let second = c.exchange.join("file-3.enc");
        if conflict {
            disk::write(&second, b"existing")?;
        } else {
            // Force the second row to fail in each transaction. The first
            // row and its corresponding outbox event must roll back too.
            let mut intents = Vec::new();
            for result in &results {
                let Ok(Accepted::Staged(prepared)) = result else {
                    panic!("expected prepared output")
                };
                let path = c.exchange.join(&prepared.delivery.manifest.name);
                intents.push((
                    prepared.delivery.clone(),
                    path.to_string_lossy().into_owned(),
                ));
            }
            let first_entry = intents[0].clone();
            assert!(
                j.ready_with_intent_batch(vec![first_entry.clone(), first_entry.clone()], now())
                    .is_err()
            );
            assert!(j.pending_deliveries()?.is_empty());
            assert!(j.outbox()?.is_empty());
            j.ready_with_intent_batch(intents, now())?;
            for result in &results {
                let Ok(Accepted::Staged(prepared)) = result else {
                    panic!("expected prepared output")
                };
                fs::install(
                    prepared.temporary.as_ref().unwrap(),
                    &c.exchange.join(&prepared.delivery.manifest.name),
                )?;
            }
            assert!(
                j.mark_delivered_batch(vec![first_entry.0.clone(), first_entry.0], now())
                    .is_err()
            );
        }
        if conflict {
            assert!(publish_wave(&c, &j, &mut results, || Ok(())).is_err());
            assert_eq!(disk::read(&second)?, b"existing");
        } else {
            assert_eq!(disk::read(&second)?, b"abc");
        }
        assert_eq!(disk::read(&first)?, b"abc");
        disk::remove_file(&first)?;
        assert_eq!(j.outbox()?.len(), 2);
        drop(j);
        let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
        for _ in 0..2 {
            assert!(recover(&c, &j, || Ok(())).is_err());
            let pending = j.pending_deliveries()?;
            assert_eq!(pending.len(), 2);
            assert!(pending.iter().all(|(_, stage, _)| stage == "UNCERTAIN"));
            assert_eq!(j.outbox()?.len(), 4);
            assert!(!first.exists());
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_wave_publishes_in_order_and_replays_without_second_output() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.receive_workers = 2;
    let a = Assemblies::new();
    let mut records = Vec::from(multipart(&d, 2));
    records.extend([inline(&d, 3), inline(&d, 4)]);
    let results = receive_batch(&c, &j, &a, &records).await;
    assert_eq!(results.len(), 4);
    assert!(j.outbox()?.is_empty());
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
    for (i, result) in results.into_iter().enumerate() {
        match result? {
            Accepted::Partial => assert!(i < 2),
            Accepted::Staged(prepared) => {
                let name = format!("file-{i}.enc");
                assert_eq!(prepared.delivery.manifest.name, name);
                publish(&c, &j, *prepared, || Ok(()))?;
                assert_eq!(disk::read(c.exchange.join(&name))?, b"abc");
                disk::remove_file(c.exchange.join(name))?;
            }
            _ => panic!("unexpected acceptance"),
        }
    }
    assert_eq!(j.outbox()?.len(), 6);
    for (i, result) in receive_batch(&c, &j, &a, &records)
        .await
        .into_iter()
        .enumerate()
    {
        assert!(matches!(
            (i, result?),
            (0 | 1, Accepted::Partial) | (2 | 3, Accepted::Complete)
        ));
    }
    assert_eq!(j.outbox()?.len(), 6);
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wave_falls_back_on_collisions_partial_state_and_low_space() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.receive_workers = 2;
    let mut a = Assemblies::new();
    let mut pair = [inline(&d, 2), inline(&d, 3)];
    a.reserved.insert([8; 16], 1);
    assert!(receive_batch(&c, &j, &a, &pair).await.is_empty());
    a.reserved.clear();
    c.spool_quota = 20; // 3 existing bytes + 2 * 3 * 3 reserved require 21.
    assert!(receive_batch(&c, &j, &a, &pair).await.is_empty());
    c.spool_quota = 1024;
    pair[1].data.transfer_id = pair[0].data.transfer_id;
    assert!(receive_batch(&c, &j, &a, &pair).await.is_empty());
    pair[1] = inline(&d, 3);
    pair[1].data.publication_id = pair[0].data.publication_id;
    assert!(receive_batch(&c, &j, &a, &pair).await.is_empty());
    pair[1] = inline(&d, 3);
    if let Body::Inline { manifest, .. } = &mut pair[1].data.body {
        manifest.name = "FILE-2.ENC".into();
    }
    assert!(receive_batch(&c, &j, &a, &pair).await.is_empty());
    assert_eq!(disk::read_dir(c.state.join("inbox"))?.count(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_wave_cannot_authorize_later_output_on_restart() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.receive_workers = 2;
    let a = Assemblies::new();
    let mut pair = [inline(&d, 2), inline(&d, 3)];
    if let Body::Inline { data, .. } = &mut pair[0].data.body {
        data[0] ^= 1;
    }
    let results = receive_batch(&c, &j, &a, &pair).await;
    assert_eq!(results.len(), 1);
    assert!(results[0].is_err());
    drop(j);
    fs::clear_incomplete(&c.state.join("stage"))?;
    fs::clear_incomplete(&c.state.join("inbox"))?;
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    recover(&c, &j, || Ok(()))?;
    assert!(j.outbox()?.is_empty());
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
    pair[0] = inline(&d, 2);
    let results = receive_batch(&c, &j, &a, &pair).await;
    assert_eq!(results.len(), 2);
    for result in results {
        let Accepted::Staged(prepared) = result? else {
            panic!("expected output")
        };
        publish(&c, &j, *prepared, || Ok(()))?;
    }
    assert_eq!(disk::read_dir(&c.exchange)?.count(), 2);
    Ok(())
}

#[test]
fn fresh_handoff_survives_pickup_and_refuses_duplicate() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = staged(tmp.path())?;
    let path = c.exchange.join("sample.enc");
    deliver(&c, &j, d.clone(), true)?;
    assert_eq!(disk::read(&path)?, b"abc");
    disk::remove_file(&path)?;
    drop(j);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    recover(&c, &j, || Ok(()))?;
    assert!(deliver(&c, &j, d.clone(), true).is_err());
    assert!(!path.exists());
    assert_eq!(j.outbox()?.len(), 3);
    assert_eq!(j.known_delivery(d)?.as_deref(), Some("ARCHIVED"));
    Ok(())
}

#[test]
fn fresh_name_conflict_leaves_retryable_ready() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = staged(tmp.path())?;
    let path = c.exchange.join("sample.enc");
    disk::write(&path, b"prior")?;
    let failed = prepare(&c, d.clone());
    assert!(failed.temporary.is_err());
    assert!(publish(&c, &j, failed, || bail!("revoked")).is_err());
    assert!(j.outbox()?.is_empty());
    assert!(j.known_delivery(d.clone())?.is_none());
    assert!(deliver(&c, &j, d.clone(), true).is_err());
    assert_eq!(disk::read(&path)?, b"prior");
    assert_eq!(j.known_delivery(d.clone())?.as_deref(), Some("READY"));
    assert_eq!(j.outbox()?.len(), 1);
    disk::remove_file(&path)?;
    recover(&c, &j, || Ok(()))?;
    assert_eq!(disk::read(&path)?, b"abc");
    assert_eq!(j.known_delivery(d)?.as_deref(), Some("ARCHIVED"));
    Ok(())
}

#[test]
fn r3_09_same_name_waits_for_pickup_without_replacing() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, first) = fixture(tmp.path())?;
    let output = c.exchange.join(&first.manifest.name);
    let mut second = first.clone();
    second.transfer_id = [9; 16];
    second.publication_id = [10; 16];
    second.path = c
        .state
        .join("inbox")
        .join(format!("{}.bin", hex::encode(second.transfer_id)))
        .to_string_lossy()
        .into_owned();
    disk::write(&second.path, b"xyz")?;
    second.manifest.sha256 = sha256(&b"xyz"[..])?.0;
    j.mark_ready(second.clone(), now())?;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert_eq!(disk::read(&output)?, b"abc");
    assert_eq!(j.known_delivery(first)?.as_deref(), Some("ARCHIVED"));
    assert_eq!(j.known_delivery(second.clone())?.as_deref(), Some("READY"));
    disk::remove_file(&output)?;
    recover(&c, &j, || Ok(()))?;
    assert_eq!(disk::read(&output)?, b"xyz");
    assert_eq!(j.known_delivery(second)?.as_deref(), Some("ARCHIVED"));
    disk::remove_file(&output)?;
    recover(&c, &j, || Ok(()))?;
    assert!(!output.exists());
    Ok(())
}

#[test]
fn archive_before_move_requires_separate_absolute_root() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().to_string_lossy().replace('\\', "/");
    let base =
        include_str!("../../../../deploy/examples/franzfer.toml").replace("/srv/franzfer", &root);
    let receiver = format!("recipient='archive'\nmove_on_delivery=true\n{base}");
    let dir = format!("archive_dir='{root}/kept'\n");
    let c = Config::parse(&format!("{dir}{receiver}"))?;
    assert_ne!(c.digest()?, Config::parse(&receiver)?.digest()?);
    for invalid in [
        format!("{dir}{base}"),
        format!("{dir}archive_local=true\n{receiver}"),
        format!("archive_dir='relative'\n{receiver}"),
        format!("archive_dir='{root}/state/copies'\n{receiver}"),
        format!("archive_dir='{root}/exchange'\n{receiver}"),
        format!("archive_dir='{root}/a/../kept'\n{receiver}"),
    ] {
        assert!(Config::parse(&invalid).is_err());
    }
    Ok(())
}

fn archive_receiver(c: &mut Config, root: &Path) -> Result<PathBuf> {
    c.archive_local = false;
    c.move_on_delivery = true;
    let dir = root.join("kept");
    disk::create_dir(&dir)?;
    c.archive_dir = Some(dir.clone());
    Ok(dir)
}

#[test]
fn lost_assignment_during_recovery_leaves_ready_retryable() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = fixture(tmp.path())?;
    let checks = std::cell::Cell::new(0);
    let result = recover(&c, &j, || {
        checks.set(checks.get() + 1);
        ensure!(checks.get() == 1, "assignment lost after preparation");
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(checks.get(), 2);
    assert!(!c.exchange.join(&d.manifest.name).try_exists()?);
    assert_eq!(j.pending_deliveries()?[0].1, "READY");
    recover(&c, &j, || Ok(()))?;
    assert_eq!(disk::read(c.exchange.join(&d.manifest.name))?, b"abc");
    Ok(())
}

#[test]
fn recovery_uses_first_ready_day_for_archived_move() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    let dir = archive_receiver(&mut c, tmp.path())?;
    c.archive_layout = Some(crate::config::ArchiveLayout::UtcYmd);
    j.mark_ready(d.clone(), 1_709_164_800_000)?;
    drop(j);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    recover(&c, &j, || Ok(()))?;
    let archived = archive_path(&dir.join("2024/02/29"), &d);
    assert_eq!(disk::read(&archived)?, b"abc");
    let output = c.exchange.join(&d.manifest.name);
    assert_eq!(disk::read(&output)?, b"abc");
    disk::remove_file(&output)?;
    recover(&c, &j, || Ok(()))?;
    assert!(!output.try_exists()?);
    assert_eq!(disk::read(archived)?, b"abc");
    Ok(())
}

#[test]
fn conflict_or_low_space_before_move_leaves_retryable_ready() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    let dir = archive_receiver(&mut c, tmp.path())?;
    let _lock = fs::lock_archive(&c)?;
    assert!(fs::lock_archive(&c).is_err());
    let archived = archive_path(&dir, &d);
    let output = c.exchange.join(&d.manifest.name);
    disk::write(&archived, b"bad")?;
    assert!(deliver(&c, &j, d.clone(), true).is_err());
    assert_eq!(disk::read(&archived)?, b"bad");
    assert!(!output.exists());
    assert_eq!(j.known_delivery(d.clone())?.as_deref(), Some("READY"));
    disk::remove_file(&archived)?;
    c.reserve_free_bytes = u64::MAX;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert_eq!(disk::read(&d.path)?, b"abc");
    assert!(!archived.exists() && !output.exists());
    c.reserve_free_bytes = 0;
    disk::write(dir.join(".franzfer-copy.tmp"), b"incomplete")?;
    drop(j);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    recover(&c, &j, || Ok(()))?;
    assert!(!dir.join(".franzfer-copy.tmp").exists());
    assert!(!Path::new(&d.path).exists());
    assert_eq!(disk::read(&output)?, b"abc");
    disk::write(&output, b"changed")?;
    assert_eq!(disk::read(&archived)?, b"abc");
    assert_eq!(j.known_delivery(d)?.as_deref(), Some("ARCHIVED"));
    assert_eq!(j.outbox()?.len(), 3);
    Ok(())
}

#[test]
fn moved_and_picked_up_before_archive_receipt_only_retries_receipt() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = fixture(tmp.path())?;
    let dir = archive_receiver(&mut c, tmp.path())?;
    let _lock = fs::lock_archive(&c)?;
    let archived = archive_path(&dir, &d);
    let output = c.exchange.join(&d.manifest.name);
    disk::copy(&d.path, &archived)?;
    assert!(j.output_intent(d.clone(), output.to_string_lossy().into_owned())?);
    fs::install(Path::new(&d.path), &output)?;
    j.mark_moved_batch(vec![d.clone()], now())?;
    disk::remove_file(&output)?;
    drop(j);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    disk::write(&archived, b"bad")?;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert_eq!(j.outbox()?.len(), 2);
    disk::write(&archived, b"abc")?;
    recover(&c, &j, || Ok(()))?;
    recover(&c, &j, || Ok(()))?;
    assert_eq!(j.known_delivery(d)?.as_deref(), Some("ARCHIVED"));
    assert_eq!(j.outbox()?.len(), 3);
    assert!(!output.exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_move_wave_does_not_bypass_the_ordered_owner() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    let dir = archive_receiver(&mut c, tmp.path())?;
    let _lock = fs::lock_archive(&c)?;
    let pair = [inline(&d, 2), inline(&d, 3)];
    let mut results = receive_batch(&c, &j, &Assemblies::new(), &pair).await;
    assert_eq!(results.len(), 2);
    publish_wave(&c, &j, &mut results, || Ok(()))?;
    assert!(j.outbox()?.is_empty());
    let mut it = results.into_iter();
    let Accepted::Staged(first) = it.next().unwrap()? else {
        panic!("expected uncommitted output")
    };
    let archived = archive_path(&dir, &first.delivery);
    // Simulate recovery of a previously installed archive before READY.
    disk::write(&archived, b"abc")?;
    publish(&c, &j, *first, || Ok(()))?;
    assert_eq!(disk::read(c.exchange.join("file-2.enc"))?, b"abc");
    assert_eq!(disk::read(&archived)?, b"abc");
    assert!(!c.exchange.join("file-3.enc").exists());
    assert!(!dir.join(format!("{}.bin", hex::encode([3; 16]))).exists());
    assert_eq!(j.outbox()?.len(), 3);
    Ok(())
}

#[test]
fn r3_09_archive_after_delivery() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = fixture(tmp.path())?;
    let archive = c
        .state
        .join("archive")
        .join(format!("{}.bin", hex::encode(d.transfer_id)));
    c.spool_quota = 6;
    recover(&c, &j, || Ok(()))?;
    assert!(fs::reserve(&c, 1).is_err());
    assert_eq!(disk::read(c.exchange.join("sample.enc"))?, b"abc");
    disk::write(&d.path, b"xxx")?;
    assert_eq!(disk::read(archive)?, b"abc");
    assert!(j.pending_archives()?.is_empty());
    assert!(matches!(
        j.outbox()?.last().unwrap().body,
        Body::Receipt {
            stage: Stage::Archived,
            seq: 3,
            ..
        }
    ));
    Ok(())
}

#[test]
fn r3_09_archive_retry_without_redelivery() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = fixture(tmp.path())?;
    let archive = c
        .state
        .join("archive")
        .join(format!("{}.bin", hex::encode(d.transfer_id)));
    disk::write(&archive, b"xyz")?;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert_eq!(disk::read(&archive)?, b"xyz");
    assert_eq!(j.pending_archives()?, vec![d.clone()]);
    disk::remove_file(c.exchange.join("sample.enc"))?;
    disk::remove_file(&archive)?;
    c.spool_quota = 5;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert!(!archive.exists());
    c.spool_quota = 6;
    disk::write(&d.path, b"bad")?;
    assert!(recover(&c, &j, || Ok(())).is_err());
    assert!(!archive.exists());
    assert_eq!(j.outbox()?.len(), 2);
    disk::write(&d.path, b"abc")?;
    // Simulate exit after installation but before the journal transaction.
    disk::copy(&d.path, &archive)?;
    drop(j);
    let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    recover(&c, &j, || Ok(()))?;
    recover(&c, &j, || Ok(()))?;
    assert_eq!(j.known_delivery(d)?.as_deref(), Some("ARCHIVED"));
    assert_eq!(j.outbox()?.len(), 3);
    assert!(!c.exchange.join("sample.enc").exists());
    Ok(())
}

#[tokio::test]
async fn r4_03_full_producer_queue_and_delivery_timeout_keep_the_receipt() -> Result<()> {
    use rdkafka::{
        ClientConfig,
        error::{KafkaError, RDKafkaErrorCode},
        producer::FutureRecord,
    };
    let temp = tempfile::tempdir()?;
    let (c, j, mut delivery) = staged(temp.path())?;
    delivery.transfer_id = franzfer_core::new_id();
    j.mark_ready(delivery, now())?;
    let before = j.outbox()?;
    assert_eq!(before.len(), 1);
    // A private listener never replies. A one-record test queue makes saturation
    // deterministic without stopping the broker or lowering production limits.
    let sink = std::net::TcpListener::bind("127.0.0.1:0")?;
    let p: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", sink.local_addr()?.to_string())
        .set("message.timeout.ms", "500")
        .set("queue.buffering.max.messages", "1")
        .create()?;
    let dummy = || FutureRecord::to("test").key("key").payload("data");
    let first = p.send_result(dummy()).map_err(|(err, _)| err)?;
    assert!(matches!(
        p.send_result(dummy()),
        Err((
            KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull),
            _
        ))
    ));
    let revoked = receipts(&c, &j, Some(&p), || bail!("revoked"))
        .await
        .unwrap_err();
    assert_eq!(revoked.to_string(), "revoked");
    assert_eq!(j.outbox()?, before);
    let error = receipts(&c, &j, Some(&p), || Ok(())).await.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<KafkaError>(),
            Some(KafkaError::MessageProduction(
                RDKafkaErrorCode::MessageTimedOut
            ))
        ),
        "{error:?}"
    );
    assert!(first.await?.is_err());
    drop(j);
    let reopened = Journal::open(&temp.path().join("test.db"), "owner")?;
    assert_eq!(reopened.outbox()?, before);
    Ok(())
}

#[tokio::test]
async fn r4_04_partition_pause_is_only_allowed_before_storage_admission() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    c.spool_quota = 1;
    let r = inline(&d, 2);
    let mut assemblies = Assemblies::new();
    for partitions in [1, 2] {
        c.partitions = partitions;
        let error = receive(&c, &j, &mut assemblies, &r, &|| Ok(()))
            .await
            .err()
            .unwrap();
        assert_eq!(error.is::<AdmissionBlocked>(), partitions > 1);
        assert!(assemblies.reserved.is_empty() && assemblies.active.is_empty());
        assert!(j.pending_deliveries()?.is_empty());
        assert!(j.outbox()?.is_empty());
    }
    c.spool_quota = 1024 * 1024;
    assert!(matches!(
        receive(&c, &j, &mut assemblies, &r, &|| Ok(())).await?,
        Accepted::Staged(_)
    ));
    Ok(())
}
