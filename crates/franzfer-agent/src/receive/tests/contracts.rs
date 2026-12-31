use super::*;
use franzfer_state::{Partition, Transfer};

#[test]
fn r3_01_sender_requires_ack_for_the_saved_plan() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = tmp.path().join("sender.db");
    let j = Journal::create(&db, "sender")?;
    let t = Transfer {
        id: [1; 16],
        route: "packages".into(),
        revision: 1,
        sender: "gateway".into(),
        source: "input.enc".into(),
        spool: "snapshot.bin".into(),
    };
    let publication = [2; 16];
    j.claim(t.clone())?;
    assert!(j.published(t.id, publication).is_err());
    let plan = serde_json::to_vec(&crate::send::Plan {
        created: 123,
        partition: 0,
        object: false,
        chunk: 1024,
    })?;
    let (digest, size) = sha256(&b"abc"[..])?;
    j.captured_plan(t.id, digest, size, publication, plan.clone())?;
    // Nothing durable proves a broker result. Replay must keep both IDs.
    drop(j);
    let j = Journal::open(&db, "sender")?;
    assert_eq!(j.unfinished()?, std::slice::from_ref(&t));
    assert_eq!(j.plan_for(t.id)?, Some((publication, plan)));
    assert!(j.published(t.id, [3; 16]).is_err());
    assert_eq!(j.stage(t.id)?.as_deref(), Some("PLANNED"));
    assert!(j.published(t.id, publication)?);
    assert!(!j.published(t.id, publication)?);
    assert!(j.unfinished()?.is_empty());
    Ok(())
}

fn receiver(root: &Path) -> Result<(Config, Journal, Delivery)> {
    let (mut c, mut j, d) = staged(root)?;
    c.move_on_delivery = true;
    c.archive_local = false;
    c.receipts = false;
    j.disable_receipts()?;
    disk::remove_file(&d.path)?;
    Ok((c, j, d))
}

#[tokio::test]
async fn r3_01_pickup_and_conflicting_replay_never_republish() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = receiver(tmp.path())?;
    let mut r = inline(&d, 2);
    let Accepted::Staged(prepared) =
        receive(&c, &j, &mut Assemblies::new(), &r, &|| Ok(())).await?
    else {
        panic!("expected a private result")
    };
    let saved = prepared.delivery.clone();
    assert!(j.known_delivery(saved.clone())?.is_none());
    publish(&c, &j, *prepared, || Ok(()))?;
    let output = c.exchange.join(&saved.manifest.name);
    assert_eq!(disk::read(&output)?, b"abc");
    disk::remove_file(&output)?;
    drop(j);
    let mut j = Journal::open(&tmp.path().join("test.db"), "owner")?;
    j.disable_receipts()?;
    recover(&c, &j, || Ok(()))?;
    assert!(matches!(
        receive(&c, &j, &mut Assemblies::new(), &r, &|| Ok(())).await?,
        Accepted::Complete
    ));
    if let Body::Inline { manifest, .. } = &mut r.data.body {
        manifest.name = "renamed.enc".into();
    }
    let err = receive(&c, &j, &mut Assemblies::new(), &r, &|| Ok(()))
        .await
        .err()
        .context("conflict accepted")?;
    assert!(err.to_string().contains("conflicting delivery manifest"));
    assert_eq!(j.known_delivery(saved)?.as_deref(), Some("DELIVERED"));
    assert_eq!(disk::read_dir(c.exchange)?.count(), 0);
    assert!(j.outbox()?.is_empty());
    Ok(())
}

fn fence(c: &Config, j: &Journal, r: &kafka::Record) -> Result<Partition> {
    let p = Partition {
        cluster: c.cluster.clone(),
        group: "receiver".into(),
        topic: r.key.0.clone(),
        partition: r.key.1,
    };
    j.fence(p.clone(), 1, r.offset)?;
    Ok(p)
}

#[tokio::test]
async fn r4_08_uncertain_handoff_blocks_broadcast_and_targeted_retry() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    let mut r = inline(&d, 1);
    r.data.publication_id = d.publication_id;
    r.data.body = Body::Inline {
        manifest: d.manifest.clone(),
        data: b"abc".to_vec(),
    };
    let p = fence(&c, &j, &r)?;
    let output = c.exchange.join(&d.manifest.name);
    j.ready_with_intent(d.clone(), output.to_string_lossy().into_owned(), now())?;
    disk::remove_file(&d.path)?;
    drop(j);
    for unresolved in ["OUTPUT_INTENT", "UNCERTAIN"] {
        let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
        if unresolved == "UNCERTAIN" {
            assert!(recover(&c, &j, || panic!("handoff attempted")).is_err());
        }
        assert_eq!(j.known_delivery(d.clone())?.as_deref(), Some(unresolved));
        let before = j.outbox()?;
        assert_eq!(before.len(), if unresolved == "UNCERTAIN" { 2 } else { 1 });
        assert!(matches!(
            before[0].body,
            Body::Receipt {
                stage: Stage::Ready,
                ..
            }
        ));
        if unresolved == "UNCERTAIN" {
            assert!(matches!(
                before[1].body,
                Body::Receipt {
                    stage: Stage::Uncertain,
                    reason: Reason::PublishUnknown,
                    seq: 2,
                    ..
                }
            ));
        }
        for target in [None, Some(d.recipient.clone())] {
            r.data.publication_id = if target.is_some() {
                [5; 16]
            } else {
                d.publication_id
            };
            r.data.target = target;
            let err = receive(&c, &j, &mut Assemblies::new(), &r, &|| Ok(()))
                .await
                .err()
                .context("unresolved handoff was accepted")?;
            assert!(err.to_string().contains("reconciliation"));
            assert_eq!(j.position(p.clone())?, Some((1, r.offset, r.offset)));
            assert_eq!(j.outbox()?, before);
            assert!(!output.try_exists()?);
        }
    }
    Ok(())
}

#[tokio::test]
async fn r4_08_unknown_delivery_receipt_cannot_confirm_or_advance() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    let mut r = inline(&d, 1);
    r.data.target = c.recipient.take();
    r.data.body = Body::Receipt {
        event_id: [3; 16],
        seq: 2,
        stage: Stage::Delivered,
        reason: Reason::None,
        sha256: d.manifest.sha256,
        observed_ms: 123,
    };
    r.key.0 = r.data.topic();
    let p = fence(&c, &j, &r)?;
    let result = receive(&c, &j, &mut Assemblies::new(), &r, &|| Ok(())).await;
    assert!(matches!(
        result
            .err()
            .as_ref()
            .and_then(|e| e.downcast_ref::<franzfer_state::Error>()),
        Some(franzfer_state::Error::Conflict(
            "unknown publication or recipient"
        ))
    ));
    assert!(j.receipts()?.is_empty());
    assert_eq!(j.position(p)?, Some((1, r.offset, r.offset)));
    Ok(())
}

#[tokio::test]
async fn r3_08_last_chunk_and_bad_digest_cannot_authorize_ready() -> Result<()> {
    for missing in [true, false] {
        let tmp = tempfile::tempdir()?;
        let (c, j, d) = receiver(tmp.path())?;
        let mut r = inline(&d, 2);
        let p = fence(&c, &j, &r)?;
        let start = r.offset;
        let mut a = Assemblies::new();
        let digest = d.manifest.sha256;
        r.data.body = Body::Begin {
            manifest: d.manifest,
            chunk_bytes: 2,
            part_count: 2,
        };
        assert!(matches!(
            receive(&c, &j, &mut a, &r, &|| Ok(())).await?,
            Accepted::Partial
        ));
        if !missing {
            r.offset += 1;
            r.data.body = Body::Chunk {
                index: 0,
                data: b"ax".to_vec(),
            };
            assert!(matches!(
                receive(&c, &j, &mut a, &r, &|| Ok(())).await?,
                Accepted::Partial
            ));
        }
        r.offset += 1;
        r.data.body = Body::Chunk {
            index: 1,
            data: b"c".to_vec(),
        };
        assert!(matches!(
            receive(&c, &j, &mut a, &r, &|| Ok(())).await?,
            Accepted::Partial
        ));
        r.offset += 1;
        r.data.body = Body::End {
            part_count: 2,
            sha256: digest,
        };
        let err = receive(&c, &j, &mut a, &r, &|| Ok(()))
            .await
            .err()
            .context("invalid assembly accepted")?;
        assert_eq!(
            err.to_string(),
            if missing {
                "incomplete transfer"
            } else {
                "file integrity mismatch"
            }
        );
        assert_eq!(j.position(p)?, Some((1, start, start)));
        assert!(j.pending_deliveries()?.is_empty());
        assert!(j.outbox()?.is_empty());
        assert_eq!(disk::read_dir(c.state.join("inbox"))?.count(), 0);
        assert_eq!(disk::read_dir(c.exchange)?.count(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn r3_08_rollback_and_stale_owner_cannot_publish_staged_file() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = receiver(tmp.path())?;
    let r = inline(&d, 2);
    let p = fence(&c, &j, &r)?;
    let Accepted::Staged(prepared) =
        receive(&c, &j, &mut Assemblies::new(), &r, &|| Ok(())).await?
    else {
        panic!("expected a private result")
    };
    let entry = (
        prepared.delivery.clone(),
        c.exchange
            .join(&prepared.delivery.manifest.name)
            .to_string_lossy()
            .into_owned(),
    );
    // Reject the second row in the same transaction after inserting the first.
    assert!(
        j.ready_with_intent_batch(vec![entry.clone(), entry], 123)
            .is_err()
    );
    assert_eq!(j.position(p.clone())?, Some((1, r.offset, r.offset)));
    assert!(j.pending_deliveries()?.is_empty());
    j.fence(p.clone(), 2, r.offset)?;
    let error = publish(&c, &j, *prepared, || {
        ensure!(
            j.position(p.clone())? == Some((1, r.offset, r.offset)),
            "revoked"
        );
        Ok(())
    })
    .unwrap_err();
    assert_eq!(error.to_string(), "revoked");
    assert_eq!(j.position(p)?, Some((2, r.offset, r.offset)));
    assert!(j.pending_deliveries()?.is_empty());
    assert!(j.outbox()?.is_empty());
    assert_eq!(disk::read_dir(c.exchange)?.count(), 0);
    Ok(())
}
