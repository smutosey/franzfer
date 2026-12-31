use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_first_binds_only_the_verified_original_across_restart() -> Result<()> {
    for parallel in [false, true] {
        let tmp = tempfile::tempdir()?;
        let (mut c, j, d) = staged(tmp.path())?;
        c.archive_local = false;
        c.move_on_delivery = true;
        let mut a = Assemblies::new();
        let mut replay = inline(&d, 2);
        replay.key.0 = "replay".into();
        replay.data.target = c.recipient.clone();
        replay.data.publication_id = [77; 16];
        let Accepted::Staged(prepared) = receive(&c, &j, &mut a, &replay, &|| Ok(())).await? else {
            panic!("first delivery was not staged");
        };
        publish(&c, &j, *prepared, || Ok(()))?;
        let delivered = c.exchange.join("file-2.enc");
        disk::remove_file(&delivered)?;
        let original = multipart(&d, 2);
        let mut expected = d.clone();
        expected.transfer_id = original[0].data.transfer_id;
        expected.publication_id = original[0].data.publication_id;
        expected.manifest.name = "file-2.enc".into();
        if parallel {
            let mut records = Vec::from(multipart(&d, 2));
            records.push(inline(&d, 4));
            let results = receive_batch(&c, &j, &a, &records).await;
            let Ok(Accepted::VerifiedOriginal(verified)) = &results[2] else {
                panic!("worker did not defer the binding");
            };
            assert!(j.known_original(expected.clone()).is_err());
            j.bind_verified_original(*verified.clone())?;
        } else {
            for record in &original[..2] {
                receive(&c, &j, &mut a, record, &|| Ok(())).await?;
            }
            assert!(j.known_original(expected.clone()).is_err());
            assert!(matches!(
                receive(&c, &j, &mut a, &original[2], &|| Ok(())).await?,
                Accepted::Complete
            ));
        }
        drop(j);
        let j = Journal::open(&tmp.path().join("test.db"), "owner")?;
        assert!(j.known_original(expected.clone())?.is_some());
        expected.publication_id = replay.data.publication_id;
        assert!(j.known_original(expected.clone())?.is_some());
        assert_eq!(
            j.delivery_identity(expected)?.unwrap().0,
            replay.data.publication_id
        );
        let [begin, chunk, end] = multipart(&d, 3);
        for record in [&begin, &chunk] {
            receive(&c, &j, &mut a, record, &|| Ok(())).await?;
        }
        let [mut other, ..] = multipart(&d, 2);
        other.data.publication_id = [88; 16];
        assert!(receive(&c, &j, &mut a, &other, &|| Ok(())).await.is_err());
        for record in &original {
            receive(&c, &j, &mut a, record, &|| Ok(())).await?;
        }
        let Accepted::Staged(prepared) = receive(&c, &j, &mut a, &end, &|| Ok(())).await? else {
            panic!("interrupted publication did not resume");
        };
        publish(&c, &j, *prepared, || Ok(()))?;
        assert_eq!(disk::read(c.exchange.join("file-3.enc"))?, b"abc");
        assert!(!delivered.exists());
        assert_eq!(j.outbox()?.len(), 4);
    }
    Ok(())
}

#[tokio::test]
async fn inline_replay_over_an_open_file_requires_resolved_pickup() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    let output = c.exchange.join(&d.manifest.name);
    j.ready_with_intent(d.clone(), output.to_string_lossy().into_owned(), now())?;
    disk::remove_file(&d.path)?;
    let mut a = Assemblies::new();
    let [begin, ..] = multipart(&d, 3);
    receive(&c, &j, &mut a, &begin, &|| Ok(())).await?;
    let mut duplicate = inline(&d, 1);
    duplicate.data.publication_id = d.publication_id;
    duplicate.data.body = Body::Inline {
        manifest: d.manifest.clone(),
        data: b"abc".to_vec(),
    };
    assert!(
        receive(&c, &j, &mut a, &duplicate, &|| Ok(()))
            .await
            .is_err()
    );
    j.mark_uncertain(d.clone(), now())?;
    assert!(
        receive(&c, &j, &mut a, &duplicate, &|| Ok(()))
            .await
            .is_err()
    );
    j.confirm_pickup(d, 2, [7; 32], "case1".into(), "operator".into(), now())?;
    assert!(matches!(
        receive(&c, &j, &mut a, &duplicate, &|| Ok(())).await?,
        Accepted::Complete
    ));
    assert!(!output.exists());
    assert_eq!(a.reserved.len(), 1);
    assert!(a.duplicates.is_empty());
    assert_eq!(j.outbox()?.len(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_batch_replays_previous_original_without_reissuing_it() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    c.receive_workers = 4;
    let mut a = Assemblies::new();
    // One poll includes a complete independent prefix, an interrupted B,
    // and the sender's restart from the previous publication A.
    let mut records = vec![inline(&d, 4)];
    records.extend(multipart(&d, 2));
    let [begin, chunk, _] = multipart(&d, 3);
    records.extend([begin, chunk]);
    records.extend(multipart(&d, 2));
    records.extend(multipart(&d, 3));
    let mut prepared = receive_batch(&c, &j, &a, &records).await;
    assert_eq!(prepared.len(), 4);
    publish_wave(&c, &j, &mut prepared, || Ok(()))?;
    for result in prepared {
        result?;
    }
    let first = c.exchange.join("file-2.enc");
    assert_eq!(disk::read(&first)?, b"abc");
    disk::remove_file(&first)?;
    for record in &records[4..] {
        match receive(&c, &j, &mut a, record, &|| Ok(())).await? {
            Accepted::Partial => {}
            Accepted::Complete => {
                assert_eq!(record.data.transfer_id, [2; 16]);
                assert_eq!(a.reserved.len(), 1);
                assert_eq!(disk::read_dir(c.state.join("stage"))?.count(), 1);
            }
            Accepted::Staged(prepared) => publish(&c, &j, *prepared, || Ok(()))?,
            Accepted::Ready | Accepted::VerifiedOriginal(_) => panic!("unexpected acceptance"),
        }
    }
    assert!(!first.exists());
    assert_eq!(disk::read(c.exchange.join("file-3.enc"))?, b"abc");
    assert!(a.reserved.is_empty() && a.duplicates.is_empty());
    assert_eq!(j.outbox()?.len(), 6);
    Ok(())
}

#[tokio::test]
async fn interleaving_requires_history_capacity_and_a_complete_duplicate() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    let mut a = Assemblies::new();
    let [duplicate, part, last] = multipart(&d, 2);
    for r in [&duplicate, &part] {
        receive(&c, &j, &mut a, r, &|| Ok(())).await?;
    }
    let Accepted::Staged(prepared) = receive(&c, &j, &mut a, &last, &|| Ok(())).await? else {
        panic!("missing original");
    };
    publish(&c, &j, *prepared, || Ok(()))?;
    let [begin, chunk, end] = multipart(&d, 3);
    for record in [&begin, &chunk] {
        receive(&c, &j, &mut a, record, &|| Ok(())).await?;
    }
    let unknown = multipart(&d, 4);
    assert!(
        receive(&c, &j, &mut a, &unknown[0], &|| Ok(()))
            .await
            .is_err()
    );
    let [mut mismatched, ..] = multipart(&d, 2);
    mismatched.data.publication_id = [77; 16];
    assert!(
        receive(&c, &j, &mut a, &mismatched, &|| Ok(()))
            .await
            .is_err()
    );
    let [mut conflict, ..] = multipart(&d, 2);
    if let Body::Begin { manifest, .. } = &mut conflict.data.body {
        manifest.sha256 = [0; 32];
    }
    assert!(
        receive(&c, &j, &mut a, &conflict, &|| Ok(()))
            .await
            .is_err()
    );
    // The fixture owns three bytes in inbox. Both files need three more each.
    c.spool_quota = 8;
    let err = receive(&c, &j, &mut a, &duplicate, &|| Ok(()))
        .await
        .err()
        .context("missing quota failure")?;
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::StorageFull
    );
    assert!(a.duplicates.is_empty());
    assert_eq!(a.reserved.len(), 1);
    c.spool_quota = 9;
    receive(&c, &j, &mut a, &duplicate, &|| Ok(())).await?;
    assert_eq!(a.reserved.len(), 2);
    assert!(receive(&c, &j, &mut a, &end, &|| Ok(())).await.is_err());
    assert!(!c.exchange.join("file-3.enc").exists());
    assert_eq!(j.outbox()?.len(), 2);
    Ok(())
}
