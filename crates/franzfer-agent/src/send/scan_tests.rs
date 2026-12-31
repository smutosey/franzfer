use super::*;
use std::fs::{create_dir_all, write};

pub(super) fn setup(root: &Path) -> Result<Config> {
    let raw = include_str!("../../../../deploy/examples/franzfer.toml")
        .replace("/srv/franzfer", &root.to_string_lossy().replace('\\', "/"));
    let c = Config::parse(&format!(
        "scan_recursive=true\ninclude_suffixes=['.enc']\ninclude_regex='(?i)doc[0-9]+[.](enc|zip)'\n{raw}"
    ))?;
    create_dir_all(c.exchange.join("site/day"))?;
    for dir in fs::storage_dirs(&c) {
        create_dir_all(c.state.join(dir))?;
    }
    Ok(c)
}

#[test]
fn empty_file_admission_does_not_claim_delete_or_block_peers() -> Result<()> {
    for recursive in [false, true] {
        let root = tempfile::tempdir()?;
        let mut c = setup(root.path())?;
        c.scan_recursive = recursive;
        let dir = if recursive {
            c.exchange.join("site/day")
        } else {
            c.exchange.clone()
        };
        let empty = dir.join("doc1.enc");
        write(&empty, [])?;
        assert_eq!(Inputs::default().next_batch(&c)?.len(), 1);
        let original = c.digest()?;
        c.skip_empty_files = true;
        assert_eq!(original, c.digest()?);
        assert!(Inputs::default().next_batch(&c)?.is_empty());
        write(dir.join("doc2.enc"), b"ready")?;
        let selected = Inputs::default().next_batch(&c)?;
        assert_eq!(selected.len(), 1);
        assert_eq!(Path::new(&selected[0].source), dir.join("doc2.enc"));
        assert_eq!(empty.metadata()?.len(), 0);
        write(&empty, b"ready")?;
        assert_eq!(Inputs::default().next_batch(&c)?.len(), 2);
    }
    Ok(())
}

fn archive_setup(root: &Path) -> Result<(Config, PathBuf, fs::DirectoryLock)> {
    let mut c = setup(root)?;
    let dir = root.join("archive");
    create_dir_all(&dir)?;
    c.sender_archive_dir = Some(dir.clone());
    let lock = fs::lock_archive(&c)?.context("missing sender archive lock")?;
    Ok((c, dir, lock))
}

#[tokio::test]
async fn closed_window_leaves_files_untouched_and_allows_claim_recovery() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    c.capture_window_utc = Some("00:01-00:02".to_owned().try_into().unwrap());
    let j = Journal::create(&root.path().join("journal"), "sender")?;
    let source = c.exchange.join("doc1.enc");
    write(&source, b"abc")?;
    let mut inputs = Inputs::default();
    assert!(inputs.scheduled_batch(&c, || 0)?.is_empty());
    assert!(inputs.entries.is_none());
    let mut times = [119_999, 120_000].into_iter();
    assert!(
        inputs
            .scheduled_batch(&c, || times.next().unwrap())?
            .is_empty()
    );
    assert!(j.unfinished()?.is_empty());
    assert_eq!(std::fs::read(&source)?, b"abc");
    let job = Inputs::default().scheduled_batch(&c, || 60_000)?.remove(0);
    j.claim(job.clone())?;
    let mut resumed = Scan::start(&j, true)?;
    let pending = resumed.pending.next().unwrap();
    let prepared = prepare_pending(&c, &j, pending, None).await?;
    assert_eq!(prepared.transfer.id, job.id);
    assert_eq!(std::fs::read(&job.spool)?, b"abc");
    assert!(!source.exists());
    Ok(())
}

#[tokio::test]
async fn replay_cannot_capture_an_input_or_replace_a_missing_original() -> Result<()> {
    let root = tempfile::tempdir()?;
    let c = setup(root.path())?;
    let j = Journal::create(&root.path().join("journal"), "sender")?;
    let src = c.exchange.join("doc1.enc");
    write(&src, b"original")?;
    let t = Inputs::default().next_batch(&c)?.remove(0);
    j.claim(t.clone())?;
    let recipient = c.recipients[0].id.as_str();
    for (target, reason) in [
        ("other", "unknown recipient"),
        (recipient, "replay before original publication"),
    ] {
        let err = prepare_pending(&c, &j, t.clone(), Some(target))
            .await
            .map(drop)
            .unwrap_err();
        assert_eq!(err.to_string(), reason);
        assert_eq!(j.stage(t.id)?.as_deref(), Some("CLAIM_INTENT"));
        assert!(j.plan_for(t.id)?.is_none());
        assert_eq!(std::fs::read(&src)?, b"original");
        assert!(!Path::new(&t.spool).exists());
    }
    let job = prepare_pending(&c, &j, t.clone(), None).await?;
    j.published(t.id, job.publication)?;
    let plan = j.plan_for(t.id)?;
    std::fs::remove_file(&t.spool)?;
    write(&src, b"later input")?;
    assert!(
        prepare_pending(&c, &j, t.clone(), Some(recipient))
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&src)?, b"later input");
    write(&t.spool, b"modified")?;
    assert!(
        prepare_pending(&c, &j, t.clone(), Some(recipient))
            .await
            .is_err()
    );
    assert_eq!(j.plan_for(t.id)?, plan);
    assert_eq!(j.stage(t.id)?.as_deref(), Some("PUBLISHED"));
    Ok(())
}

#[test]
fn single_file_capture_limits_recovery_to_one_unfinished_plan() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    c.capture_batch_files = 1;
    let db = root.path().join("journal");
    let j = Journal::create(&db, "sender")?;
    for n in 1..=2 {
        write(
            c.exchange.join(format!("doc{n}.enc")),
            vec![1; c.max_record_bytes],
        )?;
    }
    let mut inputs = Inputs::default();
    let mut scan = Scan::start(&j, false)?;
    let first = Scan::prepare_batch(&c, &j, inputs.next_batch(&c)?)?;
    assert_eq!(first.len(), 1);
    scan.acknowledged.push(Acknowledged::from(&first[0]));
    scan.flush(&j)?;
    let next = Scan::prepare_batch(&c, &j, inputs.next_batch(&c)?)?;
    assert_eq!(next.len(), 1);
    drop(scan);
    drop(j);
    let reopened = Journal::open(&db, "sender")?;
    assert_eq!(
        reopened.unfinished()?.as_slice(),
        std::slice::from_ref(&next[0].transfer)
    );
    Ok(())
}

#[tokio::test]
async fn sender_archive_conflict_stops_batch_and_preserves_plans() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (mut c, dir, _lock) = archive_setup(root.path())?;
    let db = root.path().join("journal");
    let j = Journal::create(&db, "sender")?;
    for n in 1..=3 {
        write(c.exchange.join(format!("doc{n}.enc")), b"abc")?;
    }
    let batch = Inputs::default().next_batch(&c)?;
    assert_eq!(batch.len(), 3);
    let paths: Vec<_> = batch
        .iter()
        .map(|t| dir.join(format!("{}.bin", hex::encode(t.id))))
        .collect();
    write(&paths[1], b"bad")?;
    assert!(Scan::prepare_batch(&c, &j, batch.clone()).is_err());
    assert_eq!(std::fs::read(&paths[0])?, b"abc");
    assert_eq!(std::fs::read(&paths[1])?, b"bad");
    assert!(!paths[2].exists());
    assert_eq!(j.unfinished()?, batch);
    for t in &batch {
        assert_eq!(j.stage(t.id)?.as_deref(), Some("PLANNED"));
        assert_eq!(std::fs::read(&t.spool)?, b"abc");
    }
    let t = &batch[1];
    let (publication, _) = j.plan_for(t.id)?.unwrap();
    drop(j);
    let j = Journal::open(&db, "sender")?;
    assert!(prepare_pending(&c, &j, t.clone(), None).await.is_err());
    assert_eq!(std::fs::read(&paths[1])?, b"bad");
    std::fs::remove_file(&paths[1])?;
    c.reserve_free_bytes = u64::MAX;
    assert!(prepare_pending(&c, &j, t.clone(), None).await.is_err());
    assert!(!paths[1].exists());
    c.reserve_free_bytes = 0;
    write(&t.source, b"new input")?;
    write(dir.join(".franzfer-copy.tmp"), b"incomplete")?;
    for _ in 0..2 {
        let job = prepare_pending(&c, &j, t.clone(), None).await?;
        assert_eq!(job.publication, publication);
        assert_eq!(std::fs::read(&paths[1])?, b"abc");
    }
    assert!(!dir.join(".franzfer-copy.tmp").exists());
    assert_eq!(std::fs::read(&t.source)?, b"new input");
    Ok(())
}

#[tokio::test]
async fn sender_archives_resumed_claim_but_does_not_repeat_export_on_replay() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (c, dir, _lock) = archive_setup(root.path())?;
    let j = Journal::create(&root.path().join("journal"), "sender")?;
    write(c.exchange.join("doc1.enc"), b"original")?;
    let t = Inputs::default().next_batch(&c)?.remove(0);
    j.claim(t.clone())?;
    let job = prepare_pending(&c, &j, t.clone(), None).await?;
    let path = dir.join(format!("{}.bin", hex::encode(t.id)));
    assert_eq!(std::fs::read(&path)?, b"original");
    j.published(t.id, job.publication)?;
    write(&path, b"changed")?;
    assert_eq!(std::fs::read(&t.spool)?, b"original");
    let replay = prepare_pending(&c, &j, t, Some(&c.recipients[0].id)).await?;
    assert_ne!(replay.publication, job.publication);
    assert_eq!(std::fs::read(path)?, b"changed");
    Ok(())
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn sender_archive_precedes_s3_upload_on_recovery() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (c, dir, _lock) = archive_setup(root.path())?;
    let j = Journal::create(&root.path().join("journal"), "sender")?;
    write(c.exchange.join("doc1.enc"), b"abc")?;
    let t = Inputs::default().next_batch(&c)?.remove(0);
    j.claim(t.clone())?;
    resume_claim(&c, &t)?;
    let m = snapshot(&t, &c)?;
    // A persisted S3 plan with no client configured fails before network I/O.
    let mut c = c;
    // Match the persisted transport so the fixture reaches the archive check.
    c.mode = crate::config::Mode::S3Only;
    let mut plan = Plan::new(&t, &c, m.size)?;
    plan.object = true;
    j.captured_plan(t.id, m.sha256, m.size, new_id(), serde_json::to_vec(&plan)?)?;
    let path = dir.join(format!("{}.bin", hex::encode(t.id)));
    write(&path, b"bad")?;
    let conflict = prepare_pending(&c, &j, t.clone(), None)
        .await
        .map(drop)
        .unwrap_err();
    assert_eq!(conflict.to_string(), "archive conflict");
    std::fs::remove_file(&path)?;
    let upload = prepare_pending(&c, &j, t, None)
        .await
        .map(drop)
        .unwrap_err();
    assert_eq!(upload.to_string(), "missing S3 configuration");
    assert_eq!(std::fs::read(path)?, b"abc");
    Ok(())
}

#[test]
fn oversized_inline_fallback_is_checked_before_claim() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    c.max_parts = 1;
    c.max_file_bytes = c.max_record_bytes as u64;
    let input = c.exchange.join("doc1.enc");
    write(&input, vec![0; c.max_record_bytes])?;
    assert!(Inputs::default().next_batch(&c).is_err());
    assert_eq!(input.metadata()?.len(), c.max_file_bytes);
    assert_eq!(c.state.join("spool").read_dir()?.count(), 0);
    write(&input, vec![0; c.chunk_bytes as usize + 1])?;
    assert_eq!(Inputs::default().next_batch(&c)?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn r3_07_quota_release_and_restart_preserve_pending_plan() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    c.partitions = 7;
    c.spool_quota = 3;
    let db = root.path().join("journal");
    let j = Journal::create(&db, "sender")?;
    let src = c.exchange.join("doc1.enc");
    let used = c.state.join("quarantine").join("occupied");
    write(&src, b"abc")?;
    write(&used, b"x")?;
    assert!(Inputs::default().next_batch(&c).is_err());
    assert_eq!(std::fs::read(&src)?, b"abc");
    assert!(j.unfinished()?.is_empty());
    std::fs::remove_file(used)?;
    let batch = Inputs::default().next_batch(&c)?;
    let job = Scan::prepare_batch(&c, &j, batch)?.remove(0);
    let transfer = job.transfer;
    let plan = serde_json::to_vec(&job.plan)?;
    assert_eq!(j.stage(transfer.id)?.as_deref(), Some("PLANNED"));
    drop(j);
    for _ in 0..2 {
        let j = Journal::open(&db, "sender")?;
        let mut scan = Scan::start(&j, true)?;
        let pending = scan.pending.next().unwrap();
        assert!(scan.pending.next().is_none());
        assert_eq!(pending, transfer);
        let retry = prepare_pending(&c, &j, pending, None).await?;
        assert_eq!(retry.publication, job.publication);
        assert_eq!(serde_json::to_vec(&retry.plan)?, plan);
        assert_eq!(
            retry.plan.partition as u32,
            partition(&transfer.id, 7).unwrap()
        );
        assert_eq!(retry.manifest.sha256, sha256(&b"abc"[..])?.0);
    }
    Ok(())
}

#[tokio::test]
async fn r4_02_recovery_refuses_conflicting_plan_before_archive() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (c, archive, _lock) = archive_setup(root.path())?;
    let j = Journal::create(&root.path().join("journal"), "sender")?;
    for n in 1..=3 {
        write(c.exchange.join(format!("doc{n}.enc")), b"abc")?;
        let t = Inputs::default().next_batch(&c)?.remove(0);
        j.claim(t.clone())?;
        resume_claim(&c, &t)?;
        let mut plan = Plan::new(&t, &c, 3)?;
        match n {
            1 => plan.partition = -1,
            2 => plan.chunk = 0,
            _ => plan.object = true,
        }
        let original = (new_id(), serde_json::to_vec(&plan)?);
        j.captured_plan(
            t.id,
            sha256(&b"abc"[..])?.0,
            3,
            original.0,
            original.1.clone(),
        )?;
        let error = prepare_pending(&c, &j, t.clone(), None)
            .await
            .map(drop)
            .unwrap_err();
        assert_eq!(error.to_string(), "stored Kafka plan conflicts with route");
        assert_eq!(j.plan_for(t.id)?, Some(original));
        assert_eq!(j.stage(t.id)?.as_deref(), Some("PLANNED"));
        assert_eq!(std::fs::read(&t.spool)?, b"abc");
        assert!(!archive.join(format!("{}.bin", hex::encode(t.id))).exists());
    }
    Ok(())
}

#[tokio::test]
async fn r4_02_exact_inline_boundary_and_targeted_replay_budget() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    c.chunk_bytes = 128;
    c.max_parts = 1;
    let data = vec![1; 1024];
    write(c.exchange.join("doc1.enc"), &data)?;
    let t = Inputs::default().next_batch(&c)?.remove(0);
    let j = Journal::create(&root.path().join("journal"), "sender")?;
    j.claim(t.clone())?;
    let job = prepare_pending(&c, &j, t.clone(), None).await?;
    let e = Envelope {
        minor: 0,
        route: t.route.clone(),
        revision: t.revision,
        sender: t.sender.clone(),
        transfer_id: t.id,
        publication_id: job.publication,
        created_ms: job.plan.created,
        target: None,
        body: Body::Inline {
            manifest: job.manifest,
            data,
        },
    };
    let exact = franzfer_wire::encode(&e, &c.limits())?.len();
    for budget in [exact - 1, exact, exact + 1] {
        c.max_record_bytes = budget;
        assert_eq!(check_budget(&c, &t, 1024, None).is_ok(), budget >= exact);
        assert_eq!(
            franzfer_wire::encode(&e, &c.limits()).is_ok(),
            budget >= exact
        );
    }
    j.published(t.id, job.publication)?;
    let original = j.plan_for(t.id)?;
    let target = c.recipients[0].id.as_str();
    let error = prepare_pending(&c, &j, t.clone(), Some(target))
        .await
        .map(drop)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "file exceeds both inline and part limits"
    );
    assert_eq!(j.plan_for(t.id)?, original);
    // The target exceeds the original Inline budget but eight chunks fit.
    c.max_parts = 8;
    let replay = prepare_pending(&c, &j, t.clone(), Some(target)).await?;
    assert_ne!(replay.publication, job.publication);
    assert_eq!(j.plan_for(t.id)?, original);
    Ok(())
}

#[test]
fn recursive_filters_split_batches_and_recover_with_new_policy() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    create_dir_all(c.exchange.join(".hidden"))?;
    for path in [
        "doc1.enc",
        "site/day/doc2.enc",
        "site/day/other.enc",
        "site/doc3.zip",
        ".hidden/doc4.enc",
        "doc5.enc.tmp",
    ] {
        write(c.exchange.join(path), b"payload")?;
    }
    let mut scan = Inputs::default();
    let first = scan.next_batch(&c)?;
    assert_eq!(first.len(), 1);
    assert_eq!(source_name(&first[0])?, "doc1.enc");
    let second = scan.next_batch(&c)?;
    assert_eq!(second.len(), 1);
    let t = &second[0];
    assert_eq!(source_name(t)?, "doc2.enc");
    assert!(Path::new(&t.source).ends_with("site/day/doc2.enc"));
    assert!(scan.next_batch(&c)?.is_empty());
    let digest = c.digest()?;
    c.scan_recursive = false;
    c.include_regex = None;
    c.include_suffixes = vec![".other".into()];
    assert_eq!(digest, c.digest()?);
    resume_claim(&c, t)?;
    resume_claim(&c, t)?;
    assert_eq!(std::fs::read(&t.spool)?, b"payload");
    write(&t.source, b"new")?;
    assert!(resume_claim(&c, t).is_err());
    assert_eq!(std::fs::read(&t.source)?, b"new");
    assert_eq!(std::fs::read(&t.spool)?, b"payload");
    Ok(())
}

#[test]
fn collisions_fail_before_claim_and_flat_scans_ignore_children() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    write(c.exchange.join("doc1.enc"), b"a")?;
    write(c.exchange.join("site/day/DOC1.enc"), b"b")?;
    assert!(Inputs::default().next_batch(&c).is_err());
    c.scan_recursive = false;
    c.include_regex = None;
    c.include_suffixes.clear();
    let batch = Inputs::default().next_batch(&c)?;
    assert_eq!(batch.len(), 1);
    assert_eq!(source_name(&batch[0])?, "doc1.enc");
    Ok(())
}

#[test]
fn reject_hard_links_and_deep_trees() -> Result<()> {
    let root = tempfile::tempdir()?;
    let c = setup(root.path())?;
    write(root.path().join("outside"), b"original")?;
    std::fs::hard_link(root.path().join("outside"), c.exchange.join("doc1.enc"))?;
    assert!(Inputs::default().next_batch(&c).is_err());
    create_dir_all(c.exchange.join("x/".repeat(33)))?;
    assert!(Entries::start(&c).is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn replaced_parent_cannot_redirect_claim() -> Result<()> {
    let root = tempfile::tempdir()?;
    let c = setup(root.path())?;
    write(c.exchange.join("site/day/doc1.enc"), b"input")?;
    let t = Inputs::default().next_batch(&c)?.remove(0);
    let other = root.path().join("outside");
    std::fs::rename(c.exchange.join("site"), &other)?;
    std::os::unix::fs::symlink(&other, c.exchange.join("site"))?;
    assert!(Entries::start(&c).is_err());
    assert!(resume_claim(&c, &t).is_err());
    assert!(other.join("day/doc1.enc").exists());
    assert!(!Path::new(&t.spool).exists());
    Ok(())
}

#[test]
fn sender_counts_retained_files_once_and_rebuilds_after_offline_cleanup() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut c = setup(root.path())?;
    c.capture_batch_files = 1;
    c.spool_quota = 32;
    c.reserve_free_bytes = 0;
    let j = Journal::create(&root.path().join("journal"), "sender")?;
    let retained = c.state.join("spool/previous");
    write(&retained, [0; 8])?;
    for i in 0..8 {
        write(c.exchange.join(format!("doc{i}.enc")), [1; 3])?;
    }
    let mut scan = Scan::start(&j, true)?;
    for i in 1..=8 {
        let batch = scan.inputs.next_batch(&c)?;
        assert_eq!(batch.len(), 1);
        scan.capture(&c, &j, batch)?;
        let job = scan.prepared.next().context("missing captured job")?;
        j.published(job.transfer.id, job.publication)?;
        assert_eq!(scan.inputs.spool.capacity(&c)?, 24 - 3 * i);
    }
    assert_eq!(scan.inputs.spool.scans, 1);
    assert_eq!(fs::capacity(&c)?, 0);
    drop(scan);
    write(c.exchange.join("doc9.enc"), [1; 3])?;
    assert!(Inputs::default().next_batch(&c).is_err());
    // Simulate a verified offline retirement while the sender is stopped.
    std::fs::remove_file(retained)?;
    let mut reopened = Scan::start(&j, true)?;
    assert_eq!(reopened.inputs.spool.capacity(&c)?, 8);
    write(c.state.join("quarantine/incident"), [0; 6])?;
    assert!(reopened.inputs.next_batch(&c).is_err());
    assert_eq!(reopened.inputs.spool.scans, 1);
    assert_eq!(fs::capacity(&c)?, 2);
    Ok(())
}
