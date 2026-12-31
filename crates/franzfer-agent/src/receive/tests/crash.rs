//! A move may be picked up before SQLite records DELIVERED or acknowledges receipts.
use super::*;
use std::{env, process::Command, thread};

const ROOT: &str = "FRANZFER_TEST_MOVE_ROOT";
const STOP: &str = "FRANZFER_TEST_MOVE_STOP";

fn receipt_ids(j: &Journal) -> Result<Vec<Id>> {
    let events = j.outbox()?;
    assert_eq!(events.len(), 2);
    let mut ids = Vec::new();
    for (event, expected) in events.into_iter().zip([Stage::Ready, Stage::Delivered]) {
        assert_eq!(event.transfer_id, [1; 16]);
        assert_eq!(event.publication_id, [2; 16]);
        let Body::Receipt {
            event_id, stage, ..
        } = event.body
        else {
            bail!("expected a receipt")
        };
        assert_eq!(stage, expected);
        ids.push(event_id);
    }
    Ok(ids)
}

fn receiver(dir: &Path) -> Result<()> {
    let stop = env::var(STOP)?;
    let (mut c, mut j, d) = staged(dir)?;
    c.archive_local = false;
    c.move_on_delivery = true;
    c.receipts = stop != "installed";
    j.bind_route(&c.route, c.revision, c.digest()?)?;
    if !c.receipts {
        j.disable_receipts()?;
    }
    disk::OpenOptions::new()
        .write(true)
        .open(&d.path)?
        .sync_all()?;
    fs::sync(&c.state.join("inbox"))?;

    let output = c.exchange.join(&d.manifest.name);
    let src = prepare(&c, d.clone()).temporary?;
    assert!(j.ready_with_intent(d.clone(), output.to_str().unwrap().into(), now())?);
    fs::install(&src, &output)?;
    if c.receipts {
        j.mark_moved_batch(vec![d], now())?;
        // A local observer stands in for the receipt sink. No network is used.
        let ids = receipt_ids(&j)?;
        fs::save_new(&dir.join("events.json"), &serde_json::to_vec(&ids)?)?;
        if stop == "after_ack" {
            assert_eq!(j.ack_batch(ids)?, 2);
        }
    }
    fs::save_new(&dir.join("installed.json"), &serde_json::to_vec(&c)?)?;
    thread::sleep(Duration::from_secs(60));
    bail!("parent did not terminate receiver")
}

fn kill_after_move(dir: &Path, pickup: bool, stop: &str) -> Result<Config> {
    let mut child = Command::new(env::current_exe()?)
        .args(["--exact", "receive::tests::crash::r3_12_move_crash"])
        .env(ROOT, dir)
        .env(STOP, stop)
        .spawn()?;
    let barrier = dir.join("installed.json");
    let deadline = Instant::now() + Duration::from_secs(20);
    let observed = (|| -> Result<Config> {
        while !barrier.try_exists()? {
            if let Some(status) = child.try_wait()? {
                bail!("receiver exited early ({status})");
            }
            ensure!(Instant::now() < deadline, "move barrier timeout");
            thread::sleep(Duration::from_millis(10));
        }
        let c: Config = serde_json::from_slice(&disk::read(barrier)?)?;
        let output = c.exchange.join("sample.enc");
        ensure!(disk::read(&output)? == b"abc", "incomplete output");
        if pickup {
            disk::rename(output, dir.join("collected"))?;
        }
        Ok(c)
    })();
    if child.try_wait()?.is_none() {
        child.kill()?;
        assert!(!child.wait()?.success());
    } else {
        observed?;
        bail!("receiver exited before kill");
    }
    observed
}

#[test]
fn r3_12_move_crash() -> Result<()> {
    if let Some(dir) = env::var_os(ROOT) {
        return receiver(Path::new(&dir));
    }
    for pickup in [false, true] {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        let c = kill_after_move(dir, pickup, "installed")?;
        assert!(durable_kafka(&c) && c.move_on_delivery && !c.receipts);
        assert!(dir.join("test.db-wal").metadata()?.len() > 0);
        let output = c.exchange.join("sample.enc");
        let collected = dir.join("collected");
        for expected in ["OUTPUT_INTENT", "UNCERTAIN"] {
            let mut j = Journal::open(&dir.join("test.db"), "owner")?;
            crate::storage::verify_route(&c, &j)?;
            j.disable_receipts()?;
            let pending = j.pending_deliveries()?;
            assert_eq!(pending.len(), 1);
            let (d, stage, target) = &pending[0];
            assert_eq!(stage, expected);
            assert_eq!(target.as_deref(), output.to_str());
            assert!(!Path::new(&d.path).try_exists()?);
            assert!(recover(&c, &j, || panic!("unexpected handoff")).is_err());
            assert_eq!(j.known_delivery(d.clone())?.as_deref(), Some("UNCERTAIN"));
            assert!(j.outbox()?.is_empty());
            assert_eq!(disk::read_dir(c.state.join("inbox"))?.count(), 0);
            assert_eq!(disk::read_dir(&c.exchange)?.count(), usize::from(!pickup));
            assert_eq!(
                disk::read(if pickup { &collected } else { &output })?,
                b"abc"
            );
        }
    }
    for stop in ["before_ack", "after_ack"] {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        let c = kill_after_move(dir, true, stop)?;
        assert!(durable_kafka(&c) && c.move_on_delivery && c.receipts);
        assert!(dir.join("test.db-wal").metadata()?.len() > 0);
        let ids: Vec<Id> = serde_json::from_slice(&disk::read(dir.join("events.json"))?)?;
        for restart in 0..2 {
            let j = Journal::open(&dir.join("test.db"), "owner")?;
            crate::storage::verify_route(&c, &j)?;
            recover(&c, &j, || panic!("duplicate handoff"))?;
            assert!(j.pending_deliveries()?.is_empty());
            if restart == 0 && stop == "before_ack" {
                assert_eq!(receipt_ids(&j)?, ids);
                assert_eq!(j.ack_batch(ids.clone())?, 2);
            }
            assert!(j.outbox()?.is_empty());
            assert_eq!(j.ack_batch(ids.clone())?, 0);
            assert_eq!(disk::read_dir(&c.exchange)?.count(), 0);
            assert_eq!(disk::read_dir(c.state.join("inbox"))?.count(), 0);
            assert_eq!(disk::read(dir.join("collected"))?, b"abc");
        }
    }
    Ok(())
}

#[test]
fn r3_11_ready_survives_failed_identity_checks_and_pickup() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut c, mut j, d) = staged(tmp.path())?;
    c.archive_local = false;
    c.move_on_delivery = true;
    c.receipts = false;
    j.bind_route(&c.route, c.revision, c.digest()?)?;
    j.disable_receipts()?;
    assert!(j.mark_ready(d.clone(), now())?);
    drop(j);
    let missing = tmp.path().join("missing.db");
    let path = tmp.path().join("test.db");
    let output = c.exchange.join(&d.manifest.name);
    assert!(Journal::open(&missing, "owner").is_err());
    assert!(!missing.try_exists()?);
    assert!(Journal::open(&path, "other").is_err());
    c.revision += 1;
    for _ in 0..2 {
        let j = Journal::open(&path, "owner")?;
        assert!(crate::storage::verify_route(&c, &j).is_err());
        assert_eq!(j.known_delivery(d.clone())?.as_deref(), Some("READY"));
        assert_eq!(disk::read(&d.path)?, b"abc");
        assert!(!output.try_exists()?);
    }
    c.revision -= 1;
    for restart in 0..2 {
        let mut j = Journal::open(&path, "owner")?;
        crate::storage::verify_route(&c, &j)?;
        j.disable_receipts()?;
        recover(&c, &j, || Ok(()))?;
        if restart == 0 {
            assert_eq!(disk::read(&output)?, b"abc");
            disk::remove_file(&output)?;
        }
        assert_eq!(j.known_delivery(d.clone())?.as_deref(), Some("DELIVERED"));
        assert!(!j.mark_ready(d.clone(), now())?);
        assert!(j.pending_deliveries()?.is_empty());
        assert!(j.outbox()?.is_empty());
        assert!(!output.try_exists()?);
        assert!(!Path::new(&d.path).try_exists()?);
    }
    Ok(())
}

#[test]
fn r3_11_offline_inbox_review_never_adopts_or_exposes_private_files() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let (c, j, d) = staged(tmp.path())?;
    let directory = c.state.join("inbox");
    let recipient = crate::control::diagnostic_recipient(&c).unwrap();
    let review = || crate::storage::review_inbox(&c, &j, recipient);
    for _ in 0..2 {
        let report = review()?;
        assert_eq!(report["unregistered"], 1);
        assert_eq!(report["sample"][0]["transfer"], hex::encode(d.transfer_id));
        assert!(j.known_delivery(d.clone())?.is_none());
        assert_eq!(disk::read(&d.path)?, b"abc");
        assert!(!c.exchange.join(&d.manifest.name).exists());
        assert!(j.outbox()?.is_empty());
    }
    j.mark_ready(d.clone(), now())?;
    assert_eq!(review()?["unregistered"], 0);
    disk::write(directory.join("private-name.tmp"), b"")?;
    for n in 2..=36u8 {
        disk::write(directory.join(format!("{}.bin", hex::encode([n; 16]))), b"")?;
    }
    let report = review()?;
    assert_eq!(report["unregistered"], 35);
    assert_eq!(report["sample"].as_array().unwrap().len(), 32);
    assert_eq!(report["other_entries"], 1);
    assert!(!report.to_string().contains("private-name"));
    Ok(())
}
