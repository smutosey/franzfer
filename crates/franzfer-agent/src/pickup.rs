//! Offline only. A trusted operator supplies a receipt exported by the
//! downstream application. We check its binding, not its authenticity.
use crate::{
    config::{Config, JournalBackend, Mode},
    control, fs, now,
};
use anyhow::{Context, Result, ensure};
use franzfer_core::{
    protocol::{Id, valid_id},
    sha256,
};
use franzfer_state::Journal;
use serde::Deserialize;
use std::{io::Read, path::Path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    result: String,
    case_id: String,
    route: String,
    revision: u64,
    sender: String,
    recipient: String,
    transfer: String,
    publication: String,
    seq: u64,
    size: u64,
    sha256: String,
}

fn absent(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e.into()),
    }
}

pub fn confirm(c: &Config, j: &Journal, id: Id, path: &Path) -> Result<bool> {
    ensure!(
        c.mode == Mode::KafkaOnly
            && c.journal_backend == JournalBackend::Sqlite
            && !c.process_durability
            && c.move_on_delivery
            && !c.archive_local
            && c.recipient.is_some(),
        "pickup requires a SQLite FULL Kafka-only move receiver"
    );
    ensure!(path.is_absolute(), "absolute evidence path required");
    fs::root(path.parent().context("missing evidence directory")?)?;
    let real = path.canonicalize()?;
    for dir in [&c.state, &c.exchange]
        .into_iter()
        .chain(c.archive_dir.iter())
    {
        fs::separate(&real, &dir.canonicalize()?)?;
    }
    let mut bytes = Vec::new();
    fs::regular(path)?.take(4097).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 4096, "oversized evidence");
    let e: Evidence =
        serde_json::from_slice(&bytes).map_err(|_| anyhow::anyhow!("invalid pickup evidence"))?;
    ensure!(
        e.result == "picked_up"
            && valid_id(&e.case_id)
            && e.route == c.route
            && e.revision == c.revision
            && e.sender == c.sender
            && Some(&e.recipient) == c.recipient.as_ref()
            && control::parse_id(&e.transfer)? == id,
        "pickup evidence is not for this route and transfer"
    );
    let (mut d, stage, output) = j.pickup_candidate(id)?;
    ensure!(
        d.route == e.route
            && d.revision == e.revision
            && d.sender == e.sender
            && d.recipient == e.recipient
            && control::parse_id(&e.publication)? == d.publication_id
            && e.sha256 == hex::encode(d.manifest.sha256)
            && e.size == d.manifest.size,
        "pickup evidence does not match the delivery"
    );
    fs::name(&d.manifest.name)?;
    if stage == "UNCERTAIN" {
        let src = c
            .state
            .join("inbox")
            .join(format!("{}.bin", hex::encode(id)));
        let dst = c.exchange.join(&d.manifest.name);
        ensure!(
            src == Path::new(&d.path)
                && dst == Path::new(&output)
                && absent(&src)?
                && absent(&dst)?,
            "move is not consistent with external pickup"
        );
    }
    if let Some(dir) = &c.archive_dir {
        d.path.clear(); // lookup only, never create a missing archive
        let archived = crate::archive::received(c, j, dir, &d)?;
        ensure!(
            sha256(fs::regular(&archived)?)? == (d.manifest.sha256, d.manifest.size),
            "archive does not match the delivery"
        );
    }
    Ok(j.confirm_pickup(
        d,
        e.seq,
        sha256(bytes.as_slice())?.0,
        e.case_id,
        control::actor()?,
        now(),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzfer_core::protocol::Manifest;
    use franzfer_state::Delivery;
    use std::fs as disk;

    #[test]
    fn only_a_matching_receipt_can_release_a_stopped_uncertain_move() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let template = include_str!("../../../deploy/examples/franzfer.toml")
            .replace("/srv/franzfer", &root.to_string_lossy().replace('\\', "/"));
        let c = Config::parse(&format!(
            "recipient='archive'\nmove_on_delivery=true\n{template}"
        ))?;
        disk::create_dir_all(c.state.join("inbox"))?;
        disk::create_dir_all(&c.exchange)?;
        let db = c.state.join("journal.sqlite");
        let j = Journal::create(&db, "owner")?;
        let id = [1; 16];
        let src = c
            .state
            .join("inbox")
            .join(format!("{}.bin", hex::encode(id)));
        let dst = c.exchange.join("p.enc");
        let proof = root.join("evidence.json");
        let d = Delivery {
            route: c.route.clone(),
            sender: c.sender.clone(),
            recipient: "archive".into(),
            revision: c.revision,
            transfer_id: id,
            publication_id: [2; 16],
            path: src.to_str().unwrap().into(),
            manifest: Manifest {
                name: "p.enc".into(),
                size: 3,
                sha256: sha256(&b"abc"[..])?.0,
                business_id: None,
            },
        };
        let mut data = serde_json::json!({"result":"picked_up","case_id":"case_1","route":d.route,
            "sender":d.sender,"recipient":d.recipient,"revision":d.revision,"size":3,
            "transfer":hex::encode(id),"publication":hex::encode(d.publication_id),
            "sha256":hex::encode(d.manifest.sha256),"seq":2});
        let save = |json: &serde_json::Value| disk::write(&proof, json.to_string());
        save(&data)?;
        j.ready_with_intent(d.clone(), dst.to_str().unwrap().into(), 1)?;
        assert!(confirm(&c, &j, id, &proof).is_err());
        j.mark_uncertain(d.clone(), 2)?;
        let events = j.outbox()?;
        for name in [&src, &dst] {
            disk::write(name, b"abc")?;
            assert!(confirm(&c, &j, id, &proof).is_err());
            disk::remove_file(name)?;
        }
        for key in ["transfer", "publication", "sha256", "recipient", "result"] {
            let mut other = data.clone();
            other[key] = serde_json::json!("different");
            save(&other)?;
            assert!(confirm(&c, &j, id, &proof).is_err());
        }
        data["seq"] = serde_json::json!(1);
        save(&data)?;
        assert!(confirm(&c, &j, id, &proof).is_err());
        assert_eq!(j.pending_deliveries()?.len(), 1);
        data["seq"] = serde_json::json!(2);
        save(&data)?;
        assert!(confirm(&c, &j, id, &proof)?);
        drop(j);
        let j = Journal::open(&db, "owner")?;
        j.verify_pickups()?;
        assert!(!confirm(&c, &j, id, &proof)?);
        data["case_id"] = serde_json::json!("different");
        save(&data)?;
        assert!(confirm(&c, &j, id, &proof).is_err());
        assert_eq!(
            j.known_delivery(d.clone())?.as_deref(),
            Some("EXTERNAL_PICKUP")
        );
        assert!(!j.replay_receipt(d.clone(), 3)?);
        let mut other = d;
        other.publication_id = [8; 16];
        assert!(j.replay_receipt(other, 4).is_err());
        assert!(j.pending_deliveries()?.is_empty());
        crate::receive::recover(&c, &j, || Ok(()))?;
        assert_eq!(events, j.outbox()?);
        assert!(absent(&dst)?);
        Ok(())
    }
}
