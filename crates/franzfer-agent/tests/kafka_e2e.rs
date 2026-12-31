//! Disposable FRANZFER_LAB only. Require empty topics or explicitly declared
//! starting offsets. The observer never resets or deletes broker state.
mod support;
use anyhow::{Context, Result, ensure};
use franzfer_core::protocol::{Body, Stage};
use std::{
    collections::{HashMap, HashSet},
    fs,
};
use support::Lab;

#[test]
#[ignore = "requires a fresh isolated FRANZFER_LAB with preprovisioned topics and ACLs"]
fn two_subscribers_and_restart() -> Result<()> {
    let lab = Lab::load()?;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let gateway = lab.agent(&root, "gateway")?;
    let readers = [lab.agent(&root, "archive")?, lab.agent(&root, "crypto")?];
    let roles = ["archive", "crypto"];
    let mut data = Vec::new();
    let mut receipts = Vec::new();
    let mut replay = Vec::new();
    let route = &lab.route;
    for role in roles {
        data.push(lab.observe(role, format!("franzfer.v1.data.{route}"))?);
        receipts.push(lab.observe("gateway", format!("franzfer.v1.receipt.{route}.{role}"))?);
        replay.push(lab.observe(role, format!("franzfer.v1.replay.{route}.{role}"))?);
    }
    gateway.init()?;
    for agent in &readers {
        agent.init()?;
    }
    ensure!(gateway.receipts()? == 0, "journal is not empty");

    let id = hex::encode(franzfer_core::new_id());
    let mut samples = vec![("empty", 0), ("inline", 257), ("parts", 1024 * 1024 + 17)];
    if lab.hybrid {
        samples.push(("s3", 16 * 1024 * 1024 + 1));
    }
    let mut files = HashMap::new();
    for (kind, len) in samples {
        let name = format!("{id}-{kind}.enc");
        let bytes: Vec<u8> = (0..len).map(|i| ((i * 37 + i / 256) % 251) as u8).collect();
        fs::write(gateway.exchange.join(&name), &bytes)?;
        files.insert(name, (kind, bytes));
    }
    gateway.run()?;
    for agent in &readers {
        for name in files.keys() {
            ensure!(!agent.exchange.join(name).exists(), "premature delivery");
        }
    }

    // Inspect the actual Kafka records. A successful round trip alone would
    // also pass if the hybrid implementation silently fell back to Kafka.
    let mut publications = HashMap::new();
    let mut chunks = 0;
    let mut ends = 0;
    let records = data[0].read()?;
    for e in &records {
        let (kind, manifest) = match &e.body {
            Body::Inline { manifest, .. } => ("inline", manifest),
            Body::Begin {
                manifest,
                part_count,
                chunk_bytes,
            } => {
                ensure!(*part_count == 3 && *chunk_bytes == 524288);
                ("parts", manifest)
            }
            Body::Claim {
                manifest,
                profile,
                object_key,
                version_id,
            } => {
                ensure!(
                    lab.hybrid
                        && profile == "lab"
                        && object_key
                            == &format!("files/{route}/gateway/{}", hex::encode(e.transfer_id))
                );
                ensure!(!version_id.is_empty() && version_id != "null");
                ("s3", manifest)
            }
            Body::Chunk { index, .. } => {
                ensure!(*index == chunks);
                chunks += 1;
                continue;
            }
            Body::End { .. } => {
                ends += 1;
                continue;
            }
            Body::Receipt { .. } => anyhow::bail!("receipt on data topic"),
        };
        let (wanted, bytes) = files.get(&manifest.name).context("unrelated file in lab")?;
        ensure!(
            kind == *wanted || (*wanted == "empty" && kind == "inline"),
            "wrong path for {wanted}"
        );
        ensure!(manifest.matches_data(bytes), "manifest differs from source");
        ensure!(
            publications
                .insert(e.transfer_id, (e.publication_id, manifest.sha256))
                .is_none(),
            "duplicate publication"
        );
    }
    ensure!(
        publications.len() == files.len() && chunks == 3 && ends == 1,
        "missing messages"
    );
    let original = records
        .iter()
        .find(|e| {
            if lab.hybrid {
                matches!(e.body, Body::Claim { .. })
            } else {
                matches!(e.body, Body::Begin { .. })
            }
        })
        .context("nothing to replay")?
        .clone();
    drop(records);
    let mut archive_seq = 0;
    let mut receipt_counts = [0; 2];

    for (i, agent) in readers.iter().enumerate() {
        agent.run()?;
        data[i].committed_to_end()?;
        for (name, (_, expected)) in &files {
            let path = agent.exchange.join(name);
            ensure!(
                fs::read(&path)? == *expected,
                "incorrect bytes at {}",
                roles[i]
            );
            // Model a legacy program which immediately consumes its file.
            fs::remove_file(path)?;
        }
        let mut delivered = HashSet::new();
        for e in receipts[i].read()? {
            receipt_counts[i] += 1;
            let Body::Receipt {
                stage, sha256, seq, ..
            } = e.body
            else {
                anyhow::bail!("invalid reply")
            };
            ensure!(
                publications.get(&e.transfer_id) == Some(&(e.publication_id, sha256)),
                "receipt identity mismatch"
            );
            if matches!(stage, Stage::Delivered | Stage::Archived) {
                delivered.insert(e.transfer_id);
                if i == 0 && e.transfer_id == original.transfer_id {
                    archive_seq = archive_seq.max(seq);
                }
            }
        }
        ensure!(
            delivered.len() == files.len(),
            "missing delivery receipts for {}",
            roles[i]
        );
    }
    gateway.run()?;
    let pairs = (files.len() * readers.len()) as u64;
    ensure!(gateway.receipts()? == pairs, "incomplete receipt matrix");
    for observer in &receipts {
        observer.committed_to_end()?;
    }
    ensure!(archive_seq > 0);
    gateway.retry(&original.transfer_id, "archive")?;
    let replayed = replay[0].read()?;
    ensure!(
        replay[1].read()?.is_empty(),
        "addressed replay leaked to crypto"
    );
    let head = replayed.first().context("missing archive replay")?;
    ensure!(
        head.body == original.body && head.publication_id != original.publication_id,
        "replay changed manifest or reused original plan"
    );
    ensure!(
        replayed
            .iter()
            .all(|e| e.target.as_deref() == Some("archive")
                && e.transfer_id == original.transfer_id
                && e.publication_id == head.publication_id)
    );
    for agent in &readers {
        agent.run()?;
        for name in files.keys() {
            ensure!(
                !agent.exchange.join(name).try_exists()?,
                "duplicate delivery after restart"
            );
        }
    }
    gateway.run()?;
    replay[0].committed_to_end()?;
    let after = receipts[0].read()?;
    ensure!(
        after.len() == receipt_counts[0] + 1,
        "expected one fresh archive receipt"
    );
    ensure!(
        receipts[1].read()?.len() == receipt_counts[1],
        "crypto reported an unrequested delivery"
    );
    ensure!(after.iter().any(|e|e.transfer_id==original.transfer_id && e.publication_id==head.publication_id
        && matches!(e.body,Body::Receipt{stage:Stage::Delivered|Stage::Archived,seq,..} if seq>archive_seq)),"missing fresh replay confirmation");
    receipts[0].committed_to_end()?;
    ensure!(
        gateway.receipts()? == pairs,
        "receipt count changed after restart"
    );
    for observer in &data {
        observer.committed_to_end()?;
    }
    println!(
        "Verified {} files, {pairs} deliveries, hybrid={}, restart without redelivery",
        files.len(),
        lab.hybrid
    );
    Ok(())
}
