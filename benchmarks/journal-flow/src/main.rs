//! Two durable boundaries per receive wave. No Kafka or file I/O in this probe.
use franzfer_core::protocol::{Body, Manifest, Reason, Stage};
use franzfer_state::{Delivery, Journal};
use std::collections::HashSet;
use std::time::Instant;

mod kv;
#[cfg(unix)]
mod valkey;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Row = (Delivery, String);
const N: usize = 128;
const READY_MS: u64 = 1_700_000_000_000;
const DELIVERED_MS: u64 = READY_MS + 1;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Intent,
    Delivered,
}

fn rows() -> Vec<Row> {
    (1..=N)
        .map(|i| {
            let name = format!("archive-{i:08}.enc");
            let output = format!("/exchange/{name}");
            let delivery = Delivery {
                route: "packages".into(),
                sender: "gateway".into(),
                revision: 1,
                transfer_id: (i as u128).to_be_bytes(),
                publication_id: ((i + N) as u128).to_be_bytes(),
                recipient: "archive".into(),
                manifest: Manifest {
                    name,
                    size: 1_048_576,
                    sha256: [i as u8; 32],
                    business_id: None,
                },
                path: format!("/state/inbox/{i:032x}"),
            };
            (delivery, output)
        })
        .collect()
}

#[derive(Default)]
struct Times {
    intent: u128,
    delivered: u128,
}

fn measure(
    rows: &[Row],
    width: usize,
    mut apply: impl FnMut(&[Row], Step) -> Result<()>,
) -> Result<Times> {
    let mut time = Times::default();
    for batch in rows.chunks(width) {
        let start = Instant::now();
        apply(batch, Step::Intent)?;
        time.intent += start.elapsed().as_nanos();
        let start = Instant::now();
        apply(batch, Step::Delivered)?;
        time.delivered += start.elapsed().as_nanos();
    }
    Ok(time)
}

fn sqlite(rows: &[Row], width: usize) -> Result<Times> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal.db");
    let db = Journal::create(&path, "flow")?;
    assert_eq!(db.settings()?, ("wal".into(), 2, true));
    let time = measure(rows, width, |batch, step| {
        match step {
            Step::Intent => db.ready_with_intent_batch(batch.to_vec(), READY_MS)?,
            Step::Delivered => {
                let entries = batch.iter().map(|(d, _)| d.clone()).collect();
                db.mark_delivered_batch(entries, DELIVERED_MS)?;
            }
        }
        Ok(())
    })?;
    let phases = db.timing().phases();
    let commits = phases.iter().find(|p| p.0 == "journal_commit").unwrap().1;
    assert_eq!(commits.0, (rows.len() / width * 2) as u64);
    drop(db);

    let db = Journal::open(&path, "flow")?;
    assert!(db.pending_deliveries()?.is_empty());
    let delivered = db.pending_archives()?;
    assert!(delivered.iter().eq(rows.iter().map(|(d, _)| d)));
    let events = db.outbox()?;
    assert_eq!(events.len(), rows.len() * 2);
    let mut ids = HashSet::new();
    let mut expected = events.iter();
    for batch in rows.chunks(width) {
        for (sequence, kind, ms) in [
            (1, Stage::Ready, READY_MS),
            (2, Stage::Delivered, DELIVERED_MS),
        ] {
            for (d, _) in batch {
                let event = expected.next().unwrap();
                assert_eq!(event.route, d.route);
                assert_eq!(event.revision, d.revision);
                assert_eq!(event.sender, d.sender);
                assert_eq!(event.transfer_id, d.transfer_id);
                assert_eq!(event.publication_id, d.publication_id);
                assert_eq!(event.target.as_ref(), Some(&d.recipient));
                assert_eq!(event.created_ms, ms);
                let Body::Receipt {
                    event_id,
                    seq,
                    stage,
                    sha256,
                    reason,
                    observed_ms,
                } = &event.body
                else {
                    panic!("not a receipt")
                };
                assert!(ids.insert(*event_id));
                assert_eq!((*seq, *stage, *observed_ms), (sequence, kind, ms));
                assert_eq!(*sha256, d.manifest.sha256);
                assert_eq!(*reason, Reason::None);
            }
        }
    }
    Ok(time)
}

#[cfg(not(unix))]
fn main() -> Result<()> {
    Err("Run this four-engine probe in the Linux journal image (Unix socket required)".into())
}

#[cfg(unix)]
fn main() -> Result<()> {
    type Probe = fn(&[Row], usize) -> Result<Times>;
    let tests: [(&str, Probe); 4] = [
        ("sqlite", sqlite),
        ("redb", kv::redb_flow),
        ("fjall", kv::fjall_flow),
        ("valkey", valkey::flow),
    ];
    let rows = rows();
    println!("round,order,engine,files,batch,commits,intent_ns,delivered_ns,elapsed_ns");
    let mut widths = [16, 32];
    for round in 0..tests.len() {
        for width in widths {
            for position in 0..tests.len() {
                let (name, probe) = tests[(round + position) % tests.len()];
                let t = probe(&rows, width)?;
                println!(
                    "{},{},{name},{N},{width},{},{},{},{}",
                    round + 1,
                    position + 1,
                    N / width * 2,
                    t.intent,
                    t.delivered,
                    t.intent + t.delivered
                );
            }
        }
        widths.reverse();
    }
    Ok(())
}
