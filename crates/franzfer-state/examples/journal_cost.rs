//! Local storage calibration on scratch data, without Kafka or a running agent.
use franzfer_state::{Journal, Transfer};
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::time::Instant;

const N: u8 = 64;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn sample(root: &Path, mode: &str, group: usize) -> Result<u128> {
    let dir = tempfile::tempdir_in(root)?;
    let path = dir.path().join("scratch");
    if mode == "sync" {
        // Distinct dirty 4 KiB pages per group, same total payload in each run.
        let mut f = File::create_new(&path)?;
        f.sync_all()?;
        let start = Instant::now();
        for i in 1..=N {
            f.write_all(&[i; 4096])?;
            if usize::from(i).is_multiple_of(group) {
                f.sync_all()?;
            }
        }
        let ns = start.elapsed().as_nanos();
        assert_eq!(f.metadata()?.len(), u64::from(N) * 4096);
        return Ok(ns);
    }
    let j = Journal::create(&path, "calibration")?;
    assert_eq!(j.settings()?, ("wal".to_owned(), 2, true));
    let jobs: Vec<_> = (1..=N)
        .map(|i| Transfer {
            id: [i; 16],
            route: "packages".into(),
            revision: 1,
            sender: "gateway".into(),
            source: format!("input-{i}"),
            spool: format!("spool-{i}"),
        })
        .collect();
    if mode == "lookup" {
        j.claim_batch(jobs.clone())?;
        let start = Instant::now();
        for t in jobs {
            assert_eq!(j.stage(t.id)?.as_deref(), Some("CLAIM_INTENT"));
        }
        return Ok(start.elapsed().as_nanos());
    }
    let start = Instant::now();
    for batch in jobs.chunks(group) {
        j.claim_batch(batch.to_vec())?;
    }
    let ns = start.elapsed().as_nanos();
    drop(j);
    assert_eq!(
        Journal::open(&path, "calibration")?.unfinished()?.len(),
        usize::from(N)
    );
    Ok(ns)
}
fn main() -> Result<()> {
    let root = std::env::args_os()
        .nth(1)
        .ok_or("specify an existing scratch directory")?;
    let root = Path::new(&root);
    let modes = [
        ("claim", 1),
        ("claim", 8),
        ("sync", 1),
        ("sync", 8),
        ("lookup", 1),
    ];
    println!("round,mode,records,batch,elapsed_ns");
    for round in 0..5 {
        for i in 0..modes.len() {
            let (mode, batch) = modes[(i + round) % modes.len()];
            let elapsed = sample(root, mode, batch)?;
            println!("{round},{mode},{N},{batch},{elapsed}");
        }
    }
    Ok(())
}
