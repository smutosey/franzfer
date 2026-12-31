//! Isolate concurrency on private files. Never expose a final delivery name.
use franzfer_core::sha256;
use std::{fs::File, io::Write, path::Path, time::Instant};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::args_os().nth(1).ok_or("scratch directory")?;
    let cache = Path::new(&root).join("franzfer-inputs/v1-smoke-41");
    let mut corpus = Vec::new();
    for i in 0..10 {
        let data = std::fs::read(cache.join(format!("synthetic-{i:06}.enc")))?;
        assert_eq!(data.len(), 1 << 20);
        corpus.push((i, sha256(&data[..])?, data));
    }
    let widths = [1, 2, 4, 8];
    println!("round,width,elapsed_ns");
    for round in 0..4 {
        for i in 0..widths.len() {
            let width = widths[(i + round) % widths.len()];
            let tmp = tempfile::tempdir_in(&root)?;
            let dir = tmp.path();
            let start = Instant::now();
            for group in corpus.chunks(width) {
                std::thread::scope(|s| {
                    for (id, expected, bytes) in group {
                        s.spawn(move || {
                            let path = dir.join(id.to_string());
                            let mut file = File::create_new(&path).unwrap();
                            file.write_all(bytes).unwrap();
                            file.sync_all().unwrap();
                            assert_eq!(sha256(File::open(path).unwrap()).unwrap(), *expected);
                        });
                    }
                });
            }
            println!("{round},{width},{}", start.elapsed().as_nanos());
        }
    }
    Ok(())
}
