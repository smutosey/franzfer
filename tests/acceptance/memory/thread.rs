//! Standalone probe. Build and run with thread.py. No Cargo dependencies.
use std::{hint::black_box, process::Command, sync::mpsc, thread, time::Duration};

fn main() {
    let mode = std::env::args().nth(1).unwrap();
    match mode.as_str() {
        // Each case starts with a fresh main thread. The driver is excluded
        // from the comparison, since it also uses std::process.
        "all" => {
            for case in ["empty", "current", "ready", "wait", "repeat"] {
                let result = Command::new(std::env::current_exe().unwrap())
                    .arg(case)
                    .status()
                    .unwrap();
                assert!(result.success());
            }
        }
        "empty" => {}
        "current" => drop(black_box(thread::current())),
        "ready" | "wait" | "repeat" => {
            let rounds = if mode == "repeat" { 1000 } else { 1 };
            for n in 0..rounds {
                let (tx, rx) = mpsc::sync_channel(1);
                if mode != "ready" {
                    // Keep the sender open but idle. A timeout exercises
                    // the wait path without racing another thread's send.
                    assert_eq!(
                        rx.recv_timeout(Duration::from_millis(1)),
                        Err(mpsc::RecvTimeoutError::Timeout)
                    );
                }
                tx.send(n).unwrap();
                assert_eq!(rx.recv().unwrap(), n);
            }
        }
        _ => panic!("unknown case"),
    }
}
