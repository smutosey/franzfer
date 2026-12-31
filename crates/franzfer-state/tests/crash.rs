//! A separate test process exits abruptly with the SQLite writer still alive.
use franzfer_core::protocol::Manifest;
use franzfer_state::{Delivery, Journal};
use std::process::Command;

fn delivery() -> Delivery {
    Delivery {
        route: "packages".into(),
        sender: "gateway".into(),
        revision: 1,
        transfer_id: [1; 16],
        publication_id: [2; 16],
        recipient: "archive".into(),
        manifest: Manifest {
            name: "file".into(),
            size: 0,
            sha256: franzfer_core::sha256(std::io::empty()).unwrap().0,
            business_id: None,
        },
        path: "durable".into(),
    }
}

#[test]
fn r3_12_crash_at_delivery_boundaries() {
    const CHILD: &str = "FRANZFER_TEST_CRASH_ROOT";
    if let Some(path) = std::env::var_os(CHILD) {
        let dir = std::path::Path::new(&path);
        std::fs::File::create_new(dir.join("durable"))
            .unwrap()
            .sync_all()
            .unwrap();
        let db = Journal::create(&dir.join("journal"), "storage").unwrap();
        let boundary = std::env::var("FRANZFER_TEST_BOUNDARY").unwrap();
        if boundary == "READY_WITH_INTENT" {
            assert!(db.ready_with_intent(delivery(), "out".into(), 123).unwrap());
        } else {
            db.mark_ready(delivery(), 123).unwrap();
        }
        if matches!(boundary.as_str(), "OUTPUT_INTENT" | "DELIVERED") {
            db.output_intent(delivery(), "out".into()).unwrap();
            std::fs::hard_link(dir.join("durable"), dir.join("out")).unwrap();
            // Simulate a downstream importer that immediately consumes the file.
            std::fs::remove_file(dir.join("out")).unwrap();
            if boundary == "DELIVERED" {
                db.mark_delivered(delivery(), 124).unwrap();
            }
        }
        // process::exit skips all Rust destructors including the journal's shutdown.
        std::process::exit(76);
    }
    for boundary in ["READY", "READY_WITH_INTENT", "OUTPUT_INTENT", "DELIVERED"] {
        let dir = tempfile::tempdir().unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "r3_12_crash_at_delivery_boundaries"])
            .env("FRANZFER_TEST_BOUNDARY", boundary)
            .env(CHILD, dir.path())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(76));
        let mut previous_receipts = None;
        for restart in 0..2 {
            let db = Journal::open(&dir.path().join("journal"), "storage").unwrap();
            let intent = matches!(boundary, "OUTPUT_INTENT" | "READY_WITH_INTENT");
            assert!(!db.ready_with_intent(delivery(), "out".into(), 999).unwrap());
            if intent && restart == 0 {
                assert_eq!(
                    db.pending_deliveries().unwrap(),
                    [(delivery(), "OUTPUT_INTENT".into(), Some("out".into()))]
                );
                db.mark_uncertain(delivery(), 125).unwrap();
            }
            let expected = if intent { "UNCERTAIN" } else { boundary };
            assert_eq!(
                db.known_delivery(delivery()).unwrap().as_deref(),
                Some(expected)
            );
            assert!(!db.mark_ready(delivery(), 999).unwrap());
            let receipts = db.outbox().unwrap();
            assert_eq!(receipts.len(), if boundary == "READY" { 1 } else { 2 });
            if let Some(previous) = previous_receipts {
                assert_eq!(receipts, previous);
            }
            previous_receipts = Some(receipts);
            assert!(dir.path().join("durable").is_file());
            assert!(!dir.path().join("out").exists());
        }
    }
}
