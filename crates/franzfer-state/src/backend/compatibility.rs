//! Generate the old Valkey payload with the original v1 projection codec.
//! The new native engine must read it and remain readable by that codec.
use super::*;
use crate::{HistoryPolicy, Transfer};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

type Snapshot = BTreeMap<Vec<u8>, Vec<u8>>;
#[derive(Default, Clone)]
struct Memory(Arc<Mutex<Snapshot>>);
impl Store for Memory {
    fn supports_expiry(&self) -> bool {
        true
    }
    fn visit(&mut self, visitor: &mut Visitor<'_>) -> Result<()> {
        for (k, v) in self.0.lock().unwrap().iter().rev() {
            visitor(k, v)?;
        }
        Ok(())
    }
    fn read_rows(&mut self, keys: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
        let map = self.0.lock().unwrap();
        keys.iter()
            .map(|k| Ok([&[1u8][..], map.get(k).ok_or(BAD)?.as_slice()].concat()))
            .collect()
    }
    fn apply(&mut self, changes: &[Change]) -> Result<()> {
        let mut map = self.0.lock().unwrap();
        for (k, value) in changes {
            map.insert(k.clone(), value.clone().expect("no Valkey tombstones"));
        }
        Ok(())
    }
    fn expire(&mut self, keys: &[Vec<u8>], ttl: u32) -> Result<()> {
        assert_eq!(keys.len(), 3);
        assert_eq!(ttl, 10);
        Err(Error::Conflict("ambiguous response"))
    }
}
fn schema() -> Result<Connection> {
    let db = Connection::open_in_memory()?;
    db.execute_batch(include_str!("../../migrations/001.sql"))?;
    db.execute_batch(include_str!("../../migrations/002.sql"))?;
    db.execute_batch(include_str!("../../migrations/003.sql"))?;
    Ok(db)
}

#[test]
fn legacy_projection_roundtrip() -> Result<()> {
    let mut store = Memory::default();
    let db = schema()?;
    Projection::track(&db)?;
    db.execute("INSERT INTO storage VALUES(1,'owner')", [])?;
    let mut projection = Projection {
        store: Box::new(store.clone()),
        poisoned: false,
    };
    projection.persist(&db)?;
    let legacy = Journal::launch(db, Some(projection), false)?;
    let transfer = Transfer {
        id: [7; 16],
        route: "packages".into(),
        revision: u64::MAX,
        sender: "s".into(),
        source: "пакет.enc".into(),
        spool: "a".into(),
    };
    legacy.bind_route("packages", u64::MAX, [8; 32])?;
    legacy.claim(transfer.clone())?;
    legacy.captured_plan(transfer.id, [9; 32], u64::MAX, [3; 16], vec![0, 255, 1])?;
    drop(legacy);
    let native = Journal::open_remote("owner", false, Box::new(store.clone()))?;
    assert!(!native.timing().uses_sqlite());
    assert_eq!(native.transfer(transfer.id)?, transfer);
    assert_eq!(
        native.plan_for(transfer.id)?,
        Some(([3; 16], vec![0, 255, 1]))
    );
    native.published(transfer.id, [3; 16])?;
    drop(native);
    let mut db = schema()?;
    restore(&mut db, &mut store)?;
    assert_eq!(
        db.query_row("SELECT stage FROM transfers", [], |r| r.get::<_, String>(0))?,
        "PUBLISHED"
    );
    assert_eq!(
        db.query_row("SELECT confirmed FROM publications", [], |r| r
            .get::<_, i64>(0))?,
        1
    );
    Ok(())
}

#[test]
fn failed_native_expiry_stops_owner_without_tombstones() -> Result<()> {
    let store = Memory::default();
    let j = Journal::open_remote("owner", true, Box::new(store.clone()))?;
    let d = crate::Delivery {
        route: "r".into(),
        sender: "s".into(),
        transfer_id: [1; 16],
        recipient: "a".into(),
        publication_id: [2; 16],
        revision: 1,
        path: "x".into(),
        manifest: franzfer_core::protocol::Manifest {
            name: "x".into(),
            size: 1,
            sha256: [5; 32],
            business_id: None,
        },
    };
    j.ready_with_intent(d.clone(), "out".into(), 1)?;
    j.mark_moved_batch(vec![d.clone()], 2)?;
    // Two receipt rows plus the inbox row.
    for e in j.outbox()? {
        if let franzfer_core::protocol::Body::Receipt { event_id, .. } = e.body {
            j.ack(event_id)?;
        }
    }
    let before = store.0.lock().unwrap().clone();
    let p = HistoryPolicy {
        recipient: true,
        archived: false,
        recipients: 0,
        cutoff_ms: 3,
        keep: 0,
        ttl_secs: Some(10),
    };
    assert!(matches!(
        j.retire_history(p),
        Err(Error::Conflict("ambiguous response"))
    ));
    assert!(matches!(j.known_delivery(d), Err(Error::Stopped)));
    assert_eq!(*store.0.lock().unwrap(), before);
    Ok(())
}
