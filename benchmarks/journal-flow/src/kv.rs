//! Deliberately narrow prototypes for a single writer, unique input keys,
//! empty initial state and two successful transitions. No replay or pruning.
use super::{DELIVERED_MS, READY_MS, Result, Row, Step, Times, measure};
use franzfer_core::{new_id, protocol::Stage};
use redb::{Durability, ReadableDatabase, ReadableTable, TableDefinition};
use std::collections::HashSet;

const INBOX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("inbox");
const OUTBOX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("outbox");

fn text(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&(value.len() as u64).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

pub(super) fn identity((d, _): &Row) -> Vec<u8> {
    let mut key = Vec::new();
    text(&mut key, &d.route);
    text(&mut key, &d.sender);
    key.extend_from_slice(&d.transfer_id);
    text(&mut key, &d.recipient);
    key
}

fn sequence(step: Step) -> u64 {
    match step {
        Step::Intent => 1,
        Step::Delivered => 2,
    }
}

pub(super) fn state((d, output): &Row, step: Step) -> Vec<u8> {
    let mut value = Vec::new();
    value.extend_from_slice(&d.publication_id);
    value.extend_from_slice(&d.revision.to_be_bytes());
    text(&mut value, &d.manifest.name);
    value.extend_from_slice(&d.manifest.size.to_be_bytes());
    value.extend_from_slice(&d.manifest.sha256);
    assert!(d.manifest.business_id.is_none());
    text(&mut value, &d.path);
    text(&mut value, output);
    text(
        &mut value,
        match step {
            Step::Intent => "OUTPUT_INTENT",
            Step::Delivered => "DELIVERED",
        },
    );
    value.extend_from_slice(&sequence(step).to_be_bytes());
    value
}

pub(super) fn event_key(key: &[u8], step: Step) -> Vec<u8> {
    let mut bytes = key.to_vec();
    bytes.extend_from_slice(&sequence(step).to_be_bytes());
    bytes
}

pub(super) fn event((d, _): &Row, step: Step, id: [u8; 16]) -> Vec<u8> {
    let (stage, ms) = match step {
        Step::Intent => (Stage::Ready, READY_MS),
        Step::Delivered => (Stage::Delivered, DELIVERED_MS),
    };
    let mut value = id.to_vec();
    value.extend_from_slice(&d.publication_id);
    value.extend_from_slice(&(stage as i32).to_be_bytes());
    value.extend_from_slice(&ms.to_be_bytes());
    value.push(0); // ack
    value
}

pub(super) fn check_previous(row: &Row, step: Step, previous: Option<&[u8]>) {
    match step {
        Step::Intent => assert!(previous.is_none()),
        Step::Delivered => assert_eq!(previous.unwrap(), state(row, Step::Intent)),
    }
}

pub(super) fn verify(
    rows: &[Row],
    mut load: impl FnMut(bool, &[u8]) -> Result<Vec<u8>>,
) -> Result<()> {
    let mut ids = HashSet::new();
    for row in rows {
        let key = identity(row);
        assert_eq!(load(false, &key)?, state(row, Step::Delivered));
        for step in [Step::Intent, Step::Delivered] {
            let value = load(true, &event_key(&key, step))?;
            let id: [u8; 16] = value[..16].try_into()?;
            assert!(ids.insert(id));
            assert_eq!(value, event(row, step, id));
        }
    }
    Ok(())
}

pub(super) fn redb_flow(rows: &[Row], width: usize) -> Result<Times> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal.redb");
    let db = redb::Database::create(&path)?;
    let init = db.begin_write()?;
    init.open_table(INBOX)?;
    init.open_table(OUTBOX)?;
    init.commit()?;
    let times = measure(rows, width, |batch, step| {
        let mut tx = db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        {
            let mut inbox = tx.open_table(INBOX)?;
            let mut outbox = tx.open_table(OUTBOX)?;
            for row in batch {
                let key = identity(row);
                {
                    let old = inbox.get(key.as_slice())?;
                    check_previous(row, step, old.as_ref().map(|v| v.value()));
                }
                inbox.insert(key.as_slice(), state(row, step).as_slice())?;
                let id = event_key(&key, step);
                let value = event(row, step, new_id());
                assert!(outbox.insert(id.as_slice(), value.as_slice())?.is_none());
            }
        }
        tx.commit()?;
        Ok(())
    })?;
    drop(db);
    let db = redb::Database::open(&path)?;
    let tx = db.begin_read()?;
    let inbox = tx.open_table(INBOX)?;
    let outbox = tx.open_table(OUTBOX)?;
    verify(rows, |receipt, key| {
        let table = if receipt { &outbox } else { &inbox };
        Ok(table.get(key)?.unwrap().value().to_vec())
    })?;
    Ok(times)
}

pub(super) fn fjall_flow(rows: &[Row], width: usize) -> Result<Times> {
    use fjall::{Database, KeyspaceCreateOptions, PersistMode};
    let dir = tempfile::tempdir()?;
    let db = Database::builder(dir.path()).open()?;
    let inbox = db.keyspace("inbox", KeyspaceCreateOptions::default)?;
    let outbox = db.keyspace("outbox", KeyspaceCreateOptions::default)?;
    db.persist(PersistMode::SyncAll)?;
    let times = measure(rows, width, |batch, step| {
        let mut tx = db.batch().durability(Some(PersistMode::SyncAll));
        for row in batch {
            let key = identity(row);
            // Safe only here: this benchmark has one owner and no duplicate
            // keys within the group. Reads do not see its pending writes.
            let old = inbox.get(key.as_slice())?;
            check_previous(row, step, old.as_deref());
            let id = event_key(&key, step);
            assert!(outbox.get(id.as_slice())?.is_none());
            tx.insert(&inbox, key.as_slice(), state(row, step).as_slice());
            tx.insert(
                &outbox,
                id.as_slice(),
                event(row, step, new_id()).as_slice(),
            );
        }
        tx.commit()?;
        Ok(())
    })?;
    drop((inbox, outbox, db));
    let db = Database::builder(dir.path()).open()?;
    let inbox = db.keyspace("inbox", KeyspaceCreateOptions::default)?;
    let outbox = db.keyspace("outbox", KeyspaceCreateOptions::default)?;
    verify(rows, |receipt, key| {
        let table = if receipt { &outbox } else { &inbox };
        Ok(table.get(key)?.unwrap().to_vec())
    })?;
    Ok(times)
}
