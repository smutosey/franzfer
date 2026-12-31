//! Offline comparison of two indexes updated in one durable transaction.
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use rusqlite::{Connection, params};
use std::time::Instant;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const STATE: TableDefinition<u64, &[u8]> = TableDefinition::new("state");
const EVENTS: TableDefinition<u64, &[u8]> = TableDefinition::new("events");
const N: u64 = 128;

fn sqlite(batch: usize) -> Result<u128> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("probe");
    let mut db = Connection::open(&path)?;
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
    CREATE TABLE state(id INTEGER PRIMARY KEY, payload BLOB NOT NULL);
    CREATE TABLE events(id INTEGER PRIMARY KEY, payload BLOB NOT NULL);",
    )?;
    assert_eq!(
        db.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?,
        2
    );
    assert_eq!(
        db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))?,
        "wal"
    );
    let start = Instant::now();
    for first in (0..N).step_by(batch) {
        let tx = db.transaction()?;
        {
            let mut s = tx.prepare_cached("INSERT INTO state VALUES(?,?)")?;
            let mut e = tx.prepare_cached("INSERT INTO events VALUES(?,?)")?;
            for i in first..first + batch as u64 {
                s.execute(params![i as i64, &[i as u8; 256][..]])?;
                e.execute(params![i as i64, &[i as u8; 128][..]])?;
            }
        }
        tx.commit()?;
    }
    let elapsed = start.elapsed().as_nanos();
    drop(db);
    let db = Connection::open(&path)?;
    let mut q = db.prepare(
        "SELECT state.payload,events.payload FROM state JOIN events USING(id) WHERE id=?",
    )?;
    for i in 0..N {
        let (s, e): (Vec<u8>, Vec<u8>) = q.query_row([i as i64], |r| Ok((r.get(0)?, r.get(1)?)))?;
        assert_eq!(s, [i as u8; 256]);
        assert_eq!(e, [i as u8; 128]);
    }
    Ok(elapsed)
}

fn tree(batch: usize) -> Result<u128> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("probe");
    let db = Database::create(&path)?;
    let init = db.begin_write()?;
    init.open_table(STATE)?;
    init.open_table(EVENTS)?;
    init.commit()?;
    let start = Instant::now();
    for first in (0..N).step_by(batch) {
        let mut tx = db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        {
            let mut s = tx.open_table(STATE)?;
            let mut e = tx.open_table(EVENTS)?;
            for i in first..first + batch as u64 {
                assert!(s.insert(i, &[i as u8; 256][..])?.is_none());
                assert!(e.insert(i, &[i as u8; 128][..])?.is_none());
            }
        }
        tx.commit()?;
    }
    let elapsed = start.elapsed().as_nanos();
    drop(db);
    let db = Database::open(&path)?;
    let tx = db.begin_read()?;
    let s = tx.open_table(STATE)?;
    let e = tx.open_table(EVENTS)?;
    for i in 0..N {
        assert_eq!(s.get(i)?.unwrap().value(), [i as u8; 256]);
        assert_eq!(e.get(i)?.unwrap().value(), [i as u8; 128]);
    }
    Ok(elapsed)
}

fn fjall_batch(batch: usize) -> Result<u128> {
    use fjall::{Database, KeyspaceCreateOptions, PersistMode};
    let dir = tempfile::tempdir()?;
    let db = Database::builder(dir.path()).open()?;
    let s = db.keyspace("state", KeyspaceCreateOptions::default)?;
    let e = db.keyspace("events", KeyspaceCreateOptions::default)?;
    db.persist(PersistMode::SyncAll)?;
    let start = Instant::now();
    for first in (0..N).step_by(batch) {
        let mut tx = db.batch().durability(Some(PersistMode::SyncAll));
        for i in first..first + batch as u64 {
            tx.insert(&s, i.to_be_bytes(), [i as u8; 256].as_slice());
            tx.insert(&e, i.to_be_bytes(), [i as u8; 128].as_slice());
        }
        tx.commit()?;
    }
    let elapsed = start.elapsed().as_nanos();
    drop((s, e, db));
    let db = Database::builder(dir.path()).open()?;
    let s = db.keyspace("state", KeyspaceCreateOptions::default)?;
    let e = db.keyspace("events", KeyspaceCreateOptions::default)?;
    for i in 0..N {
        assert_eq!(&*s.get(i.to_be_bytes())?.unwrap(), &[i as u8; 256]);
        assert_eq!(&*e.get(i.to_be_bytes())?.unwrap(), &[i as u8; 128]);
    }
    Ok(elapsed)
}

fn lmdb_batch(batch: usize) -> Result<u128> {
    use heed::{CommitOrAbort, Env, EnvOpenOptions, types::Bytes};
    let dir = tempfile::tempdir()?;
    // SAFETY: private temporary directory, one owner, no external mapping changes.
    let open = || unsafe {
        EnvOpenOptions::new()
            .map_size(32 * 1024 * 1024)
            .max_dbs(2)
            .open(dir.path())
    };
    let table = |env: &Env, name: &str| -> Result<heed::Database<Bytes, Bytes>> {
        Ok(env
            .create_databases_and_commit(env.write_txn()?, |op, tx| -> Result<_> {
                Ok(CommitOrAbort::<_, ()>::Commit(
                    op.create_database::<Bytes, Bytes>(tx, Some(name))?,
                ))
            })?
            .unwrap_commit())
    };
    let env = open()?;
    let s = table(&env, "state")?;
    let e = table(&env, "events")?;
    let start = Instant::now();
    for first in (0..N).step_by(batch) {
        let mut tx = env.write_txn()?;
        for i in first..first + batch as u64 {
            s.put(&mut tx, &i.to_be_bytes(), &[i as u8; 256])?;
            e.put(&mut tx, &i.to_be_bytes(), &[i as u8; 128])?;
        }
        tx.commit()?;
    }
    let elapsed = start.elapsed().as_nanos();
    drop(env);
    let env = open()?;
    let s = table(&env, "state")?;
    let e = table(&env, "events")?;
    let tx = env.read_txn()?;
    for i in 0..N {
        assert_eq!(s.get(&tx, &i.to_be_bytes())?.unwrap(), &[i as u8; 256]);
        assert_eq!(e.get(&tx, &i.to_be_bytes())?.unwrap(), &[i as u8; 128]);
    }
    Ok(elapsed)
}

fn main() -> Result<()> {
    eprintln!("SQLite {}", rusqlite::version());
    println!("round,engine,records,batch,elapsed_ns");
    let mut batches = [1, 16, 32, 64];
    if std::env::args().nth(1).as_deref() == Some("--extended") {
        type Probe = fn(usize) -> Result<u128>;
        let tests: [(&str, Probe); 4] = [
            ("sqlite", sqlite),
            ("redb", tree),
            ("lmdb", lmdb_batch),
            ("fjall", fjall_batch),
        ];
        for round in 0..8 {
            for batch in batches {
                for step in 0..4 {
                    let idx = if round < 4 {
                        (round + step) % 4
                    } else {
                        (round + 4 - step) % 4
                    };
                    let (name, test) = tests[idx];
                    println!("{},{name},{N},{batch},{}", round + 1, test(batch)?);
                }
            }
            batches.rotate_left(1);
        }
        return Ok(());
    }
    for round in 1..=6 {
        for batch in batches {
            for i in 0..2 {
                let (engine, ns) = if (i + round) % 2 == 0 {
                    ("sqlite", sqlite(batch)?)
                } else {
                    ("redb", tree(batch)?)
                };
                println!("{round},{engine},{N},{batch},{ns}");
            }
        }
        batches.rotate_left(1);
    }
    Ok(())
}
