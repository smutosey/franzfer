//! Durable KV records with a disposable relational projection.
//! A writer acknowledges a command only after its complete delta is durable.
mod fjall_store;
pub(crate) mod scratch;
mod valkey;
pub(crate) const MAX_HISTORY_ROWS: usize = valkey::MAX_CHANGES;
pub use valkey::{ValkeyDiscovery, validate_valkey_address};

use crate::{Error, Journal, Result};
use rusqlite::{
    Connection, params_from_iter,
    types::{Value, ValueRef},
};
use std::path::Path;

pub enum Backend<'a> {
    Fjall(&'a Path),
    ValkeyDiscovery(ValkeyDiscovery<'a>),
    Valkey {
        address: &'a str,
        password: Option<&'a str>,
        namespace: &'a str,
        aof: bool,
    },
    #[cfg(feature = "valkey-tls")]
    ValkeyTls {
        address: &'a str,
        password: Option<&'a str>,
        namespace: &'a str,
        aof: bool,
        ca: &'a Path,
    },
    Offsets,
}

type Change = (Vec<u8>, Option<Vec<u8>>);
type Visitor<'a> = dyn FnMut(&[u8], &[u8]) -> Result<()> + 'a;
pub(crate) trait Store: Send {
    fn needs_rediscovery(&self) -> bool {
        false
    }
    fn read_rows(&mut self, _keys: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
        Err(Error::Conflict("unsupported remote read"))
    }
    fn supports_expiry(&self) -> bool {
        false
    }
    fn expire(&mut self, _keys: &[Vec<u8>], _ttl: u32) -> Result<()> {
        Err(Error::Conflict("history expiry requires Valkey"))
    }
    fn visit(&mut self, visitor: &mut Visitor<'_>) -> Result<()>;
    #[cfg(test)]
    fn load(&mut self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut rows = Vec::new();
        self.visit(&mut |k, v| {
            rows.push((k.to_vec(), v.to_vec()));
            Ok(())
        })?;
        rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(rows)
    }
    fn apply(&mut self, changes: &[Change]) -> Result<()>;
}

pub(crate) struct Projection {
    store: Box<dyn Store>,
    poisoned: bool,
}

// Fixed format 1 / schema 3. Never interpolate an identifier supplied by a store.
const TABLES: &[&str] = &[
    "storage",
    "routes",
    "transfers",
    "publications",
    "uploads",
    "upload_parts",
    "assemblies",
    "inbox",
    "positions",
    "outbox",
    "receipts",
    "incidents",
    "audit",
    "replays",
    "received_events",
];
const BAD: Error = Error::Conflict("invalid v1 journal record");

pub(crate) fn key(table: usize, id: i64) -> Vec<u8> {
    let mut k = vec![1, table as u8];
    k.extend(id.to_be_bytes());
    k
}

fn encode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Vec<u8>> {
    let mut bytes = vec![];
    for i in 0..row.as_ref().column_count() {
        let v = row.get_ref(i)?;
        match v {
            ValueRef::Null => bytes.push(0),
            ValueRef::Integer(n) => {
                bytes.push(1);
                bytes.extend(n.to_be_bytes());
            }
            ValueRef::Text(s) | ValueRef::Blob(s) => {
                bytes.push(if matches!(v, ValueRef::Text(_)) { 2 } else { 3 });
                bytes.extend((s.len() as u64).to_be_bytes());
                bytes.extend(s);
            }
            ValueRef::Real(_) => return Err(rusqlite::Error::InvalidQuery),
        }
    }
    Ok(bytes)
}

fn decode(data: &[u8]) -> Result<Vec<Value>> {
    use crate::remote::record::V;
    Ok(crate::remote::record::decode(data)?
        .into_iter()
        .map(|value| match value {
            V::Null => Value::Null,
            V::Int(n) => Value::Integer(n),
            V::Text(s) => Value::Text(s),
            V::Blob(b) => Value::Blob(b),
        })
        .collect())
}

fn restore(db: &mut Connection, store: &mut dyn Store) -> Result<()> {
    db.execute_batch("PRAGMA foreign_keys=OFF")?;
    let tx = db.transaction()?;
    let mut statements = Vec::new();
    for table in TABLES {
        let schema = tx.prepare(&format!("SELECT * FROM {table} LIMIT 0"))?;
        let fields: Vec<String> = schema
            .column_names()
            .map(|name| format!("\"{name}\""))
            .collect();
        let cols = fields.join(",");
        let placeholders = vec!["?"; fields.len() + 1].join(",");
        statements.push(tx.prepare(&format!(
            "INSERT INTO {table}(rowid,{cols}) VALUES({placeholders})"
        ))?);
    }
    // Store iteration order is immaterial. rowid preserves journal order and
    // foreign keys are checked once all rows and namespace metadata validate.
    store.visit(&mut |key, bytes| {
        if key.len() != 10 || key[0] != 1 {
            return Err(BAD);
        }
        let table = TABLES.get(key[1] as usize).ok_or(BAD)?;
        let rowid = i64::from_be_bytes(key[2..].try_into().map_err(|_| BAD)?);
        if rowid < 1 {
            return Err(BAD);
        }
        let mut values = decode(bytes)?;
        // INTEGER PRIMARY KEY aliases the rowid in these tables.
        if matches!(*table, "storage" | "inbox" | "incidents" | "audit")
            && values.first() != Some(&Value::Integer(rowid))
        {
            return Err(BAD);
        }
        let insert = &mut statements[key[1] as usize];
        if insert.parameter_count() != values.len() + 1 {
            return Err(BAD);
        }
        values.insert(0, Value::Integer(rowid));
        insert.execute(params_from_iter(values))?;
        Ok(())
    })?;
    drop(statements);
    tx.commit()?;
    db.execute_batch("PRAGMA foreign_keys=ON")?;
    if db.prepare("PRAGMA foreign_key_check")?.exists([])?
        || db.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))? != "ok"
    {
        return Err(BAD);
    }
    Ok(())
}

impl Projection {
    fn track(db: &Connection) -> Result<()> {
        db.execute_batch(
            "CREATE TEMP TABLE dirty(t INTEGER, id INTEGER, removed INTEGER NOT NULL)",
        )?;
        for (i, table) in TABLES.iter().enumerate() {
            for (event, which) in [("INSERT", "new"), ("UPDATE", "new"), ("DELETE", "old")] {
                let removed = u8::from(event == "DELETE");
                db.execute_batch(&format!(
                    "CREATE TEMP TRIGGER track_{i}_{event} AFTER {event} ON main.{table}
                     BEGIN INSERT INTO dirty VALUES({i},{which}.rowid,{removed}); END;"
                ))?;
            }
        }
        Ok(())
    }

    pub(crate) fn available(&self) -> bool {
        !self.poisoned
    }

    pub(crate) fn persist(&mut self, db: &Connection) -> Result<()> {
        if !self.available() {
            return Err(Error::Stopped);
        }
        // Any ambiguous I/O failure invalidates this projection until reopened.
        self.poisoned = true;
        let mut changes = Vec::new();
        let mut q = db.prepare_cached("SELECT DISTINCT t,id FROM dirty")?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let i = usize::try_from(r.get::<_, i64>(0)?).map_err(|_| BAD)?;
            let id: i64 = r.get(1)?;
            let table = TABLES.get(i).ok_or(BAD)?;
            let mut select = db.prepare_cached(&format!("SELECT * FROM {table} WHERE rowid=?1"))?;
            let value = select.query([id])?.next()?.map(encode).transpose()?;
            changes.push((key(i, id), value));
        }
        drop(rows);
        if !changes.is_empty() {
            self.store.apply(&changes)?;
            db.execute("DELETE FROM dirty", [])?;
        }
        self.poisoned = false;
        Ok(())
    }
}

impl Journal {
    pub fn alternative(id: &str, create: bool, backend: Backend<'_>) -> Result<Self> {
        Self::project(id, create, backend, None)
    }

    /// Rebuild exclusively from the backend. The private parent must be
    /// reserved for this owner and validated by the caller before entry.
    pub fn alternative_on_disk(
        id: &str,
        create: bool,
        backend: Backend<'_>,
        parent: &Path,
        mib: u32,
        reserve: u64,
    ) -> Result<Self> {
        if !matches!(backend, Backend::Offsets | Backend::Fjall(_)) {
            return Err(Error::Conflict("disk projection requires Fjall or offsets"));
        }
        Self::project(id, create, backend, Some((parent, mib, reserve)))
    }

    fn project(
        id: &str,
        create: bool,
        backend: Backend<'_>,
        scratch: Option<(&Path, u32, u64)>,
    ) -> Result<Self> {
        if id.trim().is_empty() {
            return Err(Error::Conflict("empty storage ID"));
        }
        let store = match backend {
            Backend::Fjall(path) => Some(fjall_store::open(path, create)?),
            Backend::ValkeyDiscovery(options) => {
                return Self::open_remote(id, create, options.open(create)?);
            }
            Backend::Valkey {
                address,
                password,
                namespace,
                aof,
            } => {
                return Self::open_remote(
                    id,
                    create,
                    valkey::open(address, password, namespace, create, aof)?,
                );
            }
            #[cfg(feature = "valkey-tls")]
            Backend::ValkeyTls {
                address,
                password,
                namespace,
                aof,
                ca,
            } => {
                return Self::open_remote(
                    id,
                    create,
                    valkey::open_tls(address, password, namespace, create, aof, ca)?,
                );
            }
            Backend::Offsets => None,
        };
        let file = scratch
            .map(|(parent, mib, reserve)| scratch::FileGuard::create(parent, id, mib, reserve))
            .transpose()?;
        let mut db = if let Some(file) = &file {
            file.connect()?
        } else {
            Connection::open_in_memory()?
        };
        db.execute_batch("PRAGMA temp_store=MEMORY; PRAGMA foreign_keys=ON;")?;
        db.execute_batch(include_str!("../../migrations/001.sql"))?;
        db.execute_batch(include_str!("../../migrations/002.sql"))?;
        db.execute_batch(include_str!("../../migrations/003.sql"))?;
        let backend = if let Some(mut store) = store {
            if !create {
                restore(&mut db, store.as_mut())?;
                let saved: String =
                    db.query_row("SELECT id FROM storage WHERE singleton=1", [], |r| r.get(0))?;
                if saved != id {
                    return Err(Error::Conflict("wrong storage ID"));
                }
            } else {
                store.visit(&mut |_, _| Err(Error::Conflict("existing state")))?;
            }
            Projection::track(&db)?;
            let mut projection = Projection {
                store,
                poisoned: false,
            };
            if create {
                db.execute("INSERT INTO storage VALUES(1,?1)", [id])?;
                projection.persist(&db)?;
            }
            Some(projection)
        } else {
            db.execute("INSERT INTO storage VALUES(1,?1)", [id])?;
            None
        };
        let offsets_only = backend.is_none();
        let mut journal = Self::launch(db, backend, offsets_only)?;
        journal.scratch = file;
        Ok(journal)
    }
}

#[cfg(test)]
mod compatibility;
