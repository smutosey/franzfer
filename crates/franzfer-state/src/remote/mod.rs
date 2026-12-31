//! Native Valkey journal. Only derived lookup keys survive a transaction.
//! Writes use the same revision-checked atomic delta and WAITAOF as format v1.
pub(crate) mod history;
pub(crate) mod inbox;
mod index;
pub(crate) mod receipts;
pub(crate) mod record;
pub(crate) mod transfers;
use crate::{
    Error, Result,
    backend::{Store, key},
};
use index::Table;
use record::{Row, V};
use std::collections::{BTreeMap, BTreeSet, HashSet};

const STORAGE: usize = 0;
const ROUTES: usize = 1;
const TRANSFERS: usize = 2;
const PUBLICATIONS: usize = 3;
const UPLOADS: usize = 4;
const UPLOAD_PARTS: usize = 5;
const ASSEMBLIES: usize = 6;
const INBOX: usize = 7;
const POSITIONS: usize = 8;
const OUTBOX: usize = 9;
const RECEIPTS: usize = 10;
const INCIDENTS: usize = 11;
const AUDIT: usize = 12;
const REPLAYS: usize = 13;
const RECEIVED_EVENTS: usize = 14;
const BAD: Error = Error::Conflict("invalid v1 journal record");
type Key = (usize, i64);

pub(crate) struct Engine {
    store: Box<dyn Store>,
    tables: [Table; 15],
    ages: history::Ages,
    failed: bool,
}

impl Engine {
    pub(crate) fn open(id: &str, create: bool, mut store: Box<dyn Store>) -> Result<Self> {
        let mut tables = std::array::from_fn::<_, 15, _>(Table::new);
        let mut refs = HashSet::new();
        let mut ages = history::Ages::default();
        let mut owner = false;
        store.visit(&mut |k, data| {
            if create || k.len() != 10 || k[0] != 1 {
                return Err(BAD);
            }
            let t = k[1] as usize;
            let n = i64::from_be_bytes(k[2..].try_into().map_err(|_| BAD)?);
            let row = record::decode(data)?;
            record::validate(t, n, &row)?;
            if t == STORAGE {
                if row[1].text()? != id {
                    return Err(Error::Conflict("wrong storage ID"));
                }
                owner = true;
            }
            if let Some(parent) = index::reference(t, &row) {
                refs.insert(parent);
            }
            tables[t].replace(n, None, Some(&row))?;
            ages.observe(t, &row)?;
            Ok(())
        })?;
        if create {
            let row = vec![1.into(), id.into()];
            tables[STORAGE].replace(1, None, Some(&row))?;
            store.apply(&[(key(STORAGE, 1), Some(record::encode(&row)))])?;
        } else if !owner {
            return Err(BAD);
        }
        let engine = Self {
            store,
            tables,
            ages,
            failed: false,
        };
        for (t, v) in refs {
            engine.check_parent(t, v)?;
        }
        Ok(engine)
    }
    fn check_parent(&self, t: usize, v: V) -> Result<()> {
        let exists = if t == INBOX {
            self.tables[t].ids.contains(&v.int()?)
        } else {
            !self.tables[t].lookup(&[0], &[v]).is_empty()
        };
        if !exists {
            return Err(BAD);
        }
        Ok(())
    }

    pub(crate) fn run<T, S>(
        &mut self,
        f: impl FnOnce(&mut Tx<'_>) -> Result<T>,
        span: impl FnOnce() -> S,
    ) -> (Result<T>, bool) {
        if self.failed || !self.store.supports_expiry() {
            return (Err(Error::Stopped), false);
        }
        let mut tx = Tx {
            engine: self,
            rows: BTreeMap::new(),
            undo: Vec::new(),
            dirty: BTreeSet::new(),
            expiry: None,
        };
        let result = f(&mut tx);
        let changed = !tx.dirty.is_empty() || tx.expiry.is_some();
        let result = result.and_then(|out| {
            let _guard = span();
            tx.commit()?;
            Ok(out)
        });
        if result.is_err() && tx.rollback().is_err() {
            tx.engine.failed = true;
        }
        // A new primary requires a full index rebuild. Never replay a command
        // that may have reached the previous primary.
        if tx.engine.store.needs_rediscovery() {
            return (Err(Error::Stopped), false);
        }
        let success = result.is_ok();
        (result, changed && success)
    }
}

// Shadow only touched rows. Local lookup changes are undone in reverse order
// on a rejected batch. Ambiguous writes require reopening from the server.
pub(crate) struct Tx<'a> {
    engine: &'a mut Engine,
    rows: BTreeMap<Key, Row>,
    undo: Vec<(Key, Option<Row>)>,
    dirty: BTreeSet<Key>,
    expiry: Option<(Vec<Key>, u32)>,
}
impl Tx<'_> {
    fn ids(&self, t: usize) -> Vec<i64> {
        self.engine.tables[t].ids.iter().copied().collect()
    }
    fn find(&self, t: usize, cols: &[usize], vals: &[V]) -> Vec<i64> {
        self.engine.tables[t].lookup(cols, vals)
    }
    fn one(&self, t: usize, cols: &[usize], vals: &[V]) -> Result<Option<i64>> {
        match self.find(t, cols, vals).as_slice() {
            [] => Ok(None),
            [id] => Ok(Some(*id)),
            _ => Err(BAD),
        }
    }
    fn prefetch(&mut self, t: usize, ids: &[i64]) -> Result<()> {
        let mut seen = HashSet::new();
        let missing: Vec<_> = ids
            .iter()
            .copied()
            .filter(|id| !self.rows.contains_key(&(t, *id)) && seen.insert(*id))
            .collect();
        for part in missing.chunks(256) {
            if part
                .iter()
                .any(|id| !self.engine.tables[t].ids.contains(id))
            {
                return Err(BAD);
            }
            let keys: Vec<_> = part.iter().map(|&id| key(t, id)).collect();
            let raw = self.engine.store.read_rows(&keys)?;
            if raw.len() != part.len() {
                return Err(BAD);
            }
            for (&id, bytes) in part.iter().zip(raw) {
                let row = record::decode(bytes.strip_prefix(&[1]).ok_or(BAD)?)?;
                record::validate(t, id, &row)?;
                self.rows.insert((t, id), row);
            }
        }
        Ok(())
    }
    fn get(&mut self, t: usize, id: i64) -> Result<Row> {
        if !self.rows.contains_key(&(t, id)) {
            self.prefetch(t, &[id])?;
        }
        self.rows.get(&(t, id)).cloned().ok_or(BAD)
    }
    fn insert(&mut self, t: usize, mut row: Row) -> Result<i64> {
        let id = self.engine.tables[t]
            .ids
            .last()
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(BAD)?;
        if matches!(t, INBOX | INCIDENTS | AUDIT) {
            *row.first_mut().ok_or(BAD)? = id.into();
        }
        self.replace(t, id, row)?;
        Ok(id)
    }
    fn put(&mut self, t: usize, id: i64, row: Row) -> Result<()> {
        self.prefetch(t, &[id])?;
        self.replace(t, id, row)
    }
    fn replace(&mut self, t: usize, id: i64, row: Row) -> Result<()> {
        record::validate(t, id, &row)?;
        let old = self.rows.get(&(t, id));
        if old == Some(&row) {
            return Ok(());
        }
        self.engine.tables[t].replace(id, old, Some(&row))?;
        self.undo.push(((t, id), self.rows.insert((t, id), row)));
        self.dirty.insert((t, id));
        Ok(())
    }
    fn rollback(&mut self) -> Result<()> {
        while let Some(((t, id), old)) = self.undo.pop() {
            let row = self.rows.remove(&(t, id)).ok_or(BAD)?;
            self.engine.tables[t].replace(id, Some(&row), old.as_ref())?;
            if let Some(old) = old {
                self.rows.insert((t, id), old);
            }
        }
        Ok(())
    }
    fn commit(&mut self) -> Result<()> {
        if let Some((group, ttl)) = self.expiry.take() {
            if !self.dirty.is_empty()
                || group.iter().any(|&(t, id)| {
                    !matches!(
                        t,
                        INBOX | OUTBOX | TRANSFERS | PUBLICATIONS | RECEIVED_EVENTS
                    ) || !self.rows.contains_key(&(t, id))
                })
            {
                return Err(BAD);
            }
            let keys: Vec<_> = group.iter().map(|&(t, id)| key(t, id)).collect();
            self.engine.failed = true;
            self.engine.store.expire(&keys, ttl)?;
            for (t, id) in group {
                let row = &self.rows[&(t, id)];
                self.engine.tables[t].replace(id, Some(row), None)?;
                self.engine.ages.remove(t, row);
            }
            self.engine.failed = false;
        } else if !self.dirty.is_empty() {
            let mut delta = Vec::with_capacity(self.dirty.len());
            for &(t, id) in &self.dirty {
                let row = &self.rows[&(t, id)];
                if let Some((parent, v)) = index::reference(t, row) {
                    self.engine.check_parent(parent, v)?;
                }
                delta.push((key(t, id), Some(record::encode(row))));
            }
            self.engine.failed = true;
            self.engine.store.apply(&delta)?;
            for &k in &self.dirty {
                self.engine.ages.observe(k.0, &self.rows[&k])?;
            }
            self.engine.failed = false;
        } else if self.rows.is_empty() {
            // Even index-only reads must reject stale or vanished ownership.
            self.engine.store.read_rows(&[])?;
        }
        Ok(())
    }
}
