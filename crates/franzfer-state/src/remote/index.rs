//! Derived lookup keys only. Keep plans, manifests, paths, receipt bodies
//! and other values in Valkey. Rebuild indexes in one streaming pass at open.
use super::*;
use std::collections::{BTreeSet, HashMap};

type Columns = &'static [usize];
struct Index {
    cols: Columns,
    unique: bool,
    rows: HashMap<Row, Ids>,
}

// Most lookups are unique. Avoid allocating a tree per transfer or event.
enum Ids {
    One(i64),
    Many(BTreeSet<i64>),
}
impl Ids {
    fn list(&self) -> Vec<i64> {
        match self {
            Self::One(id) => vec![*id],
            Self::Many(ids) => ids.iter().copied().collect(),
        }
    }
    fn add(&mut self, id: i64) {
        match self {
            Self::One(old) => *self = Self::Many(BTreeSet::from([*old, id])),
            Self::Many(ids) => {
                ids.insert(id);
            }
        }
    }
    fn remove(&mut self, id: i64) -> bool {
        match self {
            Self::One(old) => *old == id,
            Self::Many(ids) => {
                ids.remove(&id);
                ids.is_empty()
            }
        }
    }
}

pub(super) struct Table {
    pub(super) ids: BTreeSet<i64>,
    indexes: Vec<Index>,
}

impl Table {
    pub(super) fn new(t: usize) -> Self {
        let defs: &[(Columns, bool)] = match t {
            STORAGE => &[],
            ROUTES => &[(&[0, 1], true)],
            TRANSFERS => &[
                (&[0], true),
                (&[5], true),
                (&[1, 3, 4], true),
                (&[8], false),
            ],
            PUBLICATIONS => &[(&[0], true), (&[1], false), (&[1, 2], true)],
            UPLOADS => &[(&[0], true)],
            UPLOAD_PARTS => &[(&[0, 1], true)],
            ASSEMBLIES => &[(&[0, 1, 2], true), (&[1], false)],
            INBOX => &[(&[1, 2, 3, 4], true), (&[5, 4], true), (&[12], false)],
            POSITIONS => &[(&[0, 1, 2, 3], true)],
            OUTBOX => &[
                (&[0], true),
                (&[1], false),
                (&[2], false),
                (&[1, 4], true),
                (&[6], false),
            ],
            RECEIPTS => &[(&[0], true), (&[1, 2], true)],
            INCIDENTS => &[(&[1], false)],
            AUDIT => &[(&[1], false), (&[2], false)],
            REPLAYS => &[(&[0], true), (&[1], false)],
            RECEIVED_EVENTS => &[
                (&[0], true),
                (&[2], false),
                (&[2, 3], false),
                (&[2, 3, 7], true),
            ],
            _ => unreachable!(),
        };
        Self {
            ids: BTreeSet::new(),
            indexes: defs
                .iter()
                .map(|&(cols, unique)| Index {
                    cols,
                    unique,
                    rows: HashMap::new(),
                })
                .collect(),
        }
    }

    pub(super) fn lookup(&self, cols: &[usize], vals: &[V]) -> Vec<i64> {
        self.indexes
            .iter()
            .find(|i| i.cols == cols)
            .expect("undeclared Valkey index")
            .rows
            .get(vals)
            .map(Ids::list)
            .unwrap_or_default()
    }

    // Validate all constraints before changing any lookup.
    pub(super) fn replace(&mut self, id: i64, old: Option<&Row>, new: Option<&Row>) -> Result<()> {
        if self.ids.contains(&id) != old.is_some() {
            return Err(BAD);
        }
        let mut delta = vec![];
        for index in &mut self.indexes {
            let key = |row: &Row| {
                if index.cols == [1, 3, 4] && row[8] != V::from("CLAIM_INTENT") {
                    return None;
                }
                if index.cols == [1, 4] && row[1] == V::Null {
                    return None;
                }
                Some(index.cols.iter().map(|i| row[*i].clone()).collect::<Row>())
            };
            let before = old.and_then(key);
            let after = new.and_then(key);
            if before == after {
                continue;
            }
            if index.unique && after.as_ref().is_some_and(|k| index.rows.contains_key(k)) {
                return Err(Error::Conflict("duplicate Valkey journal key"));
            }
            delta.push((index, before, after));
        }
        for (index, before, after) in delta {
            if let Some(key) = before
                && index.rows.get_mut(&key).is_some_and(|ids| ids.remove(id))
            {
                index.rows.remove(&key);
            }
            if let Some(key) = after {
                index
                    .rows
                    .entry(key)
                    .and_modify(|ids| ids.add(id))
                    .or_insert(Ids::One(id));
            }
        }
        if new.is_some() {
            self.ids.insert(id);
        } else {
            self.ids.remove(&id);
        }
        Ok(())
    }
}

pub(super) fn reference(t: usize, r: &Row) -> Option<(usize, V)> {
    let (parent, col) = match t {
        PUBLICATIONS | REPLAYS => (TRANSFERS, 1),
        RECEIVED_EVENTS => (TRANSFERS, 2),
        UPLOADS => (PUBLICATIONS, 0),
        UPLOAD_PARTS => (UPLOADS, 0),
        OUTBOX if r[1] != V::Null => (INBOX, 1),
        _ => return None,
    };
    Some((parent, r[col].clone()))
}
