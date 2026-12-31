//! Candidate ages are derived from events. Recheck all dependencies before
//! archiving a complete group with one revision-checked server operation.
use super::*;
use crate::{HistoryPolicy, backend::MAX_HISTORY_ROWS};
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct Ages {
    policy: Option<(bool, bool, usize)>,
    latest: HashMap<V, u64>,
    due: BTreeSet<(u64, V)>,
}
impl Ages {
    pub(super) fn observe(&mut self, t: usize, row: &Row) -> Result<()> {
        let (owner, time) = match t {
            RECEIVED_EVENTS => (&row[2], row[5].num()?.max(row[6].num()?)),
            OUTBOX if row[1] != V::Null => (&row[1], row[5].num()?),
            INBOX | TRANSFERS => (&row[0], 0),
            PUBLICATIONS => (&row[1], 0),
            _ => return Ok(()),
        };
        let latest = self.latest.entry(owner.clone()).or_default();
        self.due.remove(&(*latest, owner.clone()));
        *latest = (*latest).max(time);
        self.due.insert((*latest, owner.clone()));
        Ok(())
    }
    pub(super) fn remove(&mut self, t: usize, row: &Row) {
        if matches!(t, TRANSFERS | INBOX)
            && let Some(n) = self.latest.remove(&row[0])
        {
            self.due.remove(&(n, row[0].clone()));
        }
    }
}

fn protected(tx: &Tx<'_>, v: &V) -> bool {
    !tx.find(INCIDENTS, &[1], std::slice::from_ref(v)).is_empty()
}

fn received(tx: &mut Tx<'_>, id: i64, p: HistoryPolicy) -> Result<Option<Vec<Key>>> {
    let r = tx.get(INBOX, id)?;
    let stage = if p.archived { "ARCHIVED" } else { "DELIVERED" };
    if r[12].text()? != stage
        || !r[11].text()?.is_empty()
        || r[13] == V::Null
        || protected(tx, &r[3])
        || protected(tx, &r[5])
        || !tx.find(ASSEMBLIES, &[1], &r[5..6]).is_empty()
        || !tx.find(AUDIT, &[1], &r[3..4]).is_empty()
    {
        return Ok(None);
    }
    let ids = tx.find(OUTBOX, &[1], &r[..1]);
    if ids.len() >= MAX_HISTORY_ROWS {
        return Ok(None);
    }
    tx.prefetch(OUTBOX, &ids)?;
    let mut keys = vec![(INBOX, id)];
    let mut last = false;
    for event in ids {
        let e = tx.get(OUTBOX, event)?;
        let s = e[3].text()?;
        if e[6].int()? != 1
            || e[2] != r[5]
            || protected(tx, &e[0])
            || !(s == "READY" || s == "DELIVERED" || s == stage)
            || e[4].num()? == 0
            || e[4] > r[14]
            || e[5].num()? >= p.cutoff_ms
        {
            return Ok(None);
        }
        last |= e[4] == r[14] && s == stage;
        keys.push((OUTBOX, event));
    }
    Ok(last.then_some(keys))
}

fn sent(tx: &mut Tx<'_>, id: i64, p: HistoryPolicy) -> Result<Option<Vec<Key>>> {
    let tr = tx.get(TRANSFERS, id)?;
    let owner = &tr[..1];
    if tr[8].text()? != "PUBLISHED"
        || protected(tx, &tr[0])
        || !tx.find(REPLAYS, &[1], owner).is_empty()
        || !tx.find(AUDIT, &[1], owner).is_empty()
        || tx.find(PUBLICATIONS, &[1], owner).len() != 1
    {
        return Ok(None);
    }
    let Some(pid) = tx.one(PUBLICATIONS, &[1, 2], &[tr[0].clone(), "".into()])? else {
        return Ok(None);
    };
    let b = tx.get(PUBLICATIONS, pid)?;
    if b[4].int()? != 1 || protected(tx, &b[0]) || !tx.find(UPLOADS, &[0], &b[..1]).is_empty() {
        return Ok(None);
    }
    if !tx.engine.tables[AUDIT].ids.is_empty() {
        let retry = format!("retry/{:032x}", u128::from_be_bytes(tr[0].fixed()?));
        for n in tx.ids(AUDIT) {
            if tx.get(AUDIT, n)?[2]
                .text()?
                .to_ascii_lowercase()
                .starts_with(&retry)
            {
                return Ok(None);
            }
        }
    }
    let events = tx.find(RECEIVED_EVENTS, &[2], owner);
    if events.len() + 2 > MAX_HISTORY_ROWS {
        return Ok(None);
    }
    tx.prefetch(RECEIVED_EVENTS, &events)?;
    let mut keys = vec![(TRANSFERS, id), (PUBLICATIONS, pid)];
    let mut by_user: BTreeMap<String, Vec<(u64, i64)>> = BTreeMap::new();
    for n in events {
        let e = tx.get(RECEIVED_EVENTS, n)?;
        if e[1] != b[0]
            || e[9].int()? != 0
            || !(1..=3).contains(&e[8].int()?)
            || protected(tx, &e[0])
            || e[7].num()? == 0
            || e[5].num()? >= p.cutoff_ms
            || e[6].num()? >= p.cutoff_ms
        {
            return Ok(None);
        }
        by_user
            .entry(e[3].text()?.into())
            .or_default()
            .push((e[7].num()?, e[8].int()?));
        keys.push((RECEIVED_EVENTS, n));
    }
    if by_user.len() != p.recipients {
        return Ok(None);
    }
    for seq in by_user.values_mut() {
        seq.sort_unstable();
        if seq.last().is_none_or(|v| v.1 < 2) || seq.windows(2).any(|w| w[0].1 > w[1].1) {
            return Ok(None);
        }
    }
    Ok(Some(keys))
}

pub(crate) fn retire(tx: &mut Tx<'_>, p: HistoryPolicy) -> Result<usize> {
    let ttl = p
        .ttl_secs
        .filter(|&n| n > 0)
        .ok_or(Error::Conflict("Valkey history requires TTL"))?;
    if !p.recipient && p.recipients == 0 {
        return Err(Error::Conflict("history requires known recipients"));
    }
    let positions = tx.ids(POSITIONS);
    tx.prefetch(POSITIONS, &positions)?;
    for id in positions {
        let row = tx.get(POSITIONS, id)?;
        if row[5] != row[6] {
            return Ok(0);
        }
    }
    let t = if p.recipient { INBOX } else { TRANSFERS };
    let Some(&bound) = tx.engine.tables[t].ids.iter().rev().nth(p.keep) else {
        return Ok(0);
    };
    // Skip protected records until their next transition or restart. Bound
    // remote work when a backlog of protected records becomes old together.
    let policy = (p.recipient, p.archived, p.recipients);
    let ages = &mut tx.engine.ages;
    if ages
        .policy
        .replace(policy)
        .is_some_and(|previous| previous != policy)
    {
        ages.due = ages
            .latest
            .iter()
            .map(|(key, &time)| (time, key.clone()))
            .collect();
    }
    let mut candidates = Vec::new();
    for candidate @ (_, owner) in tx
        .engine
        .ages
        .due
        .iter()
        .take_while(|(time, _)| *time < p.cutoff_ms)
    {
        if matches!(owner, V::Int(_)) != p.recipient {
            continue;
        }
        let id = if p.recipient {
            owner.int()?
        } else {
            tx.one(TRANSFERS, &[0], std::slice::from_ref(owner))?
                .ok_or(BAD)?
        };
        if id <= bound {
            candidates.push((candidate.clone(), id));
            if candidates.len() == 16 {
                break;
            }
        }
    }
    for (candidate, id) in candidates {
        let group = if p.recipient {
            received(tx, id, p)?
        } else {
            sent(tx, id, p)?
        };
        if let Some(keys) = group {
            tx.expiry = Some((keys, ttl));
            return Ok(1);
        }
        tx.engine.ages.due.remove(&candidate);
    }
    Ok(0)
}
