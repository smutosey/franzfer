use super::*;
use crate::{CapturedPlan, Transfer};
use franzfer_core::protocol::Id;

fn prefetch_ids(tx: &mut Tx<'_>, table: usize, ids: impl Iterator<Item = Id>) -> Result<()> {
    let mut rows = Vec::new();
    for id in ids {
        if let Some(row) = tx.one(table, &[0], &[id.into()])? {
            rows.push(row);
        }
    }
    tx.prefetch(table, &rows)
}

fn decode(row: Row) -> Result<Transfer> {
    Ok(Transfer {
        id: row[0].fixed()?,
        route: row[1].text()?.to_owned(),
        revision: row[2].num()?,
        sender: row[3].text()?.to_owned(),
        source: row[4].text()?.to_owned(),
        spool: row[5].text()?.to_owned(),
    })
}

fn lookup(tx: &mut Tx<'_>, id: Id, missing: &'static str) -> Result<(i64, Row)> {
    let key = tx
        .one(TRANSFERS, &[0], &[id.into()])?
        .ok_or(Error::Conflict(missing))?;
    Ok((key, tx.get(TRANSFERS, key)?))
}

pub(crate) fn transfer(tx: &mut Tx<'_>, id: Id) -> Result<Transfer> {
    decode(lookup(tx, id, "unknown transfer")?.1)
}

pub(crate) fn bind_route(
    tx: &mut Tx<'_>,
    route: &str,
    revision: u64,
    digest: [u8; 32],
) -> Result<bool> {
    if let Some(key) = tx.one(ROUTES, &[0, 1], &[route.into(), revision.into()])? {
        if tx.get(ROUTES, key)?[2].fixed::<32>()? != digest {
            return Err(Error::Conflict("route revision changed"));
        }
        return Ok(false);
    }
    tx.insert(ROUTES, vec![route.into(), revision.into(), digest.into()])?;
    Ok(true)
}

fn reserve(tx: &mut Tx<'_>, t: Transfer) -> Result<()> {
    // The partial (route,sender,source) index covers CLAIM_INTENT only.
    // The primary key and spool remain unique at every stage.
    tx.insert(
        TRANSFERS,
        vec![
            t.id.into(),
            t.route.into(),
            t.revision.into(),
            t.sender.into(),
            t.source.into(),
            t.spool.into(),
            V::Null,
            V::Null,
            "CLAIM_INTENT".into(),
        ],
    )?;
    Ok(())
}

pub(crate) fn claim(tx: &mut Tx<'_>, t: Transfer) -> Result<bool> {
    if let Some(key) = tx.one(TRANSFERS, &[0], &[t.id.into()])? {
        if decode(tx.get(TRANSFERS, key)?)? != t {
            return Err(Error::Conflict("transfer ID conflict"));
        }
        return Ok(false);
    }
    reserve(tx, t)?;
    Ok(true)
}

pub(crate) fn claim_batch(tx: &mut Tx<'_>, transfers: Vec<Transfer>) -> Result<()> {
    for transfer in transfers {
        reserve(tx, transfer)?;
    }
    Ok(())
}

pub(crate) fn capture(tx: &mut Tx<'_>, id: Id, digest: [u8; 32], size: u64) -> Result<bool> {
    const CONFLICT: &str = "snapshot differs or is missing";
    let (key, mut row) = lookup(tx, id, CONFLICT)?;
    if row[8].text()? != "CLAIM_INTENT" {
        if row[6] != V::from(digest) || row[7] != V::from(size) {
            return Err(Error::Conflict(CONFLICT));
        }
        return Ok(false);
    }
    row[6] = digest.into();
    row[7] = size.into();
    row[8] = "CAPTURED".into();
    tx.put(TRANSFERS, key, row)?;
    Ok(true)
}

pub(crate) fn store_plan(tx: &mut Tx<'_>, id: Id, publication: Id, plan: Vec<u8>) -> Result<bool> {
    const CONFLICT: &str = "conflicting plan or transfer not captured";
    if plan.is_empty() {
        return Err(Error::Conflict("empty publication plan"));
    }
    let (key, mut row) = lookup(tx, id, CONFLICT)?;
    if row[8].text()? != "CAPTURED" {
        if plan_for(tx, id)? != Some((publication, plan)) {
            return Err(Error::Conflict(CONFLICT));
        }
        return Ok(false);
    }
    row[8] = "PLANNED".into();
    tx.put(TRANSFERS, key, row)?;
    tx.insert(
        PUBLICATIONS,
        vec![
            publication.into(),
            id.into(),
            "".into(),
            plan.into(),
            0.into(),
        ],
    )?;
    Ok(true)
}

pub(crate) fn plan_batch(tx: &mut Tx<'_>, plans: Vec<CapturedPlan>) -> Result<()> {
    prefetch_ids(tx, TRANSFERS, plans.iter().map(|p| p.id))?;
    prefetch_ids(tx, PUBLICATIONS, plans.iter().map(|p| p.publication_id))?;
    for p in plans {
        capture(tx, p.id, p.digest, p.size)?;
        store_plan(tx, p.id, p.publication_id, p.plan)?;
    }
    Ok(())
}

pub(crate) fn stage(tx: &mut Tx<'_>, id: Id) -> Result<Option<String>> {
    let Some(key) = tx.one(TRANSFERS, &[0], &[id.into()])? else {
        return Ok(None);
    };
    Ok(Some(tx.get(TRANSFERS, key)?[8].text()?.to_owned()))
}

pub(crate) fn unfinished(tx: &mut Tx<'_>) -> Result<Vec<Transfer>> {
    let mut rows = Vec::new();
    for stage in ["CLAIM_INTENT", "CAPTURED", "PLANNED", "PUBLISHING"] {
        rows.extend(tx.find(TRANSFERS, &[8], &[stage.into()]));
    }
    rows.sort_unstable();
    tx.prefetch(TRANSFERS, &rows)?;
    rows.into_iter()
        .map(|key| decode(tx.get(TRANSFERS, key)?))
        .collect()
}

pub(crate) fn plan_for(tx: &mut Tx<'_>, id: Id) -> Result<Option<(Id, Vec<u8>)>> {
    let Some(key) = tx.one(PUBLICATIONS, &[1, 2], &[id.into(), "".into()])? else {
        return Ok(None);
    };
    let mut row = tx.get(PUBLICATIONS, key)?;
    let V::Blob(plan) = row.swap_remove(3) else {
        return Err(Error::Conflict("invalid publication plan"));
    };
    Ok(Some((row[0].fixed()?, plan)))
}

pub(crate) fn published_batch(tx: &mut Tx<'_>, publications: Vec<(Id, Id)>) -> Result<usize> {
    prefetch_ids(tx, TRANSFERS, publications.iter().map(|p| p.0))?;
    prefetch_ids(tx, PUBLICATIONS, publications.iter().map(|p| p.1))?;
    let mut changed = 0;
    for (id, publication) in publications {
        let key = tx
            .one(PUBLICATIONS, &[0], &[publication.into()])?
            .ok_or(Error::Conflict("unknown publication"))?;
        let mut job = tx.get(PUBLICATIONS, key)?;
        if job[1].fixed::<16>()? != id || !job[2].text()?.is_empty() {
            return Err(Error::Conflict("unknown publication"));
        }
        if job[4].int()? != 0 {
            continue;
        }
        let (transfer, mut row) = lookup(tx, id, "unexpected publication stage")?;
        if !matches!(row[8].text()?, "PLANNED" | "PUBLISHING") {
            return Err(Error::Conflict("unexpected publication stage"));
        }
        row[8] = "PUBLISHED".into();
        tx.put(TRANSFERS, transfer, row)?;
        job[4] = 1.into();
        tx.put(PUBLICATIONS, key, job)?;
        changed += 1;
    }
    Ok(changed)
}

pub(crate) fn object_ready_batch(
    tx: &mut Tx<'_>,
    bindings: Vec<(Id, Id, String, String)>,
) -> Result<()> {
    const CONFLICT: &str = "object binding changed";
    prefetch_ids(tx, TRANSFERS, bindings.iter().map(|b| b.0))?;
    prefetch_ids(tx, PUBLICATIONS, bindings.iter().map(|b| b.1))?;
    prefetch_ids(tx, UPLOADS, bindings.iter().map(|b| b.1))?;
    for (id, publication, key, version) in bindings {
        if key.is_empty() || version.is_empty() || version == "null" {
            return Err(Error::Conflict("invalid S3 binding"));
        }
        let job = tx
            .one(PUBLICATIONS, &[0], &[publication.into()])?
            .ok_or(Error::Conflict(CONFLICT))?;
        let job = tx.get(PUBLICATIONS, job)?;
        if job[1].fixed::<16>()? != id {
            return Err(Error::Conflict(CONFLICT));
        }
        // A confirmed publication can retry an existing binding, never create one.
        if let Some(upload) = tx.one(UPLOADS, &[0], &job[..1])? {
            let upload = tx.get(UPLOADS, upload)?;
            if upload[1].text()? != key || upload[3] != V::from(version) {
                return Err(Error::Conflict(CONFLICT));
            }
        } else {
            if job[4].int()? != 0 {
                return Err(Error::Conflict(CONFLICT));
            }
            tx.insert(
                UPLOADS,
                vec![
                    publication.into(),
                    key.into(),
                    V::Null,
                    version.into(),
                    "OBJECT_READY".into(),
                ],
            )?;
        }
        let (transfer, mut row) = lookup(tx, id, CONFLICT)?;
        if row[8].text()? == "PLANNED" {
            row[8] = "PUBLISHING".into();
            tx.put(TRANSFERS, transfer, row)?;
        }
    }
    Ok(())
}

pub(crate) fn object_inventory(tx: &mut Tx<'_>) -> Result<Vec<(Id, String, String)>> {
    let uploads = tx.ids(UPLOADS);
    tx.prefetch(UPLOADS, &uploads)?;
    let mut publications = Vec::with_capacity(uploads.len());
    let mut objects = Vec::with_capacity(uploads.len());
    for key in uploads {
        let row = tx.get(UPLOADS, key)?;
        let publication = tx
            .one(PUBLICATIONS, &[0], &row[..1])?
            .ok_or(Error::Conflict("unknown publication"))?;
        publications.push(publication);
        objects.push((row[1].text()?.to_owned(), row[3].text()?.to_owned()));
    }
    tx.prefetch(PUBLICATIONS, &publications)?;
    publications
        .into_iter()
        .zip(objects)
        .map(|(publication, (key, version))| {
            Ok((tx.get(PUBLICATIONS, publication)?[1].fixed()?, key, version))
        })
        .collect()
}

pub(crate) fn object_version(tx: &mut Tx<'_>, id: Id, key: &str) -> Result<Option<String>> {
    for publication in tx.find(PUBLICATIONS, &[1], &[id.into()]) {
        let row = tx.get(PUBLICATIONS, publication)?;
        if let Some(upload) = tx.one(UPLOADS, &[0], &row[..1])? {
            let upload = tx.get(UPLOADS, upload)?;
            if upload[1].text()? == key {
                return Ok(Some(upload[3].text()?.to_owned()));
            }
        }
    }
    Ok(None)
}

pub(crate) fn incident(tx: &mut Tx<'_>, context: Vec<u8>, reason: String, now: u64) -> Result<()> {
    let row = vec![V::Null, context.into(), reason.into(), now.into()];
    let existing = tx.find(INCIDENTS, &[1], &row[1..2]);
    tx.prefetch(INCIDENTS, &existing)?;
    for key in existing {
        if tx.get(INCIDENTS, key)?[2] == row[2] {
            return Ok(());
        }
    }
    tx.insert(INCIDENTS, row)?;
    Ok(())
}

pub(crate) fn start_request(
    tx: &mut Tx<'_>,
    id: Id,
    operation: String,
    actor: String,
    now: u64,
) -> Result<Option<String>> {
    if let Some(&key) = tx.find(AUDIT, &[1], &[id.into()]).last() {
        let previous = tx.get(AUDIT, key)?;
        if previous[2].text()? != operation || previous[4].text()? != actor {
            return Err(Error::Conflict("conflicting request ID"));
        }
        return Ok(Some(previous[3].text()?.to_owned()));
    }
    tx.insert(
        AUDIT,
        vec![
            V::Null,
            id.into(),
            operation.into(),
            "STARTED".into(),
            actor.into(),
            now.into(),
        ],
    )?;
    Ok(None)
}

pub(crate) fn end_request(tx: &mut Tx<'_>, id: Id, success: bool, now: u64) -> Result<()> {
    let keys = tx.find(AUDIT, &[1], &[id.into()]);
    let [key] = keys.as_slice() else {
        return Err(Error::Conflict("unknown or closed operation"));
    };
    let mut row = tx.get(AUDIT, *key)?;
    if row[3].text()? != "STARTED" {
        return Err(Error::Conflict("unknown or closed operation"));
    }
    row[0] = V::Null;
    row[3] = if success { "OK" } else { "UNKNOWN" }.into();
    row[5] = now.into();
    tx.insert(AUDIT, row)?;
    Ok(())
}
