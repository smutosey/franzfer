use super::*;
use crate::{
    Delivery,
    inbox::{SavedDelivery, receipt_stage},
};
use franzfer_core::{
    new_id,
    protocol::{Body, Envelope, Id, Manifest},
};

// Column offsets in the persisted inbox record (migrations/001.sql).
const PATH: usize = 11;
const STAGE: usize = 12;
const OUTPUT: usize = 13;
const SEQ: usize = 14;

fn delivery_id(tx: &mut Tx<'_>, d: &Delivery) -> Result<Option<i64>> {
    tx.one(
        INBOX,
        &[1, 2, 3, 4],
        &[
            (&d.route).into(),
            (&d.sender).into(),
            d.transfer_id.into(),
            (&d.recipient).into(),
        ],
    )
}

fn optional_text(v: &V) -> Result<Option<String>> {
    match v {
        V::Null => Ok(None),
        _ => Ok(Some(v.text()?.to_owned())),
    }
}

fn delivery(row: &[V]) -> Result<Delivery> {
    Ok(Delivery {
        route: row[1].text()?.to_owned(),
        sender: row[2].text()?.to_owned(),
        transfer_id: row[3].fixed()?,
        recipient: row[4].text()?.to_owned(),
        publication_id: row[5].fixed()?,
        revision: row[6].num()?,
        manifest: Manifest {
            name: row[7].text()?.to_owned(),
            size: row[8].num()?,
            sha256: row[9].fixed()?,
            business_id: optional_text(&row[10])?,
        },
        path: row[PATH].text()?.to_owned(),
    })
}

pub(crate) fn known_delivery(tx: &mut Tx<'_>, d: &Delivery, exact: bool) -> Result<Option<String>> {
    let Some(id) = delivery_id(tx, d)? else {
        return Ok(None);
    };
    let row = tx.get(INBOX, id)?;
    let saved = delivery(&row)?;
    if saved.revision != d.revision || saved.manifest != d.manifest {
        return Err(Error::Conflict("conflicting delivery manifest"));
    }
    if exact && saved.publication_id != d.publication_id {
        return Err(Error::Conflict("conflicting original publication"));
    }
    Ok(Some(row[STAGE].text()?.to_owned()))
}

fn enqueue(
    tx: &mut Tx<'_>,
    id: i64,
    publication: Id,
    stage: &str,
    seq: u64,
    now_ms: u64,
) -> Result<()> {
    tx.insert(
        OUTBOX,
        vec![
            new_id().into(),
            id.into(),
            publication.into(),
            stage.into(),
            seq.into(),
            now_ms.into(),
            0.into(),
        ],
    )?;
    Ok(())
}

// Keep outbox insertion order. A publication may be shared by multiple recipients.
fn joined_events(tx: &mut Tx<'_>, events: Vec<i64>) -> Result<Vec<(i64, Row)>> {
    tx.prefetch(OUTBOX, &events)?;
    let mut result = Vec::with_capacity(events.len());
    let mut owners = Vec::with_capacity(events.len());
    for event in events {
        let row = tx.get(OUTBOX, event)?;
        if row[1] != V::Null {
            let id = row[1].int()?;
            owners.push(id);
            result.push((id, row));
        }
    }
    owners.sort_unstable();
    owners.dedup();
    tx.prefetch(INBOX, &owners)?;
    Ok(result)
}

pub(crate) fn replay_receipt(tx: &mut Tx<'_>, d: &Delivery, now_ms: u64) -> Result<bool> {
    let id = delivery_id(tx, d)?.ok_or(Error::Conflict("unknown delivery"))?;
    let mut row = tx.get(INBOX, id)?;
    let saved = delivery(&row)?;
    let stage = row[STAGE].text()?;
    if saved.revision != d.revision
        || saved.manifest != d.manifest
        || !matches!(stage, "DELIVERED" | "ARCHIVED")
    {
        return Err(Error::Conflict("delivery not eligible for replay receipt"));
    }
    let events = tx.find(OUTBOX, &[2], &[d.publication_id.into()]);
    for (previous, _) in joined_events(tx, events)? {
        if previous == id {
            return Ok(false);
        }
        if tx.get(INBOX, previous)?[4].text()? == d.recipient {
            return Err(Error::Conflict("replay publication reused"));
        }
    }
    let seq = row[SEQ]
        .num()?
        .checked_add(1)
        .ok_or(Error::Conflict("sequence exhausted"))?;
    enqueue(tx, id, d.publication_id, stage, seq, now_ms)?;
    row[SEQ] = seq.into();
    tx.put(INBOX, id, row)?;
    Ok(true)
}

pub(crate) fn apply(
    tx: &mut Tx<'_>,
    d: Delivery,
    expected: Option<&str>,
    stage: &str,
    output: Option<String>,
    now_ms: u64,
    moved: bool,
) -> Result<bool> {
    let Some(id) = delivery_id(tx, &d)? else {
        if expected.is_some() {
            return Err(Error::Conflict("unknown delivery"));
        }
        // A combined authorization persists OUTPUT_INTENT but still emits READY.
        let initial = if output.is_some() {
            "OUTPUT_INTENT"
        } else {
            "READY"
        };
        let id = tx.insert(
            INBOX,
            vec![
                V::Null,
                d.route.into(),
                d.sender.into(),
                d.transfer_id.into(),
                d.recipient.into(),
                d.publication_id.into(),
                d.revision.into(),
                d.manifest.name.into(),
                d.manifest.size.into(),
                d.manifest.sha256.into(),
                d.manifest.business_id.map_or(V::Null, V::from),
                d.path.into(),
                initial.into(),
                output.map_or(V::Null, V::from),
                1u64.into(),
            ],
        )?;
        enqueue(tx, id, d.publication_id, stage, 1, now_ms)?;
        return Ok(true);
    };
    let mut row = tx.get(INBOX, id)?;
    let saved = SavedDelivery {
        delivery: delivery(&row)?,
        stage: row[STAGE].text()?.to_owned(),
        output: optional_text(&row[OUTPUT])?,
        seq: row[SEQ].num()?,
    };
    let Some((seq, emit)) = saved.advance(&d, expected, stage, output.as_deref())? else {
        return Ok(false);
    };
    if moved {
        if saved.delivery.path.is_empty() || saved.output.is_none() {
            return Err(Error::Conflict("missing moved inbox reference"));
        }
        row[PATH] = "".into();
    }
    row[STAGE] = stage.into();
    if let Some(output) = output {
        row[OUTPUT] = output.into();
    }
    row[SEQ] = seq.into();
    tx.put(INBOX, id, row)?;
    if emit {
        enqueue(tx, id, d.publication_id, stage, seq, now_ms)?;
    }
    Ok(true)
}

pub(crate) fn ready_with_intent_batch(
    tx: &mut Tx<'_>,
    entries: Vec<(Delivery, String)>,
    now_ms: u64,
) -> Result<()> {
    for (d, output) in entries {
        if !apply(tx, d, None, "READY", Some(output), now_ms, false)? {
            return Err(Error::Conflict("output authorization was already used"));
        }
    }
    Ok(())
}

pub(crate) fn finish_batch(
    tx: &mut Tx<'_>,
    entries: Vec<Delivery>,
    now_ms: u64,
    moved: bool,
) -> Result<()> {
    let mut ids = Vec::with_capacity(entries.len());
    for d in &entries {
        if let Some(id) = delivery_id(tx, d)? {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    ids.dedup();
    tx.prefetch(INBOX, &ids)?;
    for d in entries {
        if !apply(
            tx,
            d,
            Some("OUTPUT_INTENT"),
            "DELIVERED",
            None,
            now_ms,
            moved,
        )? {
            return Err(Error::Conflict("duplicate delivery confirmation"));
        }
    }
    Ok(())
}

pub(crate) fn pending_deliveries(
    tx: &mut Tx<'_>,
) -> Result<Vec<(Delivery, String, Option<String>)>> {
    let mut ids = Vec::new();
    for stage in ["READY", "OUTPUT_INTENT", "UNCERTAIN"] {
        ids.extend(tx.find(INBOX, &[STAGE], &[stage.into()]));
    }
    ids.sort_unstable();
    tx.prefetch(INBOX, &ids)?;
    ids.into_iter()
        .map(|id| {
            let row = tx.get(INBOX, id)?;
            Ok((
                delivery(&row)?,
                row[STAGE].text()?.to_owned(),
                optional_text(&row[OUTPUT])?,
            ))
        })
        .collect()
}

pub(crate) fn pending_archives(tx: &mut Tx<'_>) -> Result<Vec<Delivery>> {
    let ids = tx.find(INBOX, &[STAGE], &["DELIVERED".into()]);
    tx.prefetch(INBOX, &ids)?;
    ids.into_iter()
        .map(|id| delivery(&tx.get(INBOX, id)?))
        .collect()
}

pub(crate) fn outbox(tx: &mut Tx<'_>) -> Result<Vec<Envelope>> {
    let ids = tx.find(OUTBOX, &[6], &[0.into()]);
    let mut result = Vec::with_capacity(ids.len());
    for (id, event) in joined_events(tx, ids)? {
        let row = tx.get(INBOX, id)?;
        let (stage, reason) = receipt_stage(event[3].text()?)?;
        let observed_ms = event[5].num()?;
        result.push(Envelope {
            minor: 0,
            route: row[1].text()?.to_owned(),
            revision: row[6].num()?,
            sender: row[2].text()?.to_owned(),
            transfer_id: row[3].fixed()?,
            publication_id: event[2].fixed()?,
            target: Some(row[4].text()?.to_owned()),
            created_ms: observed_ms,
            body: Body::Receipt {
                event_id: event[0].fixed()?,
                seq: event[4].num()?,
                stage,
                sha256: row[9].fixed()?,
                reason,
                observed_ms,
            },
        });
    }
    Ok(result)
}

pub(crate) fn ack_batch(tx: &mut Tx<'_>, events: Vec<Id>) -> Result<usize> {
    let mut ids = Vec::with_capacity(events.len());
    for event in events {
        if let Some(id) = tx.one(OUTBOX, &[0], &[event.into()])? {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    ids.dedup();
    tx.prefetch(OUTBOX, &ids)?;
    let mut changed = 0;
    for id in ids {
        let mut row = tx.get(OUTBOX, id)?;
        if row[6].int()? == 0 {
            row[6] = 1.into();
            tx.put(OUTBOX, id, row)?;
            changed += 1;
        }
    }
    Ok(changed)
}
