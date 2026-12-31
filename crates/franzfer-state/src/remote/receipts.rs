use super::*;
use crate::{
    Partition,
    receipts::{Receipt, ReceiptWrite, decode_reason, decode_stage, validate},
};
use franzfer_core::protocol::{Body, Envelope, Id, Stage};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

const UNKNOWN: Error = Error::Conflict("unknown publication, recipient or mismatched manifest");
const INELIGIBLE: Error = Error::Conflict("publication not eligible for replay");

pub(crate) fn prefetch_batch(
    tx: &mut Tx<'_>,
    envelopes: &[Envelope],
    positions: &[(Partition, u64, i64, i64)],
) -> Result<()> {
    let mut transfers = Vec::new();
    let mut replays = Vec::new();
    let mut events = Vec::new();
    for e in envelopes {
        transfers.extend(tx.find(TRANSFERS, &[0], &[e.transfer_id.into()]));
        replays.extend(tx.find(REPLAYS, &[0], &[e.publication_id.into()]));
        if let Some(target) = &e.target {
            events.extend(tx.find(
                RECEIVED_EVENTS,
                &[2, 3],
                &[e.transfer_id.into(), target.into()],
            ));
        }
    }
    let mut offsets = Vec::new();
    for (p, ..) in positions {
        offsets.extend(position_id(tx, p)?);
    }
    tx.prefetch(TRANSFERS, &transfers)?;
    tx.prefetch(REPLAYS, &replays)?;
    tx.prefetch(RECEIVED_EVENTS, &events)?;
    tx.prefetch(POSITIONS, &offsets)
}

fn authorized(tx: &mut Tx<'_>, e: &Envelope, recipient: &str) -> Result<bool> {
    // Both indexes identify the same publication without loading its plan.
    if let Some(id) = tx.one(PUBLICATIONS, &[0], &[e.publication_id.into()])?
        && tx.one(PUBLICATIONS, &[1, 2], &[e.transfer_id.into(), "".into()])? == Some(id)
    {
        return Ok(true);
    }
    let Some(id) = tx.one(REPLAYS, &[0], &[e.publication_id.into()])? else {
        return Ok(false);
    };
    let replay = tx.get(REPLAYS, id)?;
    Ok(replay[1] == e.transfer_id.into() && replay[2].text()? == recipient)
}

fn contradicts(old: Stage, old_seq: u64, stage: Stage, seq: u64) -> bool {
    use Stage::*;
    old != stage
        && (old == Rejected
            || stage == Rejected
            || ((old == Uncertain || stage == Uncertain) && old != Ready && stage != Ready)
            || (old_seq < seq && old as i32 > stage as i32)
            || (old_seq > seq && (old as i32) < stage as i32))
}

pub(crate) fn append(tx: &mut Tx<'_>, e: &Envelope) -> Result<ReceiptWrite> {
    let Receipt {
        recipient,
        event_id,
        seq,
        stage,
        reason,
        sha256,
        observed_ms,
    } = validate(e)?;
    let id = tx
        .one(TRANSFERS, &[0], &[e.transfer_id.into()])?
        .ok_or(UNKNOWN)?;
    let transfer = tx.get(TRANSFERS, id)?;
    if transfer[1].text()? != e.route
        || transfer[2].num()? != e.revision
        || transfer[3].text()? != e.sender
        || transfer[6] != sha256.into()
        || !authorized(tx, e, recipient)?
    {
        return Err(UNKNOWN);
    }
    let event = vec![
        event_id.into(),
        e.publication_id.into(),
        e.transfer_id.into(),
        recipient.into(),
        i64::from(e.minor).into(),
        e.created_ms.into(),
        observed_ms.into(),
        seq.into(),
        (stage as i32).into(),
        (reason as i32).into(),
    ];
    let mut conflict = false;
    if let Some(id) = tx.one(RECEIVED_EVENTS, &[0], &[event_id.into()])? {
        if tx.get(RECEIVED_EVENTS, id)? == event {
            return Ok(ReceiptWrite::Duplicate);
        }
        conflict = true;
    } else {
        let prior = tx.find(RECEIVED_EVENTS, &[2, 3], &event[2..4]);
        tx.prefetch(RECEIVED_EVENTS, &prior)?;
        for id in prior {
            let old = tx.get(RECEIVED_EVENTS, id)?;
            let old_seq = old[7].num()?;
            if old_seq == seq || contradicts(event_stage(&old)?, old_seq, stage, seq) {
                conflict = true;
                break;
            }
        }
    }
    if conflict {
        tx.insert(
            INCIDENTS,
            vec![
                V::Null,
                e.transfer_id.into(),
                "receipt conflict".into(),
                observed_ms.into(),
            ],
        )?;
        return Ok(ReceiptWrite::Contradiction);
    }
    tx.insert(RECEIVED_EVENTS, event)?;
    Ok(ReceiptWrite::Inserted)
}

fn event_stage(event: &[V]) -> Result<Stage> {
    decode_stage(event[8].int()?).ok_or(Error::Conflict("invalid receipt stage"))
}

fn decode(event: &[V], transfer: &[V]) -> Result<Envelope> {
    Ok(Envelope {
        minor: event[4]
            .int()?
            .try_into()
            .map_err(|_| Error::Conflict("invalid receipt version"))?,
        route: transfer[1].text()?.to_owned(),
        revision: transfer[2].num()?,
        sender: transfer[3].text()?.to_owned(),
        transfer_id: event[2].fixed()?,
        publication_id: event[1].fixed()?,
        target: Some(event[3].text()?.to_owned()),
        created_ms: event[5].num()?,
        body: Body::Receipt {
            event_id: event[0].fixed()?,
            seq: event[7].num()?,
            stage: event_stage(event)?,
            sha256: transfer[6].fixed()?,
            reason: decode_reason(event[9].int()?)
                .ok_or(Error::Conflict("invalid receipt reason"))?,
            observed_ms: event[6].num()?,
        },
    })
}

pub(crate) fn receipt_rows(
    tx: &mut Tx<'_>,
    current: bool,
    transfer: Option<Id>,
) -> Result<Vec<Envelope>> {
    let mut ids = match transfer {
        Some(id) => tx.find(RECEIVED_EVENTS, &[2], &[id.into()]),
        None => tx.ids(RECEIVED_EVENTS),
    };
    tx.prefetch(RECEIVED_EVENTS, &ids)?;
    if current {
        let mut latest = HashMap::new();
        for id in ids {
            let event = tx.get(RECEIVED_EVENTS, id)?;
            let key = (event[2].fixed::<16>()?, event[3].text()?.to_owned());
            let candidate = (event[7].num()?, id);
            let best = latest.entry(key).or_insert(candidate);
            *best = (*best).max(candidate);
        }
        ids = latest.into_values().map(|(_, id)| id).collect();
        ids.sort_unstable();
    }
    let mut transfers = Vec::with_capacity(ids.len());
    for &id in &ids {
        let event = tx.get(RECEIVED_EVENTS, id)?;
        transfers.push(tx.one(TRANSFERS, &[0], &event[2..3])?.ok_or(UNKNOWN)?);
    }
    tx.prefetch(TRANSFERS, &transfers)?;
    ids.into_iter()
        .zip(transfers)
        .map(|(id, transfer)| decode(&tx.get(RECEIVED_EVENTS, id)?, &tx.get(TRANSFERS, transfer)?))
        .collect()
}

pub(crate) fn pending_counts(tx: &mut Tx<'_>) -> Result<(i64, i64, i64)> {
    let inbox = ["READY", "OUTPUT_INTENT", "UNCERTAIN"]
        .into_iter()
        .map(|stage| tx.find(INBOX, &[12], &[stage.into()]).len() as i64)
        .sum();
    let outbox = tx.find(OUTBOX, &[6], &[0.into()]).len() as i64;
    let transfers = ["CLAIM_INTENT", "CAPTURED", "PLANNED", "PUBLISHING"]
        .into_iter()
        .map(|stage| tx.find(TRANSFERS, &[8], &[stage.into()]).len() as i64)
        .sum();
    Ok((inbox, outbox, transfers))
}

pub(crate) fn replay(tx: &mut Tx<'_>, id: Id, publication_id: Id, recipient: String) -> Result<()> {
    let original = tx
        .one(PUBLICATIONS, &[1, 2], &[id.into(), "".into()])?
        .ok_or(INELIGIBLE)?;
    if tx.get(PUBLICATIONS, original)?[4].int()? != 1
        || tx
            .one(PUBLICATIONS, &[0], &[publication_id.into()])?
            .is_some()
    {
        return Err(INELIGIBLE);
    }
    let events = tx.find(RECEIVED_EVENTS, &[2, 3], &[id.into(), (&recipient).into()]);
    tx.prefetch(RECEIVED_EVENTS, &events)?;
    for key in events {
        if matches!(
            event_stage(&tx.get(RECEIVED_EVENTS, key)?)?,
            Stage::Rejected | Stage::Uncertain
        ) {
            return Err(INELIGIBLE);
        }
    }
    let incidents = tx.find(INCIDENTS, &[1], &[id.into()]);
    tx.prefetch(INCIDENTS, &incidents)?;
    for key in incidents {
        if tx.get(INCIDENTS, key)?[2].text()? == "receipt conflict" {
            return Err(INELIGIBLE);
        }
    }
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Conflict("invalid replay timestamp"))?
        .as_secs() as i64;
    tx.insert(
        REPLAYS,
        vec![
            publication_id.into(),
            id.into(),
            recipient.into(),
            created.into(),
        ],
    )?;
    Ok(())
}

fn position_key(p: &Partition) -> [V; 4] {
    [
        (&p.cluster).into(),
        (&p.group).into(),
        (&p.topic).into(),
        p.partition.into(),
    ]
}

fn position_id(tx: &mut Tx<'_>, p: &Partition) -> Result<Option<i64>> {
    tx.one(POSITIONS, &[0, 1, 2, 3], &position_key(p))
}

pub(crate) fn position(
    tx: &mut Tx<'_>,
    p: &Partition,
    missing: bool,
) -> Result<Option<(u64, i64, i64)>> {
    let Some(id) = position_id(tx, p)? else {
        return Ok(None);
    };
    let row = tx.get(POSITIONS, id)?;
    if missing && row[7].int()? != 0 {
        return Err(Error::Conflict("missing previously observed Kafka offset"));
    }
    Ok(Some((row[4].num()?, row[5].int()?, row[6].int()?)))
}

pub(crate) fn fence_at(
    tx: &mut Tx<'_>,
    p: &Partition,
    generation: u64,
    committed: i64,
    observed: bool,
) -> Result<()> {
    const STALE: Error = Error::Conflict("stale owner or missing/inconsistent broker offset");
    if p.partition < 0 || committed < 0 {
        return Err(STALE);
    }
    let ack = V::from(i64::from(observed));
    if let Some(id) = position_id(tx, p)? {
        let mut row = tx.get(POSITIONS, id)?;
        let previous = row[6].int()?;
        if row[4].num()? >= generation
            || committed > row[5].int()?
            || committed < previous
            || (!observed && (row[7].int()? != 0 || previous != committed))
        {
            return Err(STALE);
        }
        row[4] = generation.into();
        row[6] = committed.into();
        row[7] = ack;
        tx.put(POSITIONS, id, row)?;
    } else {
        let mut row = Vec::from(position_key(p));
        row.extend([generation.into(), committed.into(), committed.into(), ack]);
        tx.insert(POSITIONS, row)?;
    }
    Ok(())
}

pub(crate) fn advance_safe(
    tx: &mut Tx<'_>,
    p: &Partition,
    generation: u64,
    next_safe: i64,
    committed: i64,
) -> Result<()> {
    let id = position_id(tx, p)?.ok_or(Error::StalePosition)?;
    let mut row = tx.get(POSITIONS, id)?;
    if row[4].num()? != generation || row[6].int()? != committed || next_safe < committed {
        return Err(Error::StalePosition);
    }
    if next_safe > row[5].int()? {
        row[5] = next_safe.into();
        tx.put(POSITIONS, id, row)?;
    }
    Ok(())
}

pub(crate) fn advance(
    tx: &mut Tx<'_>,
    p: &Partition,
    generation: u64,
    next_safe: i64,
    committed: i64,
) -> Result<()> {
    const UNSAFE: Error = Error::Conflict("stale generation or unsafe commit");
    let id = position_id(tx, p)?.ok_or(UNSAFE)?;
    let mut row = tx.get(POSITIONS, id)?;
    let previous = row[6].int()?;
    let safe = row[5].int()?;
    if row[4].num()? != generation
        || next_safe < committed
        || committed < previous
        || committed > safe
    {
        return Err(UNSAFE);
    }
    if next_safe > safe || committed > previous {
        row[5] = next_safe.max(safe).into();
        row[6] = committed.into();
        if committed > previous {
            row[7] = 1.into();
        }
        tx.put(POSITIONS, id, row)?;
    }
    Ok(())
}
