use crate::{Error, pb};
use franzfer_core::protocol::{Body, Envelope, Manifest, Reason, Stage};
use pb::envelope::Body as Wire;

fn required<T>(field: Option<T>) -> Result<T, Error> {
    field.ok_or(Error::Semantic)
}

fn fixed<const N: usize>(value: Vec<u8>) -> Result<[u8; N], Error> {
    value.try_into().map_err(|_| Error::Semantic)
}

fn manifest(m: Option<pb::Manifest>) -> Result<Manifest, Error> {
    let m = required(m)?;
    Ok(Manifest {
        name: m.name,
        size: required(m.size)?,
        sha256: fixed(m.sha256)?,
        business_id: m.business_id,
    })
}

pub fn from_wire(e: pb::Envelope) -> Result<Envelope, Error> {
    if e.major != 1 {
        return Err(Error::Semantic);
    }
    let body = match e.body.ok_or(Error::Wire)? {
        Wire::Inline(b) => Body::Inline {
            manifest: manifest(b.manifest)?,
            data: required(b.data)?,
        },
        Wire::Begin(b) => Body::Begin {
            manifest: manifest(b.manifest)?,
            chunk_bytes: b.chunk_bytes,
            part_count: b.part_count,
        },
        Wire::Chunk(b) => Body::Chunk {
            index: required(b.index)?,
            data: b.data,
        },
        Wire::End(b) => Body::End {
            part_count: b.part_count,
            sha256: fixed(b.sha256)?,
        },
        Wire::Claim(b) => Body::Claim {
            manifest: manifest(b.manifest)?,
            profile: b.profile,
            object_key: b.object_key,
            version_id: b.version_id,
        },
        Wire::Receipt(b) => {
            let stage = match pb::Stage::try_from(b.stage).map_err(|_| Error::Semantic)? {
                pb::Stage::Ready => Stage::Ready,
                pb::Stage::Delivered => Stage::Delivered,
                pb::Stage::Archived => Stage::Archived,
                pb::Stage::Rejected => Stage::Rejected,
                pb::Stage::Uncertain => Stage::Uncertain,
                pb::Stage::Unspecified => return Err(Error::Semantic),
            };
            let reason =
                match pb::Reason::try_from(required(b.reason)?).map_err(|_| Error::Semantic)? {
                    pb::Reason::None => Reason::None,
                    pb::Reason::Integrity => Reason::Integrity,
                    pb::Reason::Policy => Reason::Policy,
                    pb::Reason::NameConflict => Reason::NameConflict,
                    pb::Reason::Expired => Reason::Expired,
                    pb::Reason::PublishUnknown => Reason::PublishUnknown,
                    pb::Reason::IdConflict => Reason::IdConflict,
                    pb::Reason::Incomplete => Reason::Incomplete,
                };
            Body::Receipt {
                event_id: fixed(b.event_id)?,
                seq: b.seq,
                stage,
                sha256: fixed(b.sha256)?,
                reason,
                observed_ms: required(b.observed_ms)?,
            }
        }
    };
    Ok(Envelope {
        minor: e.minor,
        route: e.route,
        revision: e.revision,
        sender: e.sender,
        transfer_id: fixed(e.transfer_id)?,
        publication_id: fixed(e.publication_id)?,
        target: e.target,
        created_ms: required(e.created_ms)?,
        body,
    })
}

fn meta(m: &Manifest) -> Option<pb::Manifest> {
    Some(pb::Manifest {
        name: m.name.clone(),
        size: Some(m.size),
        sha256: m.sha256.to_vec(),
        business_id: m.business_id.clone(),
    })
}

pub fn to_wire(e: &Envelope) -> pb::Envelope {
    let body = match &e.body {
        Body::Inline { manifest, data } => Wire::Inline(pb::Inline {
            manifest: meta(manifest),
            data: Some(data.clone()),
        }),
        Body::Begin {
            manifest,
            chunk_bytes,
            part_count,
        } => Wire::Begin(pb::Begin {
            manifest: meta(manifest),
            chunk_bytes: *chunk_bytes,
            part_count: *part_count,
        }),
        Body::Chunk { index, data } => Wire::Chunk(pb::Chunk {
            index: Some(*index),
            data: data.clone(),
        }),
        Body::End { part_count, sha256 } => Wire::End(pb::End {
            part_count: *part_count,
            sha256: sha256.to_vec(),
        }),
        Body::Claim {
            manifest,
            profile,
            object_key,
            version_id,
        } => Wire::Claim(pb::Claim {
            manifest: meta(manifest),
            profile: profile.clone(),
            object_key: object_key.clone(),
            version_id: version_id.clone(),
        }),
        Body::Receipt {
            event_id,
            seq,
            stage,
            sha256,
            reason,
            observed_ms,
        } => Wire::Receipt(pb::Receipt {
            event_id: event_id.to_vec(),
            seq: *seq,
            stage: *stage as i32,
            sha256: sha256.to_vec(),
            reason: Some(*reason as i32),
            observed_ms: Some(*observed_ms),
        }),
    };
    header(e, Some(body))
}

pub fn header(e: &Envelope, body: Option<Wire>) -> pb::Envelope {
    pb::Envelope {
        major: 1,
        minor: e.minor,
        route: e.route.clone(),
        revision: e.revision,
        sender: e.sender.clone(),
        transfer_id: e.transfer_id.to_vec(),
        publication_id: e.publication_id.to_vec(),
        target: e.target.clone(),
        created_ms: Some(e.created_ms),
        body,
    }
}

pub fn manifest_len(m: &Manifest) -> usize {
    use prost::Message;
    meta(m).unwrap().encoded_len()
}
