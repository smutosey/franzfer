//! Strict KFTP/1 encoding and decoding. The caller must additionally authorize
//! the sender, route revision, recipient, object key and local delivery policy.
use franzfer_core::protocol::{Body, Envelope, Manifest, Reason, Stage, part_count, valid_id};
use prost::Message;
use std::fmt;

mod mapping;
mod preflight;
mod pb {
    include!(concat!(env!("OUT_DIR"), "/kftp.v1.rs"));
}

/// Serialized FileDescriptorSet, suitable for schema compatibility checks.
pub const DESCRIPTOR: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/kftp.bin"));

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Value budget after subtracting the Kafka key and framing overhead.
    pub max_record_bytes: usize,
    pub max_file_bytes: u64,
    pub max_parts: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_record_bytes: 1024 * 1024,
            max_file_bytes: u64::MAX,
            max_parts: u32::MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Wire,
    Context,
    Semantic,
    Limit,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Wire => "invalid KFTP/1 wire format",
            Self::Context => "KFTP/1 topic, key or target mismatch",
            Self::Semantic => "invalid KFTP/1 fields",
            Self::Limit => "KFTP/1 resource limit exceeded",
        })
    }
}
impl std::error::Error for Error {}

fn check_manifest(m: &Manifest, l: &Limits) -> Result<(), Error> {
    if m.size > l.max_file_bytes {
        return Err(Error::Limit);
    }
    if m.name.is_empty()
        || m.name.len() > 255
        || matches!(m.name.as_str(), "." | "..")
        || m.name.contains(['/', '\\', ':', '\0'])
        || m.name.chars().any(char::is_control)
        || m.business_id.as_ref().is_some_and(|s| s.len() > 128)
    {
        return Err(Error::Semantic);
    }
    Ok(())
}

fn validate(e: &Envelope, l: &Limits) -> Result<(), Error> {
    if !valid_id(&e.route)
        || !valid_id(&e.sender)
        || e.revision == 0
        || e.target.as_deref().is_some_and(|s| !valid_id(s))
        || e.transfer_id[6] >> 4 != 4
        || e.transfer_id[8] >> 6 != 2
    {
        return Err(Error::Semantic);
    }
    let valid = match &e.body {
        Body::Inline { manifest, data } => {
            check_manifest(manifest, l)?;
            if data.len() > l.max_record_bytes {
                return Err(Error::Limit);
            }
            manifest.matches_data(data)
        }
        Body::Begin {
            manifest,
            chunk_bytes,
            part_count: n,
        } => {
            check_manifest(manifest, l)?;
            if *n > l.max_parts || *chunk_bytes as usize > l.max_record_bytes {
                return Err(Error::Limit);
            }
            part_count(manifest.size, *chunk_bytes) == Some(*n)
        }
        Body::Chunk { index, data } => {
            if *index >= l.max_parts
                || data.len() > l.max_record_bytes
                || data.len() as u64 > l.max_file_bytes
            {
                return Err(Error::Limit);
            }
            !data.is_empty()
        }
        Body::End { part_count, .. } => {
            if *part_count > l.max_parts {
                return Err(Error::Limit);
            }
            *part_count > 0
        }
        Body::Claim {
            manifest,
            profile,
            object_key,
            version_id,
        } => {
            check_manifest(manifest, l)?;
            if object_key.len() > l.max_record_bytes {
                return Err(Error::Limit);
            }
            valid_id(profile)
                && !object_key.is_empty()
                && !version_id.is_empty()
                && version_id != "null"
                && version_id.len() <= 1024
        }
        Body::Receipt {
            seq, stage, reason, ..
        } => {
            if e.target.is_none() {
                return Err(Error::Context);
            }
            *seq > 0
                && (matches!(stage, Stage::Rejected | Stage::Uncertain)
                    == (*reason != Reason::None))
        }
    };
    valid.then_some(()).ok_or(Error::Semantic)
}

/// Calculate value length before reading any inline payload. Only the envelope
/// header is used. KFTP/1 tags 1, 2 and 10 all fit in a single byte.
pub fn inline_len(header: &Envelope, manifest: &Manifest) -> Option<usize> {
    fn field_len(len: usize) -> Option<usize> {
        len.checked_add(1 + prost::encoding::encoded_len_varint(len as u64))
    }
    let meta = field_len(mapping::manifest_len(manifest))?;
    let payload = field_len(manifest.size.try_into().ok()?)?;
    let body = field_len(meta.checked_add(payload)?)?;
    mapping::header(header, None)
        .encoded_len()
        .checked_add(body)
}

pub fn encode(envelope: &Envelope, limits: &Limits) -> Result<Vec<u8>, Error> {
    validate(envelope, limits)?;
    let wire = mapping::to_wire(envelope);
    if wire.encoded_len() > limits.max_record_bytes {
        return Err(Error::Limit);
    }
    Ok(wire.encode_to_vec())
}

pub fn decode(topic: &str, key: &[u8], value: &[u8], limits: &Limits) -> Result<Envelope, Error> {
    if value.len() > limits.max_record_bytes {
        return Err(Error::Limit);
    }
    if key.len() != 16 {
        return Err(Error::Context);
    }
    preflight::check(value)?;
    let e = mapping::from_wire(pb::Envelope::decode(value).map_err(|_| Error::Wire)?)?;
    validate(&e, limits)?;
    if e.transfer_id != key || e.topic() != topic {
        return Err(Error::Context);
    }
    Ok(e)
}
