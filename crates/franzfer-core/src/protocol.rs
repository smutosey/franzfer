//! KFTP/1 domain types. No generated messages or transport clients.
use sha2::{Digest, Sha256};
use std::ops::Range;

/// Shared by the agent, journal binding, protocol and observability.
pub mod names {
    pub const NAMESPACE: &str = "franzfer.v1";

    pub fn data(route: &str) -> String {
        format!("{NAMESPACE}.data.{route}")
    }
    pub fn replay(route: &str, recipient: &str) -> String {
        format!("{NAMESPACE}.replay.{route}.{recipient}")
    }
    pub fn receipt(route: &str, recipient: &str) -> String {
        format!("{NAMESPACE}.receipt.{route}.{recipient}")
    }
    pub fn group(route: &str, recipient: &str) -> String {
        format!("{NAMESPACE}.{route}.{recipient}")
    }
    pub fn receipt_group(route: &str, sender: &str) -> String {
        format!("{NAMESPACE}.receipts.{route}.{sender}")
    }
}

pub type Id = [u8; 16];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub name: String,
    pub size: u64,
    pub sha256: [u8; 32],
    pub business_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub minor: u32,
    pub route: String,
    pub revision: u64,
    pub sender: String,
    pub transfer_id: Id,
    pub publication_id: Id,
    pub target: Option<String>,
    pub created_ms: u64,
    pub body: Body,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    Inline {
        manifest: Manifest,
        data: Vec<u8>,
    },
    Begin {
        manifest: Manifest,
        chunk_bytes: u32,
        part_count: u32,
    },
    Chunk {
        index: u32,
        data: Vec<u8>,
    },
    End {
        part_count: u32,
        sha256: [u8; 32],
    },
    Claim {
        manifest: Manifest,
        profile: String,
        object_key: String,
        version_id: String,
    },
    Receipt {
        event_id: Id,
        seq: u64,
        stage: Stage,
        sha256: [u8; 32],
        reason: Reason,
        observed_ms: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Stage {
    Ready = 1,
    Delivered,
    Archived,
    Rejected,
    Uncertain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Reason {
    None,
    Integrity,
    Policy,
    NameConflict,
    Expired,
    PublishUnknown,
    IdConflict,
    Incomplete,
}

pub fn partition(transfer_id: &Id, count: u32) -> Option<u32> {
    u32::from_be_bytes(transfer_id[..4].try_into().unwrap()).checked_rem(count)
}

pub fn part_count(size: u64, chunk_bytes: u32) -> Option<u32> {
    let n = size.checked_sub(1)?.checked_div(u64::from(chunk_bytes))? + 1;
    n.try_into().ok()
}

pub fn chunk_range(size: u64, chunk_bytes: u32, index: u32) -> Option<Range<u64>> {
    if index >= part_count(size, chunk_bytes)? {
        return None;
    }
    let start = u64::from(index) * u64::from(chunk_bytes);
    Some(start..start + (size - start).min(u64::from(chunk_bytes)))
}

pub fn valid_id(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && s.as_bytes()[0].is_ascii_lowercase()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

impl Manifest {
    pub fn matches_data(&self, data: &[u8]) -> bool {
        self.size == data.len() as u64 && self.sha256 == <[u8; 32]>::from(Sha256::digest(data))
    }
}

impl Envelope {
    pub fn topic(&self) -> String {
        match (&self.body, &self.target) {
            (Body::Receipt { .. }, Some(to)) => names::receipt(&self.route, to),
            (_, Some(to)) => names::replay(&self.route, to),
            (_, None) => names::data(&self.route),
        }
    }
}
