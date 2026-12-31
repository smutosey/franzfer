//! Discover one primary per journal. Only read-only probes may follow redirects.
//! Never send an AUTH command to an address supplied solely by a server.
use super::{
    BAD_REPLY, Client, MAX_KEY, Socket, Store, Topology, connect, endpoint, initialize, state_key,
    validate_valkey_address,
};
use crate::{Error, Result};
use std::path::Path;

const INVALID: Error = Error::Conflict("invalid Valkey discovery configuration");
const UNAVAILABLE: Error = Error::Conflict("no allowed Valkey primary discovered");

/// Sentinel service discovery when `sentinel` is set, native Cluster otherwise.
/// AOF confirmation covers the connected primary only, not replica promotion.
pub struct ValkeyDiscovery<'a> {
    pub seeds: &'a [String],
    pub nodes: &'a [String],
    pub sentinel: Option<&'a str>,
    pub sentinel_password: Option<&'a str>,
    pub password: Option<&'a str>,
    pub ca: Option<&'a Path>,
    pub namespace: &'a str,
    pub aof: bool,
}

impl ValkeyDiscovery<'_> {
    pub fn validate(&self) -> Result<()> {
        state_key(self.namespace)?;
        if !(1..=16).contains(&self.seeds.len())
            || !(1..=256).contains(&self.nodes.len())
            || self.sentinel.is_none()
                && (self.sentinel_password.is_some() || self.namespace.contains(['{', '}']))
            || self.sentinel.is_some_and(|s| {
                !(1..=128).contains(&s.len())
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            })
            || [self.password, self.sentinel_password]
                .into_iter()
                .flatten()
                .any(|s| s.is_empty() || s.len() > MAX_KEY)
        {
            return Err(INVALID);
        }
        for addr in self.seeds.iter().chain(self.nodes) {
            if self.ca.is_some() {
                if !addr.starts_with("tls://") {
                    return Err(INVALID);
                }
                validate_valkey_address(addr)?;
            } else {
                endpoint(addr)?;
            }
        }
        Ok(())
    }

    pub(crate) fn open(&self, create: bool) -> Result<Box<dyn Store>> {
        self.discover(create, |address| {
            #[cfg(feature = "valkey-tls")]
            if let Some(ca) = self.ca {
                return super::tls::connect(address, ca);
            }
            connect(address)
        })
    }

    fn discover(
        &self,
        create: bool,
        mut dial: impl FnMut(&str) -> Result<Box<dyn Socket>>,
    ) -> Result<Box<dyn Store>> {
        self.validate()?;
        let key = state_key(self.namespace)?;
        for seed in self.seeds {
            let Ok(primary) = self.probe(seed, &key, &mut dial) else {
                continue;
            };
            // No seed fallback past this boundary. In particular creation may
            // have committed even if the reply or the WAITAOF response is lost.
            return Ok(initialize(primary, key, create)?);
        }
        Err(UNAVAILABLE)
    }

    fn probe(
        &self,
        seed: &str,
        key: &[u8],
        dial: &mut impl FnMut(&str) -> Result<Box<dyn Socket>>,
    ) -> Result<Client> {
        let mut primary = if let Some(name) = self.sentinel {
            let mut sentinel = Client::authenticated(
                dial(seed)?,
                self.sentinel_password,
                self.aof,
                Topology::Sentinel,
            )?;
            sentinel.send(&[b"SENTINEL", b"get-master-addr-by-name", name.as_bytes()])?;
            if sentinel.number('*')? != 2 {
                return Err(BAD_REPLY);
            }
            let host = String::from_utf8(sentinel.bulk(254)?).map_err(|_| BAD_REPLY)?;
            let port = String::from_utf8(sentinel.bulk(5)?).map_err(|_| BAD_REPLY)?;
            let address = self.allowed(&host, &port)?;
            Client::authenticated(dial(address)?, self.password, self.aof, Topology::Sentinel)?
        } else {
            // A single key owns the full journal. Probe its slot rather than
            // keeping a cluster-wide routing cache. Reject ASK during resharding.
            let mut node =
                Client::authenticated(dial(seed)?, self.password, self.aof, Topology::Cluster)?;
            node.send(&[b"PTTL", key])?;
            let reply = node.line()?;
            if let Some(moved) = reply.strip_prefix("-MOVED ") {
                let (slot, target) = moved.split_once(' ').ok_or(BAD_REPLY)?;
                if !matches!(slot.parse::<u16>(), Ok(0..=16383)) {
                    return Err(BAD_REPLY);
                }
                let (host, port) = target.rsplit_once(':').ok_or(BAD_REPLY)?;
                let address = self.allowed(host, port)?;
                Client::authenticated(dial(address)?, self.password, self.aof, Topology::Cluster)?
            } else if matches!(reply.as_str(), ":-1" | ":-2")
                && self.nodes.iter().any(|a| a == seed)
            {
                node
            } else {
                return Err(UNAVAILABLE);
            }
        };
        primary.check_role()?;
        Ok(primary)
    }

    fn allowed(&self, host: &str, port: &str) -> Result<&str> {
        let prefix = if self.ca.is_some() { "tls://" } else { "" };
        let target = if host.parse::<std::net::Ipv6Addr>().is_ok() {
            format!("{prefix}[{host}]:{port}")
        } else {
            format!("{prefix}{host}:{port}")
        };
        self.nodes
            .iter()
            .find(|s| **s == target)
            .map(String::as_str)
            .ok_or(UNAVAILABLE)
    }
}

impl Client {
    fn check_role(&mut self) -> Result<()> {
        self.send(&[b"ROLE"])?;
        if self.number('*')? != 3 || self.bulk(16)? != b"master" {
            return Err(UNAVAILABLE);
        }
        self.number(':')?;
        let replicas = self.number('*')?;
        if replicas > 256 {
            return Err(BAD_REPLY);
        }
        for _ in 0..replicas {
            if self.number('*')? != 3 {
                return Err(BAD_REPLY);
            }
            for _ in 0..3 {
                self.bulk(256)?;
            }
        }
        Ok(())
    }
}

// Keep the v1 active hash unchanged. Hash the whole active key as the archive
// tag, so the two-key expiry script executes in one slot.
pub(super) fn cluster_history_key(key: &[u8], revision: [u8; 16]) -> Result<String> {
    let tag = std::str::from_utf8(key).map_err(|_| BAD_REPLY)?;
    Ok(format!(
        "franzfer:history:v2:{{{tag}}}:{:032x}",
        u128::from_be_bytes(revision)
    ))
}

#[cfg(test)]
mod tests;
