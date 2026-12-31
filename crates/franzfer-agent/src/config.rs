use anyhow::{Context, Result, bail, ensure};
use franzfer_core::protocol::valid_id;
use franzfer_wire::Limits;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

mod valkey;

fn default_workers() -> usize {
    16
}
pub const WORKER_LIMIT: usize = 32;
fn one() -> usize {
    1
}
fn default_capture_files() -> usize {
    32
}
fn default_batch_bytes() -> u64 {
    16 * 1024 * 1024
}
fn default_receive_records() -> usize {
    64
}
fn default_linger_ms() -> u64 {
    12
}
const BATCH_BYTES_LIMIT: u64 = 256 * 1024 * 1024;

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    KafkaOnly,
    S3Only,
    Auto,
}
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveLayout {
    UtcYmd,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recipient {
    pub id: String,
    pub kafka: bool,
    pub s3: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Store {
    #[cfg(feature = "s3")]
    #[serde(skip)]
    pub client: std::sync::OnceLock<aws_sdk_s3::Client>,
    pub profile: String,
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub ca: PathBuf,
    pub access_env: String,
    pub secret_env: String,
}
#[derive(Deserialize, Debug, Default, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum JournalBackend {
    #[default]
    Sqlite,
    Fjall,
    Valkey,
    Offsets,
}

fn receipts_enabled(enabled: &bool) -> bool {
    *enabled
}

fn enabled_by_default() -> bool {
    true
}

#[derive(Clone, Copy, Deserialize)]
#[serde(try_from = "String")]
pub struct CaptureWindow {
    start: u64,
    end: u64,
}

impl TryFrom<String> for CaptureWindow {
    type Error = &'static str;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        const INVALID: &str = "capture_window_utc requires distinct HH:MM-HH:MM times";
        fn minute(s: &str) -> Option<u64> {
            let (h, m) = s.split_once(':')?;
            if ![h, m]
                .iter()
                .all(|v| v.len() == 2 && v.bytes().all(|b| b.is_ascii_digit()))
            {
                return None;
            }
            let h = h.parse::<u64>().ok()?;
            let m = m.parse::<u64>().ok()?;
            (h < 24 && m < 60).then_some(h * 60 + m)
        }
        let (start, end) = raw.split_once('-').ok_or(INVALID)?;
        let start = minute(start).ok_or(INVALID)?;
        let end = minute(end).ok_or(INVALID)?;
        if start == end {
            return Err(INVALID);
        }
        Ok(Self { start, end })
    }
}

impl CaptureWindow {
    pub fn contains(self, unix_ms: u64) -> bool {
        let minute = unix_ms / 60_000 % (24 * 60);
        if self.start < self.end {
            (self.start..self.end).contains(&minute)
        } else {
            minute >= self.start || minute < self.end
        }
    }
}

fn filename_regex<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<regex::Regex>, D::Error> {
    use serde::de::Error;
    let pattern = String::deserialize(deserializer)?;
    if !(1..=1024).contains(&pattern.len()) {
        return Err(D::Error::custom("invalid include_regex length"));
    }
    let compile = |expr: &str| {
        regex::RegexBuilder::new(expr)
            .size_limit(1024 * 1024)
            .dfa_size_limit(1024 * 1024)
            .build()
            .map_err(|_| D::Error::custom("invalid include_regex"))
    };
    // Validate before wrapping so a stray ')' cannot escape the anchors.
    compile(&pattern)?;
    compile(&format!(r"\A(?:{pattern})\z")).map(Some)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default, skip_serializing)]
    pub observability: crate::telemetry::Options,
    #[serde(default = "poll_default", skip_serializing)]
    pub scan_interval_ms: u64,
    #[serde(default = "poll_default", skip_serializing)]
    pub poll_timeout_ms: u64,
    #[serde(default, skip_serializing)]
    pub include_suffixes: Vec<String>,
    #[serde(default, skip_serializing, deserialize_with = "filename_regex")]
    pub include_regex: Option<regex::Regex>,
    #[serde(default, skip_serializing)]
    pub scan_recursive: bool,
    #[serde(default, skip_serializing)]
    pub skip_empty_files: bool,
    #[serde(default, skip_serializing)]
    pub capture_window_utc: Option<CaptureWindow>,
    // Separate local backend marker keeps the legacy SQLite route digest stable.
    #[serde(default, skip_serializing)]
    pub journal_backend: JournalBackend,
    #[serde(default, skip_serializing)]
    pub projection_disk_mib: Option<u32>,
    #[serde(default, skip_serializing)]
    pub sqlite_cache_kib: Option<u32>,
    #[serde(default, skip_serializing)]
    pub memory_idle_release_secs: Option<u32>,
    #[serde(default, skip_serializing)]
    pub offsets_history_files: Option<usize>,
    #[serde(default, skip_serializing)]
    pub valkey_active_retention_secs: Option<u32>,
    #[serde(default, skip_serializing)]
    pub valkey_history_ttl_secs: Option<u32>,
    #[serde(default, skip_serializing)]
    pub valkey_address: Option<String>,
    #[serde(default, skip_serializing, deserialize_with = "valkey::addresses")]
    pub valkey_seeds: Vec<String>,
    #[serde(default, skip_serializing, deserialize_with = "valkey::addresses")]
    pub valkey_nodes: Vec<String>,
    #[serde(default, skip_serializing)]
    pub valkey_sentinel_master: Option<String>,
    #[serde(default, skip_serializing)]
    pub valkey_sentinel_password_env: Option<String>,
    #[serde(default, skip_serializing)]
    pub valkey_ca: Option<PathBuf>,
    #[serde(default, skip_serializing)]
    pub valkey_password_env: Option<String>,
    #[serde(default = "enabled_by_default", skip_serializing)]
    pub valkey_aof: bool,
    #[serde(default, skip_serializing)]
    pub allow_volatile_state: bool,
    pub route: String,
    pub revision: u64,
    pub sender: String,
    pub recipient: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub archive_local: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_archive_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_layout: Option<ArchiveLayout>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub move_on_delivery: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub process_durability: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub kafka_group_assignment: bool,
    // Preserve the serialized route identity of existing receipt-enabled journals.
    #[serde(
        default = "enabled_by_default",
        skip_serializing_if = "receipts_enabled"
    )]
    pub receipts: bool,
    // Execution limits do not alter the route or invalidate existing journals.
    #[serde(default = "default_workers", skip_serializing)]
    pub capture_workers: usize,
    #[serde(default = "default_workers", skip_serializing)]
    pub receive_workers: usize,
    #[serde(default = "default_workers", skip_serializing)]
    pub upload_workers: usize,
    #[serde(default = "one", skip_serializing)]
    pub s3_part_workers: usize,
    #[serde(default = "default_capture_files", skip_serializing)]
    pub capture_batch_files: usize,
    #[serde(default = "default_batch_bytes", skip_serializing)]
    pub capture_batch_bytes: u64,
    #[serde(default = "default_batch_bytes", skip_serializing)]
    pub receive_batch_bytes: u64,
    #[serde(default = "default_receive_records", skip_serializing)]
    pub receive_batch_records: usize,
    #[serde(default, skip_serializing)]
    pub receipt_batch_files: Option<usize>,
    #[serde(default = "default_linger_ms", skip_serializing)]
    pub receive_linger_ms: u64,
    #[serde(default, skip_serializing)]
    pub kafka_prefetch_kib: Option<u32>,
    #[serde(default, skip_serializing)]
    pub kafka_fetch_partition_kib: Option<u32>,
    #[serde(default, skip_serializing)]
    pub kafka_fetch_backoff_ms: Option<u32>,
    #[serde(default, skip_serializing)]
    pub producer: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing)]
    pub consumer: std::collections::BTreeMap<String, String>,
    pub recipients: Vec<Recipient>,
    #[serde(default)]
    pub monitor: Option<std::net::SocketAddr>,
    pub cluster: String,
    pub bootstrap: String,
    pub ca: PathBuf,
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    pub exchange: PathBuf,
    pub state: PathBuf,
    pub storage_id: String,
    pub mode: Mode,
    pub store: Option<Store>,
    pub s3_threshold: Option<u64>,
    pub chunk_bytes: u32,
    pub max_record_bytes: usize,
    pub max_file_bytes: u64,
    pub max_parts: u32,
    pub partitions: u32,
    pub reserve_free_bytes: u64,
    pub spool_quota: u64,
}
fn poll_default() -> u64 {
    100
}

impl Config {
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        let c: Self = toml::from_str(raw).map_err(|e| {
            anyhow::anyhow!(
                "invalid configuration near byte {}",
                e.span().map_or(0, |s| s.start)
            )
        })?;
        c.validate()?;
        Ok(c)
    }
    pub fn limits(&self) -> Limits {
        Limits {
            max_file_bytes: self.max_file_bytes,
            max_record_bytes: self.max_record_bytes,
            max_parts: self.max_parts,
        }
    }
    pub fn digest(&self) -> Result<[u8; 32]> {
        // A route cannot resume pending work against another Kafka namespace.
        let binding = (franzfer_core::protocol::names::NAMESPACE, self);
        Ok(franzfer_core::sha256(serde_json::to_vec(&binding)?.as_slice())?.0)
    }
    // Compare the wire contract only. Each participant has its own local
    // storage digest, TLS paths and execution settings.
    pub(crate) fn validate_peer(&self, other: &Self) -> Result<()> {
        if !self.kafka() || !other.kafka() || self.objects() || other.objects() {
            return Ok(());
        }
        ensure!(self.revision == other.revision, "route revision mismatch");
        ensure!(self.sender == other.sender, "route sender mismatch");
        ensure!(self.receipts == other.receipts, "route receipts mismatch");
        ensure!(
            self.partitions == other.partitions,
            "route partition mismatch"
        );
        let recipients: std::collections::HashSet<_> =
            self.recipients.iter().map(|r| r.id.as_str()).collect();
        ensure!(
            recipients.len() == other.recipients.len()
                && other
                    .recipients
                    .iter()
                    .all(|r| recipients.contains(r.id.as_str())),
            "route recipient mismatch"
        );
        let (sender, receiver) = match (&self.recipient, &other.recipient) {
            (None, Some(_)) => (self, other),
            (Some(_), None) => (other, self),
            _ => return Ok(()),
        };
        // A receiver reads chunk geometry from Begin, not its own chunk_bytes.
        let parts = sender
            .max_file_bytes
            .div_ceil(u64::from(sender.chunk_bytes))
            .min(u64::from(sender.max_parts));
        ensure!(
            receiver.max_file_bytes >= sender.max_file_bytes
                && receiver.max_record_bytes >= sender.max_record_bytes
                && u64::from(receiver.max_parts) >= parts,
            "receiver limits below sender contract"
        );
        Ok(())
    }
    pub fn archive_root(&self) -> Option<&Path> {
        self.archive_dir
            .as_deref()
            .or(self.sender_archive_dir.as_deref())
    }
    pub(crate) fn managed_roots(&self) -> impl Iterator<Item = &Path> {
        [self.exchange.as_path(), self.state.as_path()]
            .into_iter()
            .chain(self.archive_root())
    }
    pub(crate) fn kafka_tls_paths(&self) -> [&Path; 3] {
        [&self.ca, &self.certificate, &self.private_key]
    }
    pub(crate) fn check_tls_outside(&self, owner: &Config) -> Result<()> {
        for root in owner.managed_roots() {
            for path in self.kafka_tls_paths() {
                crate::fs::separate(path, root).context("Kafka TLS path overlaps managed data")?;
            }
            if let Some(ca) = &self.valkey_ca {
                crate::fs::separate(ca, root).context("Valkey CA overlaps managed data")?;
            }
        }
        Ok(())
    }
    pub fn kafka(&self) -> bool {
        self.mode != Mode::S3Only && self.recipients.iter().all(|r| r.kafka)
    }
    pub fn objects(&self) -> bool {
        self.mode != Mode::KafkaOnly && self.store.is_some() && self.recipients.iter().all(|r| r.s3)
    }
    pub fn use_s3(&self, len: u64) -> bool {
        self.objects() && (!self.kafka() || self.s3_threshold.is_some_and(|s| len >= s))
    }
    pub fn object_key(&self, id: &[u8; 16]) -> Result<String> {
        let store = self.store.as_ref().context("missing S3 profile")?;
        Ok(format!(
            "{}/{}/{}/{}",
            store.prefix,
            self.route,
            self.sender,
            hex::encode(id)
        ))
    }
    pub fn volatile(&self) -> bool {
        self.journal_backend == JournalBackend::Offsets
            || self.journal_backend == JournalBackend::Valkey && !self.valkey_aof
    }
    fn validate(&self) -> Result<()> {
        self.observability.validate()?;
        if let Some(seconds) = self.memory_idle_release_secs {
            ensure!(
                (1..=86400).contains(&seconds),
                "memory_idle_release_secs must be 1..86400"
            );
        }
        if let Some(kib) = self.sqlite_cache_kib {
            ensure!(
                self.journal_backend == JournalBackend::Sqlite && (128..=65536).contains(&kib),
                "sqlite_cache_kib requires SQLite and 128..65536 KiB"
            );
        }
        if let Some(keep) = self.offsets_history_files {
            ensure!(
                self.journal_backend == JournalBackend::Offsets && keep <= 1_000_000,
                "offsets_history_files requires offsets and 0..1000000"
            );
        }
        if self.valkey_history_ttl_secs.is_some() || self.valkey_active_retention_secs.is_some() {
            ensure!(
                self.journal_backend == JournalBackend::Valkey
                    && matches!(self.valkey_history_ttl_secs, Some(1..=315360000))
                    && matches!(self.valkey_active_retention_secs, Some(1..=315360000)),
                "Valkey requires positive active retention and history TTL in seconds"
            );
        }
        if self.valkey_history_ttl_secs.is_some() || self.offsets_history_files.is_some() {
            ensure!(
                self.recipient.is_none() || self.move_on_delivery,
                "receiver history retirement requires move_on_delivery"
            );
        }
        ensure!(
            (1..=3_600_000).contains(&self.scan_interval_ms)
                && (1..=1000).contains(&self.poll_timeout_ms),
            "invalid scan or poll interval"
        );
        ensure!(
            !self.skip_empty_files || (self.recipient.is_none() && self.mode == Mode::KafkaOnly),
            "skip_empty_files requires a kafka_only sender"
        );
        ensure!(
            self.capture_window_utc.is_none()
                || (self.recipient.is_none() && self.mode == Mode::KafkaOnly),
            "capture_window_utc requires a kafka_only sender"
        );
        ensure!(
            self.include_suffixes.len() <= 64
                && self.include_suffixes.iter().all(|s| !s.is_empty()
                    && s.len() <= 128
                    && !s.contains(['/', '\\'])
                    && !s.chars().any(char::is_control)),
            "invalid include_suffixes"
        );
        ensure!(
            !self.move_on_delivery
                || (self.recipient.is_some() && !self.archive_local && !self.process_durability),
            "move_on_delivery requires a receiver, full file synchronization and archive_local=false"
        );
        ensure!(
            self.allow_volatile_state == self.volatile(),
            "allow_volatile_state must be true only for offsets or Valkey without AOF"
        );
        ensure!(
            !self.process_durability || self.journal_backend == JournalBackend::Sqlite,
            "process_durability is only available for SQLite"
        );
        ensure!(
            !self.kafka_group_assignment
                || (self.recipient.is_some()
                    && self.mode == Mode::KafkaOnly
                    && self.journal_backend == JournalBackend::Sqlite
                    && !self.process_durability),
            "kafka_group_assignment requires a kafka_only receiver with SQLite FULL"
        );
        if let Some(mib) = self.projection_disk_mib {
            ensure!(
                matches!(
                    self.journal_backend,
                    JournalBackend::Fjall | JournalBackend::Offsets
                ) && (16..=65536).contains(&mib),
                "projection_disk_mib requires fjall or offsets and 16..65536 MiB"
            );
        }
        self.validate_valkey()?;
        ensure!(
            (1..=4).contains(&self.s3_part_workers),
            "s3_part_workers must be between 1 and 4"
        );
        ensure!(
            (1..=WORKER_LIMIT).contains(&self.capture_workers)
                && (1..=WORKER_LIMIT).contains(&self.receive_workers)
                && (1..=WORKER_LIMIT).contains(&self.upload_workers),
            "capture_workers, receive_workers and upload_workers must be between 1 and {WORKER_LIMIT}"
        );
        ensure!(
            (1..=crate::fs::CAPTURE_LIMIT).contains(&self.capture_batch_files),
            "capture_batch_files must be between 1 and {}",
            crate::fs::CAPTURE_LIMIT
        );
        ensure!(
            (1..=BATCH_BYTES_LIMIT).contains(&self.capture_batch_bytes)
                && (1..=BATCH_BYTES_LIMIT).contains(&self.receive_batch_bytes),
            "capture_batch_bytes and receive_batch_bytes must be between 1 and {BATCH_BYTES_LIMIT}"
        );
        ensure!(
            self.receipts
                || (self.mode == Mode::KafkaOnly
                    && self.journal_backend == JournalBackend::Sqlite
                    && !self.process_durability),
            "receipts=false requires Kafka-only SQLite FULL"
        );
        if let Some(n) = self.receipt_batch_files {
            ensure!(self.receipts, "receipt_batch_files requires receipts=true");
            ensure!(
                self.recipient.is_some()
                    && self.mode == Mode::KafkaOnly
                    && self.journal_backend == JournalBackend::Sqlite
                    && !self.process_durability
                    && (1..=128).contains(&n),
                "receipt_batch_files requires a Kafka-only SQLite FULL receiver and a value in 1..128"
            );
        }
        ensure!(
            (1..=256).contains(&self.receive_batch_records),
            "receive_batch_records must be between 1 and 256"
        );
        ensure!(
            self.receive_linger_ms <= 100,
            "receive_linger_ms must be between 0 and 100"
        );
        ensure!(
            self.kafka_prefetch_kib
                .is_none_or(|n| (1..=262144).contains(&n)),
            "kafka_prefetch_kib must be between 1 and 262144"
        );
        ensure!(
            self.kafka_fetch_partition_kib
                .is_none_or(|n| (1..=65536).contains(&n)),
            "kafka_fetch_partition_kib must be between 1 and 65536"
        );
        ensure!(
            self.kafka_fetch_backoff_ms
                .is_none_or(|n| (1..=1000).contains(&n)),
            "kafka_fetch_backoff_ms must be between 1 and 1000"
        );
        crate::kafka::validate_options(self)?;
        ensure!(
            self.monitor.is_none_or(|a| a.ip().is_loopback()),
            "monitor must use loopback"
        );
        for s in [&self.route, &self.sender, &self.cluster, &self.storage_id] {
            ensure!(valid_id(s), "invalid identifier");
        }
        ensure!(
            self.revision > 0 && self.partitions > 0 && self.partitions <= i32::MAX as u32,
            "invalid revision or partitions"
        );
        ensure!(!self.recipients.is_empty(), "no recipients");
        let mut ids = std::collections::HashSet::new();
        for r in &self.recipients {
            ensure!(
                valid_id(&r.id) && ids.insert(&r.id),
                "invalid or duplicate recipient"
            );
        }
        if let Some(local) = &self.recipient {
            ensure!(ids.contains(local), "unknown local recipient");
        }
        ensure!(
            !self.archive_local || self.recipient.is_some(),
            "archive_local requires a receiver"
        );
        ensure!(
            !self.archive_local || self.max_file_bytes <= self.spool_quota / 2,
            "quota must cover inbox and archive"
        );
        ensure!(
            self.max_record_bytes <= i32::MAX as usize
                && self.chunk_bytes > 0
                && (self.chunk_bytes as usize)
                    .checked_add(512)
                    .is_some_and(|n| n <= self.max_record_bytes)
                && self.max_parts > 0,
            "invalid record budget"
        );
        ensure!(
            self.max_file_bytes > 0
                && self.spool_quota >= self.max_file_bytes
                && self.max_file_bytes <= i64::MAX as u64,
            "invalid file limits"
        );
        if self.mode == Mode::KafkaOnly && self.recipient.is_none() {
            // Reject only impossible budgets. The exact Inline size depends
            // on the file name and the encoded envelope for this publication.
            let multipart = u64::from(self.chunk_bytes) * u64::from(self.max_parts);
            ensure!(
                self.max_file_bytes <= multipart.max(self.max_record_bytes as u64),
                "max_file_bytes exceeds both chunk_bytes * max_parts and max_record_bytes"
            );
        }
        // The worker snapshot contains this list verbatim. Credentials belong
        // in mounted TLS files, never in broker userinfo or query strings.
        ensure!(
            !self.bootstrap.contains(['@', '?', '#'])
                && !self.bootstrap.chars().any(char::is_control)
                && self
                    .bootstrap
                    .split(',')
                    .all(|broker| !broker.trim().is_empty()),
            "invalid Kafka bootstrap list"
        );
        ensure!(
            self.exchange.is_absolute() && self.state.is_absolute(),
            "require absolute roots"
        );
        for p in [&self.exchange, &self.state] {
            ensure!(
                !p.components()
                    .any(|c| matches!(c, std::path::Component::ParentDir)),
                "ambiguous root"
            );
        }
        crate::fs::separate(&self.exchange, &self.state)?;
        if self.archive_dir.is_some() {
            ensure!(
                self.move_on_delivery && self.recipient.is_some() && !self.archive_local,
                "archive_dir requires a receiver with move_on_delivery and archive_local=false"
            );
        }
        if self.sender_archive_dir.is_some() {
            ensure!(
                self.recipient.is_none() && !self.process_durability,
                "sender_archive_dir requires a sender with full file synchronization"
            );
        }
        if self.archive_layout.is_some() {
            ensure!(
                self.archive_root().is_some()
                    && self.mode == Mode::KafkaOnly
                    && self.journal_backend == JournalBackend::Sqlite
                    && !self.process_durability,
                "archive_layout requires an external archive, kafka_only and SQLite FULL"
            );
        }
        if let Some(dir) = self.archive_root() {
            let key = if self.sender_archive_dir.is_some() {
                "sender_archive_dir"
            } else {
                "archive_dir"
            };
            ensure!(
                dir.is_absolute()
                    && !dir
                        .components()
                        .any(|c| matches!(c, std::path::Component::ParentDir)),
                "{key} must be an absolute path without '..'"
            );
            crate::fs::separate(dir, &self.exchange)?;
            crate::fs::separate(dir, &self.state)?;
        }
        for path in self.kafka_tls_paths() {
            ensure!(
                path.is_absolute()
                    && path.file_name().is_some()
                    && !path
                        .components()
                        .any(|c| matches!(c, std::path::Component::ParentDir)),
                "Kafka TLS paths must be absolute without '..'"
            );
        }
        self.check_tls_outside(self)?;
        ensure!(self.kafka() || self.objects(), "no common transport");
        if self.objects() && !cfg!(feature = "s3") {
            bail!("requires build with S3")
        }
        if self.kafka() && self.objects() {
            ensure!(
                self.s3_threshold
                    .is_some_and(|n| n > 0 && n <= self.max_file_bytes),
                "invalid auto threshold"
            );
        }
        if let Some(s) = &self.store {
            ensure!(
                valid_id(&s.profile)
                    && valid_id(&s.prefix)
                    && !s.region.is_empty()
                    && !s.bucket.is_empty()
                    && s.endpoint.starts_with("https://"),
                "invalid storage profile"
            );
            for name in [&s.access_env, &s.secret_env] {
                ensure!(
                    !name.is_empty()
                        && name
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b == b'_' || b.is_ascii_digit()),
                    "invalid variable name"
                );
            }
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests;
