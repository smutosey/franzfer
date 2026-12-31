//! One immutable identity per process. Never retain identifiers of individual files.
use super::{COUNTERS, timer};
use crate::config::{Config, JournalBackend, Mode};
use anyhow::{Result, ensure};
use franzfer_core::protocol::names;
use franzfer_core::protocol::{Body, Envelope, Id, valid_id};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io::Write;
use std::net::SocketAddr;
use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

mod export;
pub mod files;
#[cfg(test)]
mod tests;
const MAX_EXPECTED: usize = 128;

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Format {
    #[default]
    Text,
    Json,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    instance: Option<String>,
    log_format: Format,
    otlp: Option<SocketAddr>,
    sample_per_mille: u16,
    histograms: bool,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            instance: None,
            log_format: Format::Text,
            otlp: None,
            sample_per_mille: 1000,
            histograms: true,
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.instance.as_deref().is_none_or(valid_id),
            "invalid observability.instance"
        );
        ensure!(
            self.sample_per_mille <= 1000,
            "observability.sample_per_mille must be in 0..1000"
        );
        ensure!(
            self.otlp
                .is_none_or(|a| a.ip().is_loopback() && a.port() != 0),
            "observability.otlp requires loopback and nonzero port"
        );
        Ok(())
    }
}

struct Identity {
    route: String,
    cluster: String,
    role: &'static str,
    node: String,
    sender: String,
    recipient: String,
    topic: String,
    group: String,
    backend: &'static str,
    mode: &'static str,
    expected: Vec<String>,
    omitted: usize,
}
impl Identity {
    fn new(c: &Config) -> Self {
        let (role, group) = match &c.recipient {
            Some(r) => ("consumer", names::group(&c.route, r)),
            None if !c.receipts => ("producer", String::new()),
            None => ("producer", names::receipt_group(&c.route, &c.sender)),
        };
        Self {
            route: c.route.clone(),
            cluster: c.cluster.clone(),
            role,
            node: c
                .observability
                .instance
                .clone()
                .unwrap_or_else(|| c.storage_id.clone()),
            sender: c.sender.clone(),
            recipient: c.recipient.clone().unwrap_or_default(),
            topic: names::data(&c.route),
            group,
            expected: c
                .recipients
                .iter()
                .take(MAX_EXPECTED)
                .map(|r| r.id.clone())
                .collect(),
            omitted: c.recipients.len().saturating_sub(MAX_EXPECTED),
            backend: match c.journal_backend {
                JournalBackend::Sqlite => "sqlite",
                JournalBackend::Fjall => "fjall",
                JournalBackend::Offsets => "offsets",
                JournalBackend::Valkey => "valkey",
            },
            mode: match c.mode {
                Mode::KafkaOnly => "kafka_only",
                Mode::S3Only => "s3_only",
                Mode::Auto => "auto",
            },
        }
    }

    fn topology(&self) -> String {
        // Every ID below has passed valid_id. No paths, broker addresses or transfer IDs.
        let Self {
            route,
            cluster,
            role,
            node,
            sender,
            recipient,
            topic,
            group,
            backend,
            mode,
            ..
        } = self;
        let labels = format!(
            "route=\"{route}\",cluster=\"{cluster}\",role=\"{role}\",node=\"{node}\",sender=\"{sender}\",recipient=\"{recipient}\",topic=\"{topic}\",group=\"{group}\",backend=\"{backend}\",mode=\"{mode}\""
        );
        let bus = format!("{cluster}/{topic}");
        let (source, target) = if self.role == "producer" {
            (format!("{cluster}/{route}/producer/{sender}/{node}"), bus)
        } else {
            (
                bus,
                format!("{cluster}/{route}/consumer/{recipient}/{node}"),
            )
        };
        let edge =
            format!("id=\"{source}->{target}\",source=\"{source}\",target=\"{target}\",{labels}");
        let n = if self.role == "producer" {
            COUNTERS.published.load(Relaxed)
        } else {
            COUNTERS.delivered.load(Relaxed)
        };
        let mut out = format!(
            "# TYPE franzfer_route_info gauge\nfranzfer_route_info{{{labels}}} 1\n# TYPE franzfer_edge_info gauge\nfranzfer_edge_info{{{edge}}} 1\n# TYPE franzfer_edge_files_total counter\nfranzfer_edge_files_total{{{edge}}} {n}\n"
        );
        if self.role == "producer" {
            out.push_str("# TYPE franzfer_expected_subscription_info gauge\n");
            for expected in &self.expected {
                let expected_group = names::group(route, expected);
                out.push_str(&format!("franzfer_expected_subscription_info{{cluster=\"{cluster}\",route=\"{route}\",sender=\"{sender}\",recipient=\"{expected}\",topic=\"{topic}\",group=\"{expected_group}\"}} 1\n"));
            }
            out.push_str(&format!(
                "# TYPE franzfer_subscriptions_omitted gauge\nfranzfer_subscriptions_omitted {}\n",
                self.omitted
            ));
        }
        out
    }
}

struct Runtime {
    identity: Identity,
    options: Options,
    tx: Option<mpsc::Sender<export::Message>>,
}
static RUNTIME: OnceLock<Runtime> = OnceLock::new();
static PUBLISHED_BYTES: AtomicU64 = AtomicU64::new(0);
static DUPLICATES: AtomicU64 = AtomicU64::new(0);
static RECEIPTS: AtomicU64 = AtomicU64::new(0);
static CLAIMS: AtomicU64 = AtomicU64::new(0);
static REPLAYS: AtomicU64 = AtomicU64::new(0);
static LAST_PROGRESS: AtomicU64 = AtomicU64::new(0);
static BACKLOG: AtomicU64 = AtomicU64::new(0);
static SINCE: AtomicU64 = AtomicU64::new(0);
static LAG: AtomicU64 = AtomicU64::new(u64::MAX);
static FETCH_QUEUE: AtomicU64 = AtomicU64::new(0);
static LAST_STATS: AtomicU64 = AtomicU64::new(0);
static SPOOL_ROOM: AtomicU64 = AtomicU64::new(0);
static SPOOL_CHECK: AtomicU64 = AtomicU64::new(0);
static COORDINATOR_WAITS: AtomicU64 = AtomicU64::new(0);
static WAIT_FETCH: AtomicU64 = AtomicU64::new(0);
static WAIT_COMMIT: AtomicU64 = AtomicU64::new(0);
static INCIDENT: AtomicU64 = AtomicU64::new(0);
static FAILURES: AtomicU64 = AtomicU64::new(0);
static SUPPRESSED: AtomicU64 = AtomicU64::new(0);
static DROPPED: AtomicU64 = AtomicU64::new(0);
static EXPORTED: AtomicU64 = AtomicU64::new(0);

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}
fn now() -> u64 {
    now_ns() / 1_000_000_000
}

pub struct Guard;
impl Drop for Guard {
    fn drop(&mut self) {
        log("info", "stopped", None, json!({}));
    }
}
pub fn init(c: &Config) -> Result<Guard> {
    let identity = Identity::new(c);
    let options = c.observability.clone();
    options.validate()?;
    let tx = options.otlp.map(|addr| export::start(addr, &identity));
    let histograms = options.histograms && c.monitor.is_some();
    ensure!(
        RUNTIME
            .set(Runtime {
                identity,
                options,
                tx
            })
            .is_ok(),
        "observability already initialized"
    );
    timer::HISTOGRAMS.store(histograms, Relaxed);
    log("info", "starting", None, json!({}));
    Ok(Guard)
}

/// Only used on shutdown. Never wait for the collector on a delivery path.
pub async fn flush() {
    if let Some(tx) = RUNTIME.get().and_then(|rt| rt.tx.as_ref()) {
        let drained = export::flush(tx).await;
        let lost = DROPPED.load(Relaxed);
        if !drained || lost != 0 {
            log(
                "warn",
                "trace_export_loss",
                None,
                json!({"dropped":lost,"drained":drained,"action":"check_local_collector"}),
            );
        }
    }
}

fn log(level: &str, event: &str, transfer: Option<Id>, fields: Value) {
    let Some(rt) = RUNTIME.get() else { return };
    let line = rt.line(level, event, transfer, fields);
    write_line(std::io::stderr().lock(), line);
}

// Separate workers share one pipe in a sidecar. Passing content and line
// terminator in two writes allows another worker's event between them.
fn write_line(mut sink: impl Write, mut line: String) {
    line.push('\n');
    let _ = sink.write_all(line.as_bytes());
}

impl Runtime {
    fn line(&self, level: &str, event: &str, transfer: Option<Id>, fields: Value) -> String {
        let i = &self.identity;
        let trace = transfer.map(hex::encode);
        let ts = now_ns() / 1_000_000;
        match self.options.log_format {
            Format::Json=>json!({"time_unix_ms":ts,"level":level,"event":event,"route":i.route,
                "cluster":i.cluster,"role":i.role,"node":i.node,"sender":i.sender,"recipient":i.recipient,
                "trace_id":trace,"transfer_id":trace,"fields":fields}).to_string(),
            Format::Text=>format!("{ts} {level} {event} route={} role={} node={} transfer={} {fields}",
                i.route,i.role,i.node,trace.as_deref().unwrap_or("-")),
        }
    }
    fn span(&self, id: Id, event: &'static str, detail: Option<String>, size: Option<u64>) {
        if self.tx.is_none() {
            return;
        }
        self.emit(export::Span {
            id,
            event,
            detail,
            size,
            ts: now_ns(),
            elapsed: Duration::ZERO,
            failed: false,
        });
    }
    fn emit(&self, span: export::Span) {
        let Some(tx) = &self.tx else { return };
        if !export::sample(&span.id, self.options.sample_per_mille) {
            return;
        }
        if tx.try_send(export::Message::Span(span)).is_err() {
            DROPPED.fetch_add(1, Relaxed);
        }
    }
}

fn file(event: &'static str, id: Id, size: u64) {
    LAST_PROGRESS.store(now(), Relaxed);
    let Some(rt) = RUNTIME.get() else { return };
    rt.span(id, event, None, Some(size));
    let line = rt.line("info", event, Some(id), json!({"bytes":size}));
    write_line(std::io::stdout().lock(), line);
}
pub fn published(id: Id, size: u64) {
    PUBLISHED_BYTES.fetch_add(size, Relaxed);
    file("published", id, size);
}
pub fn delivered(id: Id, size: u64) {
    file("delivered", id, size);
}
pub fn duplicate(id: Id) {
    DUPLICATES.fetch_add(1, Relaxed);
    if let Some(rt) = RUNTIME.get() {
        rt.span(id, "duplicate", None, None);
    }
}
pub fn accepted(e: &Envelope) {
    LAST_PROGRESS.store(now(), Relaxed);
    let Some(rt) = RUNTIME.get() else { return };
    let (event, detail) = match &e.body {
        Body::Receipt { stage, .. } => {
            RECEIPTS.fetch_add(1, Relaxed);
            (
                "receipt",
                Some(format!(
                    "{}:{stage:?}",
                    e.target.as_deref().unwrap_or_default()
                )),
            )
        }
        Body::Claim { .. } => {
            CLAIMS.fetch_add(1, Relaxed);
            ("claim", None)
        }
        Body::Inline { .. } => ("inline", None),
        Body::Begin { .. } => ("begin", None),
        Body::Chunk { index: 0, .. } => ("first_chunk", None),
        Body::Chunk { .. } => return,
        Body::End { .. } => ("end", None),
    };
    if e.target.is_some() && matches!(event, "inline" | "begin" | "claim") {
        REPLAYS.fetch_add(1, Relaxed);
        rt.span(e.transfer_id, "replay", None, None);
    }
    rt.span(e.transfer_id, event, detail, None);
}

pub fn backlog(n: usize) {
    let old = BACKLOG.swap(n as u64, Relaxed);
    if n == 0 {
        SINCE.store(0, Relaxed);
    } else if old == 0 {
        SINCE.store(now(), Relaxed);
    }
}

fn classify(err: &anyhow::Error) -> (&'static str, &'static str) {
    // The error chain can contain credentials and filesystem paths. Never serialize it here.
    if err.is::<rdkafka::error::KafkaError>() {
        ("kafka", "check_broker_and_group")
    } else if err.is::<std::io::Error>() {
        ("io", "check_storage_and_permissions")
    } else if err.is::<franzfer_state::Error>() {
        ("journal", "check_state_and_incidents")
    } else {
        ("route", "inspect_status_and_quarantine")
    }
}
pub fn paused(err: &anyhow::Error, wait: u64) {
    let (reason, action) = classify(err);
    let failure = match reason {
        "kafka" => 1,
        "io" => 2,
        "journal" => 3,
        _ => 4,
    };
    FAILURES.fetch_add(1, Relaxed);
    if INCIDENT.swap(failure, Relaxed) == failure {
        SUPPRESSED.fetch_add(1, Relaxed);
        return;
    }
    log(
        "error",
        "paused",
        None,
        json!({"reason":reason,"retry_seconds":wait,"action":action}),
    );
}

pub fn retry_not_saved() {
    log(
        "warn",
        "retry_deadline_not_saved",
        None,
        json!({"action":"check_state_directory_and_free_space"}),
    );
}

pub fn commit_deferred() {
    log(
        "warn",
        "commit_unconfirmed_on_stop",
        None,
        json!({
            "operation": "offset_commit", "reason": "waiting_for_coordinator",
            "action": "verify_broker_position_on_restart"
        }),
    );
}

pub fn connected() {
    let recovery = INCIDENT.swap(0, Relaxed) != 0;
    log(
        "info",
        if recovery { "recovered" } else { "connected" },
        None,
        json!({}),
    );
}

static ASSIGNED: AtomicU64 = AtomicU64::new(0);
static ASSIGNMENT_EPOCH: AtomicU64 = AtomicU64::new(0);
pub fn partition_pressure(resumed: bool, partition: i32, offset: i64) {
    log(
        if resumed { "info" } else { "warn" },
        if resumed {
            "partition_resumed"
        } else {
            "partition_paused"
        },
        None,
        json!({"partition":partition,"offset":offset,"reason":"storage_admission"}),
    );
}

pub fn assignment(ready: bool, epoch: u64, assigned: usize, expected: usize) {
    ASSIGNED.store(assigned as u64, Relaxed);
    ASSIGNMENT_EPOCH.store(epoch, Relaxed);
    log(
        "info",
        if ready {
            "assignment_ready"
        } else {
            "assignment_waiting"
        },
        None,
        json!({"epoch":epoch,"assigned":assigned,"expected":expected}),
    );
}

pub fn coordinator_wait(operation: &'static str, elapsed: Duration, partitions: usize) {
    let wait = if operation == "offset_fetch" {
        &WAIT_FETCH
    } else {
        &WAIT_COMMIT
    };
    if wait.swap(1, Relaxed) == 0 {
        COORDINATOR_WAITS.fetch_add(1, Relaxed);
        log(
            "warn",
            "coordinator_wait",
            None,
            json!({"operation":operation,"partitions":partitions,
            "elapsed_ms":elapsed.as_millis() as u64,"action":"check_coordinator_and_storage_latency"}),
        );
    }
}
pub fn coordinator_resumed(operation: &'static str) {
    let wait = if operation == "offset_fetch" {
        &WAIT_FETCH
    } else {
        &WAIT_COMMIT
    };
    if wait.swap(0, Relaxed) != 0 {
        log(
            "info",
            "coordinator_wait_ended",
            None,
            json!({"operation":operation}),
        );
    }
}

pub fn kafka_stats(stats: &Value) {
    let (lag, queue) = kafka_queue(stats);
    LAG.store(lag.unwrap_or(u64::MAX), Relaxed);
    FETCH_QUEUE.store(queue, Relaxed);
    LAST_STATS.store(now(), Relaxed);
}

// Admission already walks the storage directories. A scrape must not repeat
// the walk or present a previous admission decision as current capacity.
pub fn spool_sample(remaining: Option<u64>) {
    if let Some(bytes) = remaining {
        SPOOL_ROOM.store(bytes, Relaxed);
        SPOOL_CHECK.store(now(), Relaxed);
    } else {
        SPOOL_CHECK.store(0, Relaxed);
    }
}

fn recent_value(current: u64, sampled: u64, max_age: u64, value: u64) -> String {
    if sampled != 0
        && current
            .checked_sub(sampled)
            .is_some_and(|age| age <= max_age)
    {
        value.to_string()
    } else {
        "NaN".to_owned()
    }
}

fn kafka_queue(stats: &Value) -> (Option<u64>, u64) {
    let mut total = 0_u64;
    let mut queue = 0_u64;
    let mut count = 0;
    let mut unknown = false;
    if let Some(topics) = stats["topics"].as_object() {
        for t in topics.values() {
            if let Some(partitions) = t["partitions"].as_object() {
                for (id, p) in partitions {
                    if id == "-1" || p["desired"] == false {
                        continue;
                    }
                    count += 1;
                    queue = queue.saturating_add(p["fetchq_cnt"].as_u64().unwrap_or_default());
                    if let Some(lag) = p["consumer_lag"].as_u64() {
                        total = total.saturating_add(lag);
                    } else {
                        unknown = true;
                    }
                }
            }
        }
    }
    ((count > 0 && !unknown).then_some(total), queue)
}

pub(super) fn metrics(out: &mut String) {
    files::metrics(out);
    if let Some(rt) = RUNTIME.get() {
        out.push_str(&rt.identity.topology());
    }
    out.push_str(&format!(
        "# TYPE franzfer_build_info gauge\nfranzfer_build_info{{version=\"{}\"}} 1\n",
        env!("CARGO_PKG_VERSION")
    ));
    for (name, c) in [
        ("published_bytes", &PUBLISHED_BYTES),
        ("delivered_bytes", &COUNTERS.bytes),
        ("deduplicated", &DUPLICATES),
        ("receipt_records", &RECEIPTS),
        ("claim_records", &CLAIMS),
        ("targeted_replays", &REPLAYS),
        ("coordinator_waits", &COORDINATOR_WAITS),
        ("session_errors", &FAILURES),
        ("logs_suppressed", &SUPPRESSED),
        ("spans_dropped", &DROPPED),
        ("spans_exported", &EXPORTED),
        ("wire_value_bytes", &super::WIRE_BYTES),
    ] {
        out.push_str(&format!(
            "# TYPE franzfer_{name}_total counter\nfranzfer_{name}_total {}\n",
            c.load(Relaxed)
        ));
    }
    let since = SINCE.load(Relaxed);
    let current = now();
    let stats_at = LAST_STATS.load(Relaxed);
    let spool_at = SPOOL_CHECK.load(Relaxed);
    for (name, v) in [
        ("assigned_partitions", ASSIGNED.load(Relaxed)),
        ("assignment_epoch", ASSIGNMENT_EPOCH.load(Relaxed)),
        (
            "last_progress_timestamp_seconds",
            LAST_PROGRESS.load(Relaxed),
        ),
        (
            "coordinator_waiting",
            WAIT_FETCH.load(Relaxed) | WAIT_COMMIT.load(Relaxed),
        ),
        ("backlog_files", BACKLOG.load(Relaxed)),
        (
            "backlog_nonempty_seconds",
            if since == 0 {
                0
            } else {
                now().saturating_sub(since)
            },
        ),
        ("kafka_stats_timestamp_seconds", stats_at),
        ("spool_sample_timestamp_seconds", spool_at),
    ] {
        out.push_str(&format!(
            "# TYPE franzfer_{name} gauge\nfranzfer_{name} {v}\n"
        ));
    }
    let lag = LAG.load(Relaxed);
    for (name, value) in [
        (
            "spool_headroom_bytes",
            recent_value(current, spool_at, 30, SPOOL_ROOM.load(Relaxed)),
        ),
        (
            "fetch_queue_records",
            recent_value(current, stats_at, 15, FETCH_QUEUE.load(Relaxed)),
        ),
        (
            "consumer_lag_records",
            recent_value(current, if lag == u64::MAX { 0 } else { stats_at }, 15, lag),
        ),
    ] {
        out.push_str(&format!(
            "# TYPE franzfer_{name} gauge\nfranzfer_{name} {value}\n"
        ));
    }
}
