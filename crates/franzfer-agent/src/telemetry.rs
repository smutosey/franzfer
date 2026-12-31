use anyhow::{Result, ensure};
use axum::{Router, extract::State, http::StatusCode, routing::get};
use franzfer_state::JournalTiming;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

#[path = "observe/mod.rs"]
mod observe;
pub use observe::{
    Options, accepted, assignment, backlog, commit_deferred, connected, coordinator_resumed,
    coordinator_wait, delivered, duplicate, files, flush, init, kafka_stats, partition_pressure,
    paused, published, retry_not_saved, spool_sample,
};

#[derive(Default)]
pub struct Metrics {
    pub published: AtomicU64,
    pub delivered: AtomicU64,
    pub received: AtomicU64,
    pub bytes: AtomicU64,
    pub retries: AtomicU64,
}
pub static COUNTERS: Metrics = Metrics {
    published: AtomicU64::new(0),
    delivered: AtomicU64::new(0),
    received: AtomicU64::new(0),
    bytes: AtomicU64::new(0),
    retries: AtomicU64::new(0),
};
pub struct Waves {
    groups: AtomicU64,
    files: AtomicU64,
}
impl Waves {
    const fn new() -> Self {
        Self {
            groups: AtomicU64::new(0),
            files: AtomicU64::new(0),
        }
    }

    pub fn observe(&self, n: usize) {
        if n > 1 {
            self.groups.fetch_add(1, Relaxed);
            self.files.fetch_add(n as u64, Relaxed);
        }
    }
}
pub static RECEIVE_WAVES: Waves = Waves::new();
pub static UPLOAD_WAVES: Waves = Waves::new();

fn parallel_counts() -> [(&'static str, &'static AtomicU64); 4] {
    [
        ("receive_waves", &RECEIVE_WAVES.groups),
        ("receive_parallel_files", &RECEIVE_WAVES.files),
        ("upload_waves", &UPLOAD_WAVES.groups),
        ("upload_parallel_files", &UPLOAD_WAVES.files),
    ]
}
pub struct Health {
    journal: Arc<JournalTiming>,
    disk: AtomicU64,
    reserve: u64,
    start: Instant,
    last_tick: AtomicU64,
    ready: std::sync::atomic::AtomicBool,
}
impl Health {
    pub fn tick(&self) {
        self.last_tick
            .store(self.start.elapsed().as_secs(), Relaxed);
    }
    pub fn ready(&self, v: bool) {
        self.ready.store(v, Relaxed);
        self.tick();
    }
    fn fresh(&self) -> bool {
        self.start
            .elapsed()
            .as_secs()
            .saturating_sub(self.last_tick.load(Relaxed))
            < 120
    }
    fn available(&self) -> bool {
        let available = self.disk.load(Relaxed);
        !crate::stopping()
            && self.ready.load(Relaxed)
            && self.fresh()
            && available != u64::MAX
            && available > self.reserve
    }
}
fn status(ok: bool) -> StatusCode {
    if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
async fn metrics(State(h): State<Arc<Health>>) -> String {
    let mut result = String::new();
    observe::metrics(&mut result);
    crate::memory::metrics(&mut result, h.journal.uses_sqlite());
    crate::history::metrics(&mut result);
    if timer::HISTOGRAMS.load(Relaxed) {
        result.push_str("# TYPE franzfer_phase_active gauge\n# TYPE franzfer_phase_duration_seconds histogram\n");
        for (phase, t) in [
            ("sender_capture", &SENDER_CAPTURE),
            ("source_sync", &SOURCE_SYNC),
            ("sender_publish", &SENDER_PUBLISH),
            ("sender_read", &SENDER_READ),
            ("sender_hash", &SENDER_HASH),
            ("sender_upload", &SENDER_UPLOAD),
            ("kafka_poll", &POLL),
            ("kafka_commit", &COMMIT),
            ("chunk_ack", &CHUNK_ACK),
            ("assembly_write", &ASSEMBLY_WRITE),
            ("assembly_sync", &ASSEMBLY_SYNC),
            ("assembly_hash", &ASSEMBLY_HASH),
            ("directory_sync", &DIRECTORY_SYNC),
            ("ready", &READY),
            ("ready_intent", &READY_INTENT),
            ("install", &INSTALL),
            ("output_prepare", &OUTPUT),
            ("output_hash", &OUTPUT_HASH),
            ("delivered", &DELIVERED),
            ("record_receipts", &RECORD_RECEIPTS),
            ("receipts_out", &RECEIPTS_OUT),
            ("s3_put", &S3_PUT),
            ("s3_get", &S3_GET),
            ("s3_head", &S3_HEAD),
        ] {
            t.histogram(phase, &mut result);
        }
    }
    for (name, value) in [
        ("published", &COUNTERS.published),
        ("delivered", &COUNTERS.delivered),
        ("records_in", &COUNTERS.received),
        ("bytes_out", &COUNTERS.bytes),
        ("restarts", &COUNTERS.retries),
    ]
    .into_iter()
    .chain(parallel_counts())
    {
        result.push_str(&format!(
            "# TYPE franzfer_{name}_total counter\nfranzfer_{name}_total {}\n",
            value.load(Relaxed)
        ));
    }
    result.push_str(
        "# TYPE franzfer_phase_calls_total counter\n# TYPE franzfer_phase_seconds_total counter\n",
    );
    for (phase, (calls, ns)) in phases(h.journal.read())
        .into_iter()
        .chain(h.journal.phases())
    {
        result.push_str(&format!(
            "franzfer_phase_calls_total{{phase=\"{phase}\"}} {calls}\nfranzfer_phase_seconds_total{{phase=\"{phase}\"}} {}.{:09}\n",
            ns/1_000_000_000, ns%1_000_000_000));
    }
    let disk = h.disk.load(Relaxed);
    let room = if disk == u64::MAX {
        "NaN".to_owned()
    } else {
        disk.saturating_sub(h.reserve).to_string()
    };
    result.push_str(&format!(
        "# TYPE franzfer_disk_headroom_bytes gauge\nfranzfer_disk_headroom_bytes {room}\n"
    ));
    result.push_str(&format!(
        "# TYPE franzfer_ready gauge\nfranzfer_ready {}\n",
        u8::from(h.available())
    ));
    result
}
fn routes(h: Arc<Health>) -> Router {
    Router::new()
        .route(
            "/live",
            get(|State(h): State<Arc<Health>>| async move { status(h.fresh()) }),
        )
        .route(
            "/ready",
            get(|State(h): State<Arc<Health>>| async move { status(h.available()) }),
        )
        .route("/metrics", get(metrics))
        .with_state(h)
}

pub async fn start(
    bind: Option<SocketAddr>,
    journal: Arc<JournalTiming>,
    state: PathBuf,
    reserve: u64,
) -> Result<Arc<Health>> {
    #[cfg(target_os = "linux")]
    timer::trace::init(&journal)?;
    let h = Arc::new(Health {
        journal,
        reserve,
        disk: AtomicU64::new(fs2::available_space(&state).unwrap_or(u64::MAX)),
        start: Instant::now(),
        last_tick: AtomicU64::new(0),
        ready: false.into(),
    });
    if let Some(addr) = bind {
        ensure!(addr.ip().is_loopback(), "monitoring is loopback-only");
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let monitor = Arc::downgrade(&h);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let Some(h) = monitor.upgrade() else { break };
                let dir = state.clone();
                let available = tokio::task::spawn_blocking(move || fs2::available_space(dir))
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or(u64::MAX);
                h.disk.store(available, Relaxed);
            }
        });
        let app = routes(h.clone());
        tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, app).await {
                eprintln!("monitoring failed: {err}");
            }
        });
    }
    Ok(h)
}
#[path = "timer.rs"]
mod timer;
pub use timer::{S3_GET, S3_HEAD, S3_PUT, Timer};
pub static SENDER_CLAIM: Timer = Timer::new("sender_claim");
pub static SENDER_PLAN: Timer = Timer::new("sender_plan");
pub static SENDER_PUBLISHED: Timer = Timer::new("sender_published");
pub static SOURCE_SYNC: Timer = Timer::new("source_sync");
pub static CAPTURE_DIRS: Timer = Timer::new("capture_dirs");
pub static SENDER_PUBLISH: Timer = Timer::new("sender_publish");
pub static BUFFER_WAIT: Timer = Timer::new("buffer_wait");
pub static CHUNK_ACK: Timer = Timer::new("chunk_ack");
pub static WAVE_PREPARE: Timer = Timer::new("wave_prepare");
pub static WAVE_PUBLISH: Timer = Timer::new("wave_publish");
pub static SESSION_STEP: Timer = Timer::new("session_step");
pub static RECEIPTS_OUT: Timer = Timer::new("receipts_out");
pub static PRODUCE: Timer = Timer::new("produce");
pub static COMMIT: Timer = Timer::new("commit");
pub static POLL: Timer = Timer::new("poll");
pub static OBJECT: Timer = Timer::new("object");
pub static ASSEMBLY_SYNC: Timer = Timer::new("assembly_sync");
pub static ASSEMBLY_HASH: Timer = Timer::new("assembly_hash");
pub static OUTPUT_COPY: Timer = Timer::new("output_copy");
pub static OUTPUT_SYNC: Timer = Timer::new("output_sync");
pub static OUTPUT_HASH: Timer = Timer::new("output_hash");
pub static OUTPUT: Timer = Timer::new("output");
// Sender wall times. sender_space is a subset of sender_scan. sender_kafka
// includes kafka_produce and encoding. sender_upload sums overlapping uploads,
// while object measures elapsed time for an upload group.
// Never add an inclusive time to its breakdown.
pub static SENDER_SCAN: Timer = Timer::new("sender_scan");
pub static SENDER_SPACE: Timer = Timer::new("sender_space");
pub static SENDER_CAPTURE: Timer = Timer::new("sender_capture");
pub static SENDER_HASH: Timer = Timer::new("sender_hash");
pub static SENDER_READ: Timer = Timer::new("sender_read");
pub static SENDER_VERIFY: Timer = Timer::new("sender_verify");
pub static SENDER_KAFKA: Timer = Timer::new("sender_kafka");
pub static SENDER_UPLOAD: Timer = Timer::new("sender_upload");
pub static SENDER_MARKER: Timer = Timer::new("sender_marker");

pub static WIRE_ENCODE: Timer = Timer::new("wire_encode");
pub static WIRE_DECODE: Timer = Timer::new("wire_decode");
pub static ASSEMBLY_WRITE: Timer = Timer::new("assembly_write");
pub static DIRECTORY_SYNC: Timer = Timer::new("directory_sync");
pub static RECEIVER_SPACE: Timer = Timer::new("receiver_space");
pub static INSTALL: Timer = Timer::new("install");
pub static READY_INTENT: Timer = Timer::new("ready_intent");
pub static READY: Timer = Timer::new("ready");
pub static INTENT: Timer = Timer::new("intent");
pub static DELIVERED: Timer = Timer::new("delivered");
pub static ACK_RECEIPTS: Timer = Timer::new("ack_receipts");
pub static RECORD_RECEIPTS: Timer = Timer::new("record_receipts");
pub static POSITION: Timer = Timer::new("position");
pub static OUTPUT_NAMES: Timer = Timer::new("output_names");
pub static WIRE_BYTES: AtomicU64 = AtomicU64::new(0);
fn phases(journal: (u64, u64)) -> [(&'static str, (u64, u64)); 49] {
    [
        ("journal", journal),
        ("sender_claim", SENDER_CLAIM.read()),
        ("sender_plan", SENDER_PLAN.read()),
        ("sender_published", SENDER_PUBLISHED.read()),
        ("source_sync", SOURCE_SYNC.read()),
        ("capture_dirs", CAPTURE_DIRS.read()),
        ("sender_publish", SENDER_PUBLISH.read()),
        ("buffer_wait", BUFFER_WAIT.read()),
        ("chunk_ack", CHUNK_ACK.read()),
        ("wave_prepare", WAVE_PREPARE.read()),
        ("wave_publish", WAVE_PUBLISH.read()),
        ("session_step", SESSION_STEP.read()),
        ("receipts_out", RECEIPTS_OUT.read()),
        ("wire_encode", WIRE_ENCODE.read()),
        ("wire_decode", WIRE_DECODE.read()),
        ("assembly_write", ASSEMBLY_WRITE.read()),
        ("directory_sync", DIRECTORY_SYNC.read()),
        ("receiver_space", RECEIVER_SPACE.read()),
        ("install", INSTALL.read()),
        ("ready", READY.read()),
        ("ready_intent", READY_INTENT.read()),
        ("intent", INTENT.read()),
        ("delivered", DELIVERED.read()),
        ("ack_receipts", ACK_RECEIPTS.read()),
        ("record_receipts", RECORD_RECEIPTS.read()),
        ("position", POSITION.read()),
        ("output_names", OUTPUT_NAMES.read()),
        ("kafka_produce", PRODUCE.read()),
        ("kafka_commit", COMMIT.read()),
        ("kafka_poll", POLL.read()),
        ("object", OBJECT.read()),
        ("s3_put", S3_PUT.read()),
        ("s3_head", S3_HEAD.read()),
        ("s3_get", S3_GET.read()),
        ("output_prepare", OUTPUT.read()),
        ("assembly_sync", ASSEMBLY_SYNC.read()),
        ("assembly_hash", ASSEMBLY_HASH.read()),
        ("output_copy", OUTPUT_COPY.read()),
        ("output_sync", OUTPUT_SYNC.read()),
        ("output_hash", OUTPUT_HASH.read()),
        ("sender_scan", SENDER_SCAN.read()),
        ("sender_space", SENDER_SPACE.read()),
        ("sender_capture", SENDER_CAPTURE.read()),
        ("sender_hash", SENDER_HASH.read()),
        ("sender_read", SENDER_READ.read()),
        ("sender_verify", SENDER_VERIFY.read()),
        ("sender_kafka", SENDER_KAFKA.read()),
        ("sender_upload", SENDER_UPLOAD.read()),
        ("sender_marker", SENDER_MARKER.read()),
    ]
}

pub fn timings(j: &franzfer_state::Journal) -> serde_json::Value {
    #[cfg(target_os = "linux")]
    timer::trace::flush();
    let timing = j.timing();
    let mut values = phases(timing.read())
        .into_iter()
        .chain(timing.phases())
        .collect::<std::collections::BTreeMap<_, _>>();
    let [changed, unchanged] = timing.worker();
    values.insert("journal_changed", changed);
    values.insert("journal_unchanged", unchanged);
    values.insert("wire_value_bytes", (WIRE_BYTES.load(Relaxed), 0));
    values.insert("session_retries", (COUNTERS.retries.load(Relaxed), 0));
    for (name, count) in parallel_counts() {
        values.insert(name, (count.load(Relaxed), 0));
    }
    serde_json::json!(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn r6_03_http_distinguishes_stopped_dispatcher_and_unready_route() -> Result<()> {
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        async fn request(addr: SocketAddr, request: &str, status: u16) -> Result<String> {
            let mut socket = TcpStream::connect(addr).await?;
            socket
                .write_all(
                    format!("{request} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await?;
            let mut body = String::new();
            tokio::time::timeout(Duration::from_secs(5), socket.read_to_string(&mut body))
                .await??;
            assert!(
                body.starts_with(&format!("HTTP/1.1 {status} ")),
                "{request}: {body}"
            );
            Ok(body)
        }

        let h = Arc::new(Health {
            journal: Arc::default(),
            reserve: 100,
            disk: AtomicU64::new(101),
            start: Instant::now() - Duration::from_secs(121),
            last_tick: AtomicU64::new(0),
            ready: true.into(),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let app = routes(h.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        request(addr, "GET /live", 503).await?;
        request(addr, "GET /ready", 503).await?;
        h.ready(false);
        request(addr, "GET /live", 200).await?;
        request(addr, "GET /ready", 503).await?;
        h.ready(true);
        request(addr, "GET /ready", 200).await?;
        for disk in [100, 0, u64::MAX] {
            h.disk.store(disk, Relaxed);
            request(addr, "GET /live", 200).await?;
            request(addr, "GET /ready", 503).await?;
            let body = request(addr, "GET /metrics", 200).await?;
            assert!(body.contains("franzfer_ready 0\n"));
            assert!(body.contains("franzfer_spool_headroom_bytes "));
            assert_eq!(
                body.contains("franzfer_disk_headroom_bytes NaN"),
                disk == u64::MAX
            );
        }
        h.disk.store(101, Relaxed);
        request(addr, "GET /ready", 200).await?;
        request(addr, "POST /metrics", 405).await?;
        request(addr, "GET /drain", 404).await?;
        request(addr, "POST /retry", 404).await?;
        server.abort();
        Ok(())
    }

    #[test]
    fn status_reports_journal_and_object_phases() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let j = franzfer_state::Journal::create(&dir.path().join("db"), "timings")?;
        j.ack_batch(vec![[0; 16]])?;
        let snapshot = timings(&j);
        for (name, expected) in j.timing().phases() {
            assert_eq!(snapshot[name], serde_json::json!(expected));
        }
        assert_eq!(snapshot["journal_commit"][0], 1);
        for name in ["s3_put", "s3_head", "s3_get"] {
            assert_eq!(snapshot[name].as_array().map(Vec::len), Some(2));
        }
        Ok(())
    }

    #[tokio::test]
    async fn readiness_changes_without_liveness_loss() -> Result<()> {
        let h = start(None, Arc::default(), std::env::temp_dir(), 0).await?;
        assert!(!h.available());
        assert!(h.fresh());
        h.ready(true);
        assert!(metrics(State(h.clone())).await.contains("franzfer_ready 1"));
        let body = metrics(State(h.clone())).await;
        assert!(body.contains("franzfer_phase_seconds_total{phase=\"journal\"} 0.000000000"));
        assert_eq!(
            body.matches("franzfer_phase_calls_total{").count(),
            phases((0, 0)).len() + h.journal.phases().len()
        );
        assert!(body.contains("franzfer_phase_seconds_total{phase=\"sender_capture\"}"));
        assert!(body.contains("franzfer_phase_seconds_total{phase=\"journal_commit\"}"));
        h.disk.store(0, Relaxed);
        assert!(h.fresh() && !h.available());
        h.disk.store(u64::MAX, Relaxed);
        assert!(
            metrics(State(h.clone()))
                .await
                .contains("franzfer_disk_headroom_bytes NaN")
        );
        h.ready(false);
        assert!(h.fresh() && !h.available());
        assert!(
            start(
                Some("0.0.0.0:0".parse()?),
                Arc::default(),
                std::env::temp_dir(),
                0
            )
            .await
            .is_err()
        );
        Ok(())
    }
}
