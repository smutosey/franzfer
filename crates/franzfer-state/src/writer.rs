use crate::{Error, Result};
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior};
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::{
    path::Path,
    sync::mpsc::{self, SyncSender},
    thread,
    time::Instant,
};

type Job = Box<dyn FnOnce(&mut Worker<'_>) + Send>;

#[derive(Default)]
struct Phase {
    calls: AtomicU64,
    ns: AtomicU64,
}

impl Phase {
    fn start(&self) -> Span<'_> {
        Span(self, Instant::now())
    }

    fn record(&self, start: Instant) -> u64 {
        let ns = start.elapsed().as_nanos() as u64;
        self.ns.fetch_add(ns, Relaxed);
        self.calls.fetch_add(1, Relaxed);
        ns
    }

    fn read(&self) -> (u64, u64) {
        (self.calls.load(Relaxed), self.ns.load(Relaxed))
    }
}

struct Span<'a>(&'a Phase, Instant);

impl Drop for Span<'_> {
    fn drop(&mut self) {
        self.0.record(self.1);
    }
}

/// Counters can be observed without access to the connection or its work queue.
#[derive(Default)]
pub struct JournalTiming {
    remote: bool,
    calls: AtomicU64,
    elapsed_ns: AtomicU64,
    changed: AtomicU64,
    changed_ns: AtomicU64,
    unchanged_ns: AtomicU64,
    queue: Phase,
    begin: Phase,
    transaction: Phase,
    commit: Phase,
    #[cfg(target_os = "linux")]
    commit_trace: std::sync::OnceLock<fn(u64)>,
    autocommit: Phase,
    backend: Phase,
}
impl JournalTiming {
    /// Optional benchmark sink. Reuse the exact duration counted by journal_commit.
    #[cfg(target_os = "linux")]
    pub fn trace_commits(&self, sink: fn(u64)) {
        let _ = self.commit_trace.set(sink);
    }

    pub fn uses_sqlite(&self) -> bool {
        !self.remote
    }

    pub fn read(&self) -> (u64, u64) {
        (self.calls.load(Relaxed), self.elapsed_ns.load(Relaxed))
    }

    /// Counts and cumulative nanoseconds. Queue includes blocked sends.
    /// BEGIN, body and commit are distinct intervals of explicit transactions.
    /// Single-statement writes include SQLite's implicit commit and any
    /// follow-up checks in the same job. Failed attempts also contribute.
    /// These are subsets of caller time, not an exhaustive decomposition.
    pub fn phases(&self) -> [(&'static str, (u64, u64)); 6] {
        [
            ("journal_queue", self.queue.read()),
            ("journal_begin", self.begin.read()),
            ("journal_transaction", self.transaction.read()),
            ("journal_commit", self.commit.read()),
            ("journal_autocommit", self.autocommit.read()),
            ("journal_backend", self.backend.read()),
        ]
    }
    /// Time inside the worker, split by SQLite's total_changes delta.
    /// This classifies jobs, not statements or durable commits.
    pub fn worker(&self) -> [(u64, u64); 2] {
        let changed = self.changed.load(Relaxed);
        [
            (changed, self.changed_ns.load(Relaxed)),
            (
                self.calls.load(Relaxed).saturating_sub(changed),
                self.unchanged_ns.load(Relaxed),
            ),
        ]
    }
}

/// Keep the original SQL and rollback paths. Only this wrapper has mutable
/// access to the connection, so both transaction constructors are timed.
pub(crate) struct Worker<'a> {
    projection: Option<crate::backend::Projection>,
    offsets_only: bool,
    local_receipts: bool,
    db: &'a mut Connection,
    timing: &'a JournalTiming,
}

impl Deref for Worker<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.db
    }
}

impl Worker<'_> {
    pub(crate) fn local_sqlite(&self) -> bool {
        !self.offsets_only && self.projection.is_none()
    }

    pub(crate) fn require_full(&self) -> Result<()> {
        if !self.local_sqlite() || settings(self)?.1 != 2 {
            return Err(Error::Conflict("operation requires SQLite FULL"));
        }
        Ok(())
    }

    pub(crate) fn ensure_history_backend(&self, ttl: Option<u32>) -> Result<()> {
        if self.offsets_only && ttl.is_none() {
            Ok(())
        } else {
            Err(Error::Conflict(
                "history policy incompatible with journal backend",
            ))
        }
    }

    pub(crate) fn transaction(&mut self) -> rusqlite::Result<TimedTransaction<'_>> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    pub(crate) fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> rusqlite::Result<TimedTransaction<'_>> {
        let tx = {
            let _begin = self.timing.begin.start();
            self.db.transaction_with_behavior(behavior)?
        };
        Ok(TimedTransaction {
            body: self.timing.transaction.start(),
            tx,
            timing: self.timing,
            local_receipts: self.local_receipts,
        })
    }
}

pub(crate) struct TimedTransaction<'a> {
    // Drop the body timer before an implicit rollback on early return.
    body: Span<'a>,
    tx: Transaction<'a>,
    timing: &'a JournalTiming,
    pub(crate) local_receipts: bool,
}

impl<'a> Deref for TimedTransaction<'a> {
    type Target = Transaction<'a>;
    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

impl TimedTransaction<'_> {
    pub(crate) fn commit(self) -> rusqlite::Result<()> {
        drop(self.body);
        let start = Instant::now();
        let result = self.tx.commit();
        let _ns = self.timing.commit.record(start);
        #[cfg(target_os = "linux")]
        if let Some(record) = self.timing.commit_trace.get() {
            record(_ns);
        }
        result
    }
}

/// Valkey serializes transactions directly. Local databases use a writer queue.
pub struct Journal {
    remote_state: Option<std::sync::Mutex<crate::remote::Engine>>,
    // Drop runs after joining the worker, so SQLite has closed its file even
    // on Windows before we remove the disposable projection.
    pub(crate) scratch: Option<crate::backend::scratch::FileGuard>,
    timing: Arc<JournalTiming>,
    jobs: Option<SyncSender<Job>>,
    writer: Option<thread::JoinHandle<()>>,
}

impl Drop for Journal {
    fn drop(&mut self) {
        drop(self.jobs.take());
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

impl Journal {
    pub(crate) fn open_remote(
        id: &str,
        create: bool,
        store: Box<dyn crate::backend::Store>,
    ) -> Result<Self> {
        let engine = crate::remote::Engine::open(id, create, store)?;
        Ok(Self {
            remote_state: Some(std::sync::Mutex::new(engine)),
            scratch: None,
            timing: Arc::new(JournalTiming {
                remote: true,
                ..Default::default()
            }),
            jobs: None,
            writer: None,
        })
    }

    pub(crate) fn is_remote(&self) -> bool {
        self.remote_state.is_some()
    }

    pub(crate) fn remote<T>(
        &self,
        f: impl FnOnce(&mut crate::remote::Tx<'_>) -> Result<T>,
    ) -> Result<T> {
        let start = Instant::now();
        let mut engine = self
            .remote_state
            .as_ref()
            .ok_or(Error::Stopped)?
            .lock()
            .map_err(|_| Error::Stopped)?;
        let t = &self.timing;
        t.queue.record(start);
        let begin = Instant::now();
        let (result, changed) = engine.run(f, || t.backend.start());
        t.transaction.record(begin);
        self.record_job(start, begin.elapsed(), changed);
        result
    }

    fn record_job(&self, start: Instant, worker: std::time::Duration, changed: bool) {
        let ns = worker.as_nanos() as u64;
        if changed {
            self.timing.changed.fetch_add(1, Relaxed);
            self.timing.changed_ns.fetch_add(ns, Relaxed);
        } else {
            self.timing.unchanged_ns.fetch_add(ns, Relaxed);
        }
        self.timing.calls.fetch_add(1, Relaxed);
        self.timing
            .elapsed_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
    }

    pub fn create(path: &Path, id: &str) -> Result<Self> {
        Self::start(path, id, true, false)
    }
    pub fn open(path: &Path, id: &str) -> Result<Self> {
        Self::start(path, id, false, false)
    }
    /// WAL NORMAL permits loss of recent transactions after an OS or power failure.
    pub fn open_process_durable(path: &Path, id: &str) -> Result<Self> {
        Self::start(path, id, false, true)
    }
    /// Keep receiver evidence locally without scheduling network receipts.
    /// Apply after route verification on every open, before sharing the journal.
    /// Existing delivery obligations must never be silently discarded.
    pub fn disable_receipts(&mut self) -> Result<()> {
        if self.is_remote() {
            return Err(Error::Conflict("local receipts require SQLite FULL"));
        }
        self.call(|db| {
            if db.offsets_only || db.projection.is_some() || settings(db)?.1 != 2 {
                return Err(Error::Conflict("local receipts require SQLite FULL"));
            }
            let pending: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM outbox WHERE ack=0)",
                [],
                |row| row.get(0),
            )?;
            if pending {
                return Err(Error::Conflict(
                    "cannot disable receipts with pending events",
                ));
            }
            db.local_receipts = true;
            Ok(())
        })
    }

    pub fn sqlite_version(&self) -> &'static str {
        if self.is_remote() {
            return "unused";
        }
        rusqlite::version()
    }

    fn start(path: &Path, id: &str, create: bool, process_only: bool) -> Result<Self> {
        if id.trim().is_empty() {
            return Err(Error::Conflict("empty storage ID"));
        }
        if rusqlite::version_number() < 3_051_003 {
            return Err(Error::Conflict("SQLite 3.51.3 or later required"));
        }
        if create {
            std::fs::File::create_new(path)?;
        }
        let mut db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.busy_timeout(std::time::Duration::from_secs(3))?;
        let schema: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if create {
            if schema != 0 {
                return Err(Error::Conflict("existing schema"));
            }
            let tx = db.transaction()?;
            tx.execute_batch(include_str!("../migrations/001.sql"))?;
            tx.execute("INSERT INTO storage VALUES(1,?1)", [id])?;
            tx.commit()?;
        } else {
            if !(1..=5).contains(&schema) {
                return Err(Error::Conflict("unsupported schema"));
            }
            let actual: String =
                db.query_row("SELECT id FROM storage WHERE singleton=1", [], |r| r.get(0))?;
            if actual != id {
                return Err(Error::Conflict("wrong storage ID"));
            }
        }
        if schema < 5 {
            let tx = db.transaction()?;
            if schema < 2 {
                tx.execute_batch(include_str!("../migrations/002.sql"))?;
            }
            if schema < 3 {
                tx.execute_batch(include_str!("../migrations/003.sql"))?;
            }
            if schema < 4 {
                tx.execute_batch(include_str!("../migrations/004.sql"))?;
            }
            tx.execute_batch(include_str!("../migrations/005.sql"))?;
            tx.commit()?;
        }
        let check: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        if check != "ok" {
            return Err(Error::Conflict("journal integrity check failed"));
        }
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        if process_only {
            db.execute_batch("PRAGMA synchronous=NORMAL;")?;
        }
        if settings(&db)? != ("wal".into(), if process_only { 1 } else { 2 }, true) {
            return Err(Error::Conflict("journal durability settings unavailable"));
        }
        Self::launch(db, None, false)
    }

    pub(crate) fn launch(
        mut db: Connection,
        projection: Option<crate::backend::Projection>,
        offsets_only: bool,
    ) -> Result<Self> {
        let (jobs, rx) = mpsc::sync_channel::<Job>(64);
        let timing = Arc::new(JournalTiming::default());
        let counters = Arc::clone(&timing);
        let writer = thread::Builder::new()
            .name("franzfer-journal".into())
            .spawn(move || {
                let mut worker = Worker {
                    offsets_only,
                    local_receipts: false,
                    db: &mut db,
                    projection,
                    timing: &counters,
                };
                for job in rx {
                    job(&mut worker);
                }
            })?;
        Ok(Self {
            remote_state: None,
            scratch: None,
            timing,
            jobs: Some(jobs),
            writer: Some(writer),
        })
    }

    /// Completed calls and caller wait time including queueing, SQL and sync.
    pub fn timing(&self) -> Arc<JournalTiming> {
        Arc::clone(&self.timing)
    }

    pub fn settings(&self) -> Result<(String, i64, bool)> {
        if self.is_remote() {
            return self.remote(|_| Ok(("valkey".into(), 0, false)));
        }
        self.call(|db| settings(db))
    }

    pub(crate) fn autocommit<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.call(move |db| {
            let _span = db.timing.autocommit.start();
            f(db)
        })
    }

    pub(crate) fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Worker<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let start = Instant::now();
        let (tx, rx) = mpsc::sync_channel(1);
        let queued = Instant::now();
        self.jobs
            .as_ref()
            .ok_or(Error::Stopped)?
            .send(Box::new(move |db| {
                db.timing.queue.record(queued);
                let before = db.total_changes();
                let running = Instant::now();
                let mut result = if db.projection.as_ref().is_some_and(|p| !p.available()) {
                    Err(Error::Stopped)
                } else {
                    f(db)
                };
                if db.total_changes() != before
                    && let Some(p) = &mut db.projection
                    && p.available()
                {
                    let _span = db.timing.backend.start();
                    if let Err(e) = p.persist(db.db) {
                        result = Err(e);
                    }
                }
                let _ = tx.send((result, running.elapsed(), db.total_changes() != before));
            }))
            .map_err(|_| Error::Stopped)?;
        let (result, worker, changed) = rx.recv().map_err(|_| Error::Stopped)?;
        self.record_job(start, worker, changed);
        result
    }
}

fn settings(db: &Connection) -> Result<(String, i64, bool)> {
    Ok((
        db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?,
        db.query_row("PRAGMA synchronous", [], |r| r.get(0))?,
        db.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?,
    ))
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn trace_reports_the_same_duration_as_the_commit_counter() -> Result<()> {
    static OBSERVED: AtomicU64 = AtomicU64::new(u64::MAX);
    let dir = tempfile::tempdir()?;
    let journal = Journal::create(&dir.path().join("journal"), "test")?;
    let timing = journal.timing();
    timing.trace_commits(|ns| OBSERVED.store(ns, Relaxed));
    journal.call(|db| {
        db.transaction()?.commit()?;
        Ok(())
    })?;
    assert_eq!(timing.commit.read(), (1, OBSERVED.load(Relaxed)));
    Ok(())
}
