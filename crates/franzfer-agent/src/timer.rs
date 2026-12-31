use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

pub struct Timer {
    #[cfg(target_os = "linux")]
    name: &'static str,
    calls: AtomicU64,
    ns: AtomicU64,
    bins: [AtomicU64; LIMITS.len() + 1],
    in_flight: AtomicU64,
}
const LIMITS: [u64; 13] = [
    100, 500, 1000, 5000, 10000, 50000, 100000, 500000, 1000000, 5000000, 15000000, 60000000,
    300000000,
];
pub(super) static HISTOGRAMS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
impl Timer {
    pub(super) const fn new(_name: &'static str) -> Self {
        Self {
            #[cfg(target_os = "linux")]
            name: _name,
            calls: AtomicU64::new(0),
            ns: AtomicU64::new(0),
            bins: [const { AtomicU64::new(0) }; LIMITS.len() + 1],
            in_flight: AtomicU64::new(0),
        }
    }
    pub fn start(&self) -> Guard<'_> {
        self.in_flight.fetch_add(1, Relaxed);
        Guard(self, Instant::now())
    }
    pub fn read(&self) -> (u64, u64) {
        (self.calls.load(Relaxed), self.ns.load(Relaxed))
    }

    pub(super) fn histogram(&self, phase: &str, out: &mut String) {
        out.push_str(&format!(
            "franzfer_phase_active{{phase=\"{phase}\"}} {}\n",
            self.in_flight.load(Relaxed)
        ));
        let mut count = 0;
        for (i, bin) in self.bins.iter().enumerate() {
            count += bin.load(Relaxed);
            let le = LIMITS
                .get(i)
                .map_or_else(|| "+Inf".to_owned(), |us| (*us as f64 / 1e6).to_string());
            out.push_str(&format!(
                "franzfer_phase_duration_seconds_bucket{{phase=\"{phase}\",le=\"{le}\"}} {count}\n"
            ));
        }
        let ns = self.ns.load(Relaxed);
        out.push_str(&format!("franzfer_phase_duration_seconds_count{{phase=\"{phase}\"}} {count}\nfranzfer_phase_duration_seconds_sum{{phase=\"{phase}\"}} {}.{:09}\n",ns/1_000_000_000,ns%1_000_000_000));
    }

    fn record(&self, ns: u64) {
        let index = LIMITS.partition_point(|us| *us * 1000 < ns);
        self.bins[index].fetch_add(1, Relaxed);
    }
}
pub struct Guard<'a>(&'a Timer, Instant);
impl Drop for Guard<'_> {
    fn drop(&mut self) {
        let ns = self.1.elapsed().as_nanos() as u64;
        self.0.in_flight.fetch_sub(1, Relaxed);
        if HISTOGRAMS.load(Relaxed) {
            self.0.record(ns);
        }
        self.0.calls.fetch_add(1, Relaxed);
        self.0.ns.fetch_add(ns, Relaxed);
        #[cfg(target_os = "linux")]
        trace::record(self.0.name, ns);
    }
}
pub static S3_PUT: Timer = Timer::new("s3_put");
pub static S3_HEAD: Timer = Timer::new("s3_head");
pub static S3_GET: Timer = Timer::new("s3_get");

#[test]
fn histogram_is_cumulative_and_closed_at_boundaries() {
    let timer = Timer::new("test");
    timer.record(100_000);
    timer.record(100_001);
    timer.record(u64::MAX);
    let mut out = String::new();
    timer.histogram("test", &mut out);
    for (limit, n) in [("0.0001", 1), ("0.0005", 2), ("+Inf", 3)] {
        assert!(out.contains(&format!("le=\"{limit}\"}} {n}\n")));
    }
    assert!(out.contains("count{phase=\"test\"} 3\n"));
}

// Benchmark only. Use Linux CLOCK_MONOTONIC to align both processes with
// the independent observer. Never write paths, message contents or IDs.
#[cfg(target_os = "linux")]
pub mod trace {
    use std::{
        fs::File,
        io::{BufWriter, Write},
        sync::{Mutex, OnceLock},
    };
    static LOG: OnceLock<Mutex<BufWriter<File>>> = OnceLock::new();

    pub fn init(journal: &franzfer_state::JournalTiming) -> std::io::Result<()> {
        if std::env::var_os("FRANZFER_BENCH_TRACE").as_deref() == Some("1".as_ref()) {
            let file = File::create_new("phases.trace")?;
            LOG.set(Mutex::new(BufWriter::with_capacity(65536, file)))
                .expect("single initialization");
            journal.trace_commits(|ns| record("journal_commit", ns));
        }
        Ok(())
    }

    pub fn record(name: &str, ns: u64) {
        let Some(log) = LOG.get() else { return };
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: ts is initialized writable storage for a timespec.
        if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) } == 0
            && let Ok(mut writer) = log.lock()
        {
            let end = ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64;
            let _ = writeln!(writer, "{name} {end} {ns}");
        }
    }

    pub fn flush() {
        if let Some(log) = LOG.get()
            && let Ok(mut writer) = log.lock()
        {
            let _ = writer.flush();
        }
    }
}
