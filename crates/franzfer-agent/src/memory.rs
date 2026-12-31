use franzfer_state::Journal;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

static RELEASES: AtomicU64 = AtomicU64::new(0);

struct Idle {
    since: Option<Instant>,
    changed: u64,
    interval: Duration,
}

impl Idle {
    fn due(&mut self, now: Instant, changed: u64) -> bool {
        if self.changed != changed {
            self.changed = changed;
            self.since = Some(now);
        }
        if self
            .since
            .is_some_and(|start| now.duration_since(start) >= self.interval)
        {
            self.since = None;
            return true;
        }
        false
    }
}

pub struct Reclaimer(Option<Idle>);

impl Reclaimer {
    pub fn new(interval: Option<u32>) -> Self {
        Self(interval.map(|s| Idle {
            since: Some(Instant::now()),
            changed: 0,
            interval: Duration::from_secs(u64::from(s)),
        }))
    }

    pub fn tick(&mut self, j: &Journal) -> anyhow::Result<()> {
        if let Some(idle) = &mut self.0
            && idle.due(Instant::now(), j.timing().worker()[0].0)
        {
            j.release_cache()?;
            // SAFETY: glibc's process-wide allocator may return free pages.
            // No object pointers are passed or invalidated.
            #[cfg(all(target_os = "linux", target_env = "gnu"))]
            unsafe {
                libc::malloc_trim(0);
            }
            RELEASES.fetch_add(1, Relaxed);
        }
        Ok(())
    }
}

fn gauge(out: &mut String, name: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "# TYPE franzfer_{name} gauge\nfranzfer_{name} {value}");
}

#[cfg(target_os = "linux")]
fn process(out: &mut String, status: &str) {
    for (field, name, scale) in [
        ("RssAnon:", "process_anonymous_bytes", 1024),
        ("VmRSS:", "process_resident_bytes", 1024),
        ("Threads:", "process_threads", 1),
    ] {
        if let Some(value) = status
            .lines()
            .find_map(|line| line.strip_prefix(field))
            .and_then(|line| line.split_whitespace().next())
            .and_then(|val| val.parse::<u64>().ok())
            .and_then(|n| n.checked_mul(scale))
        {
            gauge(out, name, value);
        }
    }
}

pub(crate) fn metrics(out: &mut String, uses_sqlite: bool) {
    let _ = writeln!(
        out,
        "# TYPE franzfer_memory_releases_total counter\nfranzfer_memory_releases_total {}",
        RELEASES.load(Relaxed)
    );
    if uses_sqlite {
        gauge(
            out,
            "sqlite_memory_bytes",
            franzfer_state::sqlite_memory_bytes(),
        );
    }
    #[cfg(target_os = "linux")]
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        process(out, &status);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn release_once_per_idle_period() {
        let mut idle = super::Reclaimer::new(Some(10)).0.unwrap();
        let t = super::Instant::now();
        let at = |s| t + super::Duration::from_secs(s);
        assert!(!idle.due(at(0), 1));
        assert!(!idle.due(at(9), 2));
        assert!(!idle.due(at(18), 2));
        assert!(idle.due(at(19), 2));
        assert!(!idle.due(at(200), 2));
        assert!(!idle.due(at(201), 3));
        assert!(idle.due(at(212), 3));
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn units_and_missing_values() {
        let mut out = String::new();
        super::process(&mut out, "VmRSS: 123 kB\nRssAnon: 2 kB\nThreads: 8\n");
        assert!(out.contains("resident_bytes 125952\n"));
        assert!(out.contains("anonymous_bytes 2048\n"));
        assert!(out.contains("process_threads 8\n"));
        out.clear();
        super::process(&mut out, "RssAnon: n/a\n");
        assert!(out.is_empty());
    }
}
