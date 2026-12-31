//! Run only at a clean Kafka boundary. Never touch files or broker positions.
use crate::config::Config;
use anyhow::Result;
use franzfer_state::{HistoryPolicy, Journal};
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

static RETIRED: AtomicU64 = AtomicU64::new(0);
static FAILURES: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
pub struct Maintenance {
    next: Option<Instant>,
}

impl Maintenance {
    pub fn run(&mut self, c: &Config, j: &Journal) -> Result<()> {
        if (c.offsets_history_files.is_none() && c.valkey_history_ttl_secs.is_none())
            || self.next.is_some_and(|t| t > Instant::now())
        {
            return Ok(());
        }
        let cutoff_ms = c
            .valkey_active_retention_secs
            .map(|s| crate::now().saturating_sub(u64::from(s) * 1000))
            .unwrap_or(u64::MAX);
        let start = Instant::now();
        // Yield regularly even when resuming a large backlog. A single remote
        // write may take longer, in which case it must reach a known outcome.
        for _ in 0..16 {
            let count = j
                .retire_history(HistoryPolicy {
                    recipient: c.recipient.is_some(),
                    archived: c.archive_dir.is_some(),
                    recipients: c.recipients.len(),
                    cutoff_ms,
                    keep: c.offsets_history_files.unwrap_or(0),
                    ttl_secs: c.valkey_history_ttl_secs,
                })
                .inspect_err(|_| {
                    FAILURES.fetch_add(1, Relaxed);
                })?;
            if count == 0 {
                self.next = Some(Instant::now() + Duration::from_secs(1));
                break;
            }
            RETIRED.fetch_add(count as u64, Relaxed);
            if start.elapsed() >= Duration::from_millis(25) || c.offsets_history_files.is_some() {
                break;
            }
        }
        Ok(())
    }
}

pub fn metrics(out: &mut String) {
    for (name, value) in [
        ("retired_transfers", &RETIRED),
        ("history_errors", &FAILURES),
    ] {
        let _ = writeln!(
            out,
            "# TYPE franzfer_{name}_total counter\nfranzfer_{name}_total {}",
            value.load(Relaxed)
        );
    }
}
