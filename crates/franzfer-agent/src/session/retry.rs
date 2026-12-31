//! One backoff timer per worker. Only failed sessions write a deadline.
use crate::{
    config::{Config, JournalBackend, Mode},
    fs, now, telemetry,
};
use anyhow::{Result, ensure};
use std::{
    io::Read,
    path::PathBuf,
    time::{Duration, Instant},
};

// Each worker owns a single route. These counters advance only on confirmed
// file outcomes, independently of whether a metrics listener is configured.
// Polling the same bad record or reconnecting without work is not progress.
pub(super) fn completed_files() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        telemetry::COUNTERS.published.load(Relaxed),
        telemetry::COUNTERS.delivered.load(Relaxed),
    )
}

fn retry_seconds(previous: u64, progress: bool, jitter: u64) -> u64 {
    if progress || previous == 0 {
        return 1;
    }
    let ceiling = (previous * 2).min(60);
    // Keep retries bounded and stagger simultaneous failures across routes.
    ceiling - jitter % (1 + ceiling / 4)
}

#[derive(Default)]
pub(super) struct Schedule {
    path: Option<PathBuf>,
    seconds: u64,
    wake: Option<Instant>,
    saved: bool,
}

impl Schedule {
    pub fn open(c: &Config) -> Result<Self> {
        if c.mode != Mode::KafkaOnly
            || c.journal_backend != JournalBackend::Sqlite
            || c.process_durability
        {
            return Ok(Self::default());
        }
        Self::load(c.state.join("stage/retry.v1"), now())
    }

    fn load(path: PathBuf, clock_ms: u64) -> Result<Self> {
        let mut schedule = Self::default();
        if path.try_exists()? {
            let mut f = fs::regular(&path)?;
            ensure!(fs::single_link_len(&f)? == 16, "invalid retry marker");
            let mut word = [0; 8];
            f.read_exact(&mut word)?;
            let seconds = u64::from_be_bytes(word);
            ensure!((1..=60).contains(&seconds), "invalid retry interval");
            f.read_exact(&mut word)?;
            // A backward wall-clock adjustment cannot extend a single pause.
            let left = u64::from_be_bytes(word)
                .saturating_sub(clock_ms)
                .min(seconds * 1000);
            schedule.seconds = if left > 0 { seconds } else { 0 };
            schedule.wake = Some(Instant::now() + Duration::from_millis(left));
            schedule.saved = true;
        }
        schedule.path = Some(path);
        Ok(schedule)
    }

    pub fn remaining(&self) -> Option<Duration> {
        self.wake
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    pub fn pause(&mut self, progress: bool) -> u64 {
        self.seconds = retry_seconds(
            self.seconds,
            progress,
            u64::from(franzfer_core::new_id()[0]),
        );
        self.wake = Some(Instant::now() + Duration::from_secs(self.seconds));
        if let Some(path) = &self.path {
            let until = now().saturating_add(self.seconds * 1000);
            let record = [self.seconds.to_be_bytes(), until.to_be_bytes()].concat();
            // The same disk fault may have caused the session to pause. Keep
            // the in-process timer even if no durable space remains.
            self.saved = fs::save_new(path, &record).is_ok();
            if !self.saved {
                telemetry::retry_not_saved();
            }
        }
        self.seconds
    }

    pub fn elapsed(&mut self) -> Result<()> {
        if self.saved
            && let Some(path) = &self.path
        {
            std::fs::remove_file(path)?;
        }
        self.saved = false;
        self.wake = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r3_07_restart_honors_only_the_remaining_retry_interval() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("retry.v1");
        let mut initial = Schedule::load(path.clone(), now())?;
        assert!(initial.remaining().is_none());
        assert_eq!(initial.pause(false), 1);
        assert!(initial.saved);
        drop(initial);
        let mut active = Schedule::load(path.clone(), 0)?;
        assert_eq!(active.seconds, 1);
        assert!(active.remaining().unwrap() <= Duration::from_secs(1));
        active.elapsed()?;
        assert!(!path.try_exists()?);
        assert_eq!(active.pause(false), 2);
        let mut expired = Schedule::load(path.clone(), u64::MAX)?;
        assert_eq!(expired.remaining(), Some(Duration::ZERO));
        expired.elapsed()?;
        assert_eq!(expired.pause(false), 1);
        expired.elapsed()?;
        std::fs::write(&path, [0; 16])?;
        assert!(Schedule::load(path.clone(), 0).is_err());
        assert!(path.exists());
        Ok(())
    }

    #[test]
    fn r3_07_retry_delay_resets_after_file_progress_and_stays_bounded() {
        for jitter in 0..=255 {
            let mut wait = 0;
            for _ in 0..20 {
                wait = retry_seconds(wait, false, jitter);
                assert!((1..=60).contains(&wait));
            }
            assert!(wait >= 45);
            assert_eq!(retry_seconds(wait, true, jitter), 1);
            assert_eq!(retry_seconds(1, false, jitter), 2);
        }
        assert_ne!(retry_seconds(30, false, 1), retry_seconds(30, false, 2));
    }
}
