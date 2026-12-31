use crate::{Error, Journal, Result};

/// SQLite's own allocator accounting for the whole OS process. No writer job
/// is queued on scrape, including when a remote persistence call is in flight.
pub fn sqlite_memory_bytes() -> i64 {
    // SAFETY: sqlite3_memory_used has no arguments or connection lifetime.
    unsafe { rusqlite::ffi::sqlite3_memory_used() }
}

impl Journal {
    /// Ask the SQLite pager to evict unpinned pages on its own thread.
    pub fn release_cache(&self) -> Result<()> {
        if self.is_remote() {
            return Ok(());
        }
        self.call(|db| {
            db.execute_batch("PRAGMA shrink_memory")?;
            Ok(())
        })
    }

    /// Set the main database pager budget without changing the route, WAL or sync policy.
    pub fn set_cache_kib(&self, kib: u32) -> Result<()> {
        if !(128..=65536).contains(&kib) {
            return Err(Error::Conflict("invalid SQLite page cache budget"));
        }
        self.call(move |db| {
            let value = -i64::from(kib);
            db.pragma_update(None, "cache_size", value)?;
            let actual: i64 = db.pragma_query_value(None, "cache_size", |r| r.get(0))?;
            if actual != value {
                return Err(Error::Conflict("SQLite page cache setting unavailable"));
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn smaller_cache_preserves_full_sync_and_route() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("journal");
        let j = Journal::create(&path, "owner")?;
        assert!(j.set_cache_kib(127).is_err());
        assert!(j.set_cache_kib(65537).is_err());
        j.set_cache_kib(512)?;
        assert_eq!(j.settings()?, ("wal".into(), 2, true));
        assert!(j.bind_route("r", 1, [5; 32])?);
        j.release_cache()?;
        assert_eq!(j.settings()?, ("wal".into(), 2, true));
        assert!(sqlite_memory_bytes() > 0);
        drop(j);
        let reopened = Journal::open(&path, "owner")?;
        reopened.set_cache_kib(1024)?;
        assert!(!reopened.bind_route("r", 1, [5; 32])?);
        Ok(())
    }
}
