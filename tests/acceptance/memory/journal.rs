// Appended only to the temporary copy of writer.rs by build.sh.
impl Journal {
    pub fn qa_memory(&self, shrink: bool) -> Result<(i64, i32, i64, i64)> {
        self.call(move |db| {
            use rusqlite::ffi;
            if shrink {
                db.execute_batch("PRAGMA shrink_memory")?;
            }
            let mut used = 0;
            let mut peak = 0;
            // Run on the single owner thread without handing the raw handle to another task.
            let rc = unsafe {
                ffi::sqlite3_db_status(db.handle(), ffi::SQLITE_DBSTATUS_CACHE_USED,
                    &mut used, &mut peak, 0)
            };
            assert_eq!(rc, ffi::SQLITE_OK);
            let budget = db.query_row("PRAGMA cache_size", [], |row| row.get(0))?;
            let pages = db.query_row("PRAGMA page_count", [], |row| row.get(0))?;
            Ok((unsafe { ffi::sqlite3_memory_used() }, used, budget, pages))
        })
    }
}
