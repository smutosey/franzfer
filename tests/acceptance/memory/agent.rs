// Test-only, injected into a disposable Linux build. Never part of the service CLI.
fn qa_checkpoint(c: &Config, j: &Journal) -> Result<bool> {
    let path = c.state.join("measure.req");
    if !path.try_exists()? {
        return Ok(false);
    }
    let request = std::fs::read_to_string(&path)?;
    let op = request.trim();
    if op == "reopen" {
        std::fs::rename(path, c.state.join("measure.reopen"))?;
        return Ok(true);
    }
    let (sqlite, cache, budget, pages) = j.qa_memory(op == "shrink")?;
    if op == "trim" {
        unsafe { libc::malloc_trim(0); }
    }
    let heap = unsafe { libc::mallinfo2() };
    let status = std::fs::read_to_string("/proc/self/status")?;
    let field = |key: &str| status.lines().find_map(|line| line.strip_prefix(key))
        .unwrap().split_whitespace().next().unwrap().parse::<u64>().unwrap();
    let result = serde_json::json!({
        "pid":std::process::id(),"sqlite":sqlite,"cache":cache,"budget":budget,"pages":pages,
        "used":heap.uordblks,"free":heap.fordblks,"maps":heap.hblkhd,
        "anon_kib":field("RssAnon:"),"threads":field("Threads:"),
        "fds":std::fs::read_dir("/proc/self/fd")?.count()
    });
    let tmp = c.state.join("measure.tmp");
    std::fs::write(&tmp, result.to_string())?;
    std::fs::remove_file(path)?;
    std::fs::rename(tmp,c.state.join("measure.json"))?;
    Ok(false)
}
