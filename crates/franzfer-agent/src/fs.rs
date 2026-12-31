use anyhow::{Context, Result, bail, ensure};
use franzfer_core::{new_id, sha256};
use std::{
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
};

#[cfg(test)]
mod crash;
#[cfg(test)]
mod ownership;

pub fn separate(a: &Path, b: &Path) -> Result<()> {
    let normal = |p: &Path| PathBuf::from(p.to_string_lossy().to_lowercase());
    let (a, b) = (normal(a), normal(b));
    ensure!(
        !a.starts_with(&b) && !b.starts_with(&a),
        "overlapping roots"
    );
    Ok(())
}
pub fn name(s: &str) -> Result<()> {
    let stem = s
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end()
        .to_ascii_uppercase();
    ensure!(
        !s.is_empty()
            && s.len() <= 255
            && !s.starts_with('.')
            && !s.ends_with(['.', ' '])
            && !s.contains(['/', '\\', ':', '*', '?', '"', '<', '>', '|'])
            && !s.chars().any(char::is_control)
            && !matches!(&*stem, "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
            && !["COM", "LPT"]
                .iter()
                .any(|p| stem
                    .strip_prefix(p)
                    .is_some_and(|x| x.chars().count() == 1 && x.chars().all(char::is_numeric))),
        "unsafe filename"
    );
    Ok(())
}
fn check_node(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    ensure!(!meta.is_symlink(), "link rejected");
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        ensure!(
            meta.file_attributes() & 0x400 == 0,
            "reparse point rejected"
        );
    }
    Ok(())
}
pub fn root(p: &Path) -> Result<()> {
    for node in p.ancestors() {
        check_node(node)?;
    }
    ensure!(p.is_dir(), "expected directory");
    Ok(())
}
pub fn regular(p: &Path) -> Result<File> {
    check_node(p)?;
    let mut op = OpenOptions::new();
    op.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        op.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        op.custom_flags(0x00200000);
    }
    let f = op.open(p)?;
    ensure!(f.metadata()?.is_file(), "not a regular file");
    Ok(f)
}

/// Check the open handle, not a second lookup of its name.
pub(crate) fn single_link_len(file: &File) -> Result<u64> {
    let meta = file.metadata()?;
    ensure!(meta.is_file(), "not a regular file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(meta.nlink() == 1, "hard-linked file rejected");
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT, GetFileInformationByHandle,
        };
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: file owns the live handle and info is an exclusive output.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        ensure!(
            info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT == 0,
            "reparse point rejected"
        );
        ensure!(info.nNumberOfLinks == 1, "hard-linked file rejected");
    }
    Ok(meta.len())
}

/// Keep the legacy marker for older agents and tools. Protect the directory
/// independently so replacing the marker cannot create a second owner.
pub struct DirectoryLock {
    marker: File,
    _directory: File,
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = self.marker.unlock();
        #[cfg(unix)]
        let _ = self._directory.unlock();
    }
}

pub fn lock(dir: &Path) -> Result<DirectoryLock> {
    root(dir)?;
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // BACKUP_SEMANTICS | OPEN_REPARSE_POINT, no FILE_SHARE_DELETE.
        options.custom_flags(0x02000000 | 0x00200000).share_mode(3);
    }
    let directory = options.open(dir)?;
    ensure!(directory.metadata()?.is_dir(), "expected directory");
    #[cfg(unix)]
    directory.try_lock().context("directory already owned")?;
    let path = dir.join(".franzfer.lock");
    if path.try_exists()? {
        check_node(&path)?;
    }
    let mut op = OpenOptions::new();
    op.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        op.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        op.custom_flags(0x00200000).share_mode(3);
    }
    let f = op.open(path)?;
    single_link_len(&f)?;
    f.try_lock().context("directory already owned")?;
    Ok(DirectoryLock {
        marker: f,
        _directory: directory,
    })
}

/// Archive writes are performed by the ordered owner, never by preparation workers.
pub fn lock_archive(c: &crate::config::Config) -> Result<Option<DirectoryLock>> {
    let Some(dir) = c.archive_root() else {
        return Ok(None);
    };
    root(dir)?;
    let canonical = dir.canonicalize()?;
    for protected in [&c.state, &c.exchange] {
        separate(&canonical, &protected.canonicalize()?)?;
    }
    Ok(Some(lock(dir)?))
}

// One route per executable. Configure before starting any workers.
static PROCESS_DURABILITY: std::sync::OnceLock<()> = std::sync::OnceLock::new();
pub fn enable_process_durability() -> Result<()> {
    PROCESS_DURABILITY
        .set(())
        .map_err(|_| anyhow::anyhow!("already configured"))
}
pub fn force_storage() -> bool {
    PROCESS_DURABILITY.get().is_none()
}
pub fn sync(dir: &Path) -> Result<()> {
    if !force_storage() {
        return Ok(());
    }
    let _sync = crate::telemetry::DIRECTORY_SYNC.start();
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}
pub fn unique(dir: &Path) -> PathBuf {
    dir.join(format!(".{}.tmp", hex::encode(new_id())))
}
pub fn parent(p: &Path) -> Result<&Path> {
    p.parent().context("missing parent")
}
/// Check the actual directories, including nested mounts, before accepting work.
pub fn check_storage(
    state: &Path,
    exchange: &Path,
    receiver: bool,
    archive_local: bool,
) -> Result<()> {
    fn probe(from: &Path, to: &Path) -> Result<()> {
        root(from)?;
        root(to)?;
        let src = unique(from);
        let dst = unique(to);
        drop(File::create_new(&src)?);
        let linked = fs::hard_link(&src, &dst);
        let cleanup = fs::remove_file(&src);
        linked.context("storage requires hard links on the same filesystem")?;
        fs::remove_file(dst)?;
        cleanup?;
        Ok(())
    }
    if receiver {
        let inbox = state.join("inbox");
        probe(&state.join("stage"), &inbox)?;
        if archive_local {
            probe(&inbox, &state.join("archive"))?;
        }
        probe(&inbox, exchange)
    } else {
        probe(exchange, &state.join("spool"))
    }
}
pub fn install(src: &Path, dst: &Path) -> Result<()> {
    install_deferred(src, dst)?;
    sync_install(src, dst)
}
pub fn sync_install(src: &Path, dst: &Path) -> Result<()> {
    sync_capture(src, dst)
}
pub fn install_deferred(src: &Path, dst: &Path) -> Result<()> {
    let _timer = crate::telemetry::INSTALL.start();
    let d = parent(dst)?;
    root(d)?;
    let source_dir = parent(src)?;
    if source_dir != d {
        root(source_dir)?;
    }
    check_node(src)?;
    // A consumer may immediately collect dst. Never reopen it after publication.
    #[cfg(target_os = "linux")]
    {
        rename_new(src, dst).context("no-replace publication failed")?;
    }
    #[cfg(not(target_os = "linux"))]
    {
        fs::hard_link(src, dst).context("no-replace publication failed")?;
        sync(d)?;
        fs::remove_file(src)?;
    }
    Ok(())
}
#[cfg(target_os = "linux")]
fn clone_unavailable(error: &std::io::Error) -> bool {
    // Both descriptors are open regular files with the required access.
    // Some filesystems report EBADF for unsupported source reflinks.
    matches!(
        error.raw_os_error(),
        Some(
            libc::EOPNOTSUPP
                | libc::ENOTTY
                | libc::EXDEV
                | libc::EINVAL
                | libc::EBADF
                | libc::ENOSYS
        )
    )
}

// Keep the new file's permissions and a distinct inode even when the recipient
// writes to the published file immediately. Both handles start at offset zero.
fn copy_contents(input: &mut File, output: &mut File) -> std::io::Result<u64> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: FICLONE takes a source fd by value. Both files stay open
        // during the call, and output is the fresh private temporary file.
        if unsafe { libc::ioctl(output.as_raw_fd(), libc::FICLONE, input.as_raw_fd()) } == 0 {
            return Ok(output.metadata()?.len());
        }
        let error = std::io::Error::last_os_error();
        if !clone_unavailable(&error) {
            return Err(error);
        }
    }
    std::io::copy(input, output)
}

fn available_name(dst: &Path) -> Result<()> {
    let d = parent(dst)?;
    root(d)?;
    let basename = dst
        .file_name()
        .and_then(|f| f.to_str())
        .context("invalid destination")?;
    name(basename)?;
    let names = crate::telemetry::OUTPUT_NAMES.start();
    let folded = basename.to_lowercase();
    for item in fs::read_dir(d)? {
        if item?.file_name().to_string_lossy().to_lowercase() == folded {
            bail!("name conflict");
        }
    }
    drop(names);
    Ok(())
}

/// Retire the private inbox name only through the usual no-replace installation.
/// The previous assembly sync and inbox directory fence remain mandatory.
pub fn prepare_move(src: &Path, dst: &Path, digest: [u8; 32], len: u64) -> Result<PathBuf> {
    let _timer = crate::telemetry::OUTPUT.start();
    available_name(dst)?;
    let f = regular(src)?;
    ensure!(single_link_len(&f)? == len, "output size mismatch");
    let _hash = crate::telemetry::OUTPUT_HASH.start();
    ensure!(sha256(f)? == (digest, len), "output digest mismatch");
    Ok(src.to_owned())
}

pub fn prepare(src: &Path, dst: &Path, digest: [u8; 32], len: u64) -> Result<PathBuf> {
    let _timer = crate::telemetry::OUTPUT.start();
    available_name(dst)?;
    let tmp = unique(parent(src)?);
    copy_verified(src, &tmp, digest, len)?;
    Ok(tmp)
}

fn copy_verified(src: &Path, tmp: &Path, digest: [u8; 32], len: u64) -> Result<()> {
    let mut f = File::create_new(tmp)?;
    let res = (|| -> Result<()> {
        let mut input = regular(src)?;
        {
            let _copy = crate::telemetry::OUTPUT_COPY.start();
            ensure!(copy_contents(&mut input, &mut f)? == len, "size mismatch");
        }
        if force_storage() {
            let _sync = crate::telemetry::OUTPUT_SYNC.start();
            f.sync_all()?;
        }
        let _hash = crate::telemetry::OUTPUT_HASH.start();
        ensure!(
            sha256(regular(tmp)?)? == (digest, len),
            "output digest mismatch"
        );
        Ok(())
    })();
    drop(f);
    if let Err(e) = res {
        let _ = fs::remove_file(tmp);
        return Err(e);
    }
    Ok(())
}

/// Make a private copy on the archive volume. Never hard-link the archive to
/// a file that a downstream process may modify after handoff.
pub fn archive_copy(
    src: &Path,
    dst: &Path,
    digest: [u8; 32],
    len: u64,
    reserve: u64,
) -> Result<()> {
    ensure!(force_storage(), "archive requires full synchronization");
    let dir = parent(dst)?;
    root(dir)?;
    // The owner holds the archive lock. Only this reserved temporary name
    // may be discarded after an interrupted copy or a no-replace install.
    let tmp = dir.join(".franzfer-copy.tmp");
    if tmp.try_exists()? {
        drop(regular(&tmp)?);
        fs::remove_file(&tmp)?;
    }
    if dst.try_exists()? {
        ensure!(sha256(regular(dst)?)? == (digest, len), "archive conflict");
        sync_file(dst, len)?;
        return sync(dir);
    }
    ensure!(
        fs2::available_space(dir)? >= len.saturating_add(reserve),
        no_space("archive disk reserve exhausted")
    );
    copy_verified(src, &tmp, digest, len)?;
    install(&tmp, dst)
}
pub fn capture(src: &Path, dst: &Path) -> Result<()> {
    move_new(src, dst)?;
    sync_capture(src, dst)
}

fn sync_capture(src: &Path, dst: &Path) -> Result<()> {
    let _timer = crate::telemetry::CAPTURE_DIRS.start();
    sync(parent(dst)?)?;
    if parent(src)? != parent(dst)? {
        sync(parent(src)?)?;
    }
    Ok(())
}

fn sync_file(path: &Path, limit: u64) -> Result<()> {
    let _timer = crate::telemetry::SOURCE_SYNC.start();
    let f = regular(path)?;
    ensure!(f.metadata()?.len() <= limit, "file too large");
    if !force_storage() {
        return Ok(());
    }
    #[cfg(unix)]
    f.sync_all()?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        OpenOptions::new()
            .write(true)
            .custom_flags(0x00200000)
            .open(path)?
            .sync_all()?;
    }
    Ok(())
}

pub const CAPTURE_LIMIT: usize = 128;

/// All CLAIM_INTENT rows must already be durable. Finish all source syncs
/// before renames start dirtying directory metadata for the same batch.
pub fn capture_sources(paths: &[(&Path, &Path)], limit: u64, concurrency: usize) -> Result<()> {
    let &(src, dst) = paths.first().context("empty capture")?;
    ensure!(paths.len() <= CAPTURE_LIMIT, "too many captures");
    ensure!(
        (1..=crate::config::WORKER_LIMIT).contains(&concurrency),
        "invalid capture concurrency"
    );
    for &(from, to) in paths {
        ensure!(
            parent(from)? == parent(src)? && parent(to)? == parent(dst)?,
            "mixed capture roots"
        );
    }
    if paths.len() == 1 {
        sync_file(src, limit)?;
        return capture(src, dst);
    }
    std::thread::scope(|scope| -> Result<()> {
        let mut workers = Vec::with_capacity(concurrency.min(paths.len()));
        for chunk in paths.chunks(paths.len().div_ceil(concurrency)) {
            workers.push(std::thread::Builder::new().spawn_scoped(
                scope,
                move || -> Result<()> {
                    for &(from, _) in chunk {
                        sync_file(from, limit)?;
                    }
                    Ok(())
                },
            )?);
        }
        for worker in workers {
            worker
                .join()
                .map_err(|_| anyhow::anyhow!("capture worker panicked"))??;
        }
        Ok(())
    })?;
    let result = paths.iter().try_for_each(|&(from, to)| move_new(from, to));
    // Flush even a partial sequence before recovery retries the remaining moves.
    sync_capture(src, dst)?;
    result
}

/// A crash can leave a renamed snapshot before the shared directory sync.
pub fn resume_capture(src: &Path, dst: &Path, limit: u64) -> Result<()> {
    if !dst.try_exists()? {
        return capture_sources(&[(src, dst)], limit, 1);
    }
    ensure!(
        !src.try_exists()?,
        "ambiguous claim after restart, reconcile both paths"
    );
    root(parent(src)?)?;
    root(parent(dst)?)?;
    sync_file(dst, limit)?;
    sync_capture(src, dst)
}

fn move_new(src: &Path, dst: &Path) -> Result<()> {
    root(parent(src)?)?;
    root(parent(dst)?)?;
    rename_new(src, dst)?;
    check_node(dst)
}

/// Caller owns path validation and directory barriers.
pub fn rename_new(src: &Path, dst: &Path) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::{ffi::CString, os::unix::ffi::OsStrExt};
        let from = CString::new(src.as_os_str().as_bytes())?;
        let to = CString::new(dst.as_os_str().as_bytes())?;
        // SAFETY: both owned NUL-terminated paths remain live across this call.
        if unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                from.as_ptr(),
                libc::AT_FDCWD,
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn MoveFileExW(src: *const u16, dst: *const u16, flags: u32) -> i32;
        }
        let wide = |p: &Path| -> Result<Vec<u16>> {
            let mut s: Vec<_> = p.as_os_str().encode_wide().collect();
            ensure!(!s.contains(&0), "embedded NUL in path");
            s.push(0);
            Ok(s)
        };
        let (from, to) = (wide(src)?, wide(dst)?);
        // SAFETY: both owned UTF-16 buffers are terminated and live for the call.
        // Zero flags forbid replacing a destination or copying across volumes.
        if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), 0) } == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        ensure!(!dst.try_exists()?, "snapshot already present");
        fs::rename(src, dst)?;
    }
    Ok(())
}
pub fn save_new(dst: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    let dir = parent(dst)?;
    root(dir)?;
    let tmp = unique(dir);
    let mut f = File::create_new(&tmp)?;
    f.write_all(data)?;
    if force_storage() {
        f.sync_all()?;
    }
    drop(f);
    install(&tmp, dst)
}
pub fn storage_dirs(c: &crate::config::Config) -> impl Iterator<Item = &'static str> {
    ["spool", "stage", "inbox", "quarantine"]
        .into_iter()
        .chain(c.archive_local.then_some("archive"))
}
// Preserve an I/O cause so the consumer retries the same offset without
// copying a valid Kafka record into the already constrained quarantine.
pub fn no_space(message: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::StorageFull, message)
}

pub fn reserve(c: &crate::config::Config, bytes: u64) -> Result<()> {
    ensure!(
        bytes <= capacity(c)?,
        no_space("spool quota or disk reserve exhausted")
    );
    Ok(())
}
fn directory_bytes(path: &Path) -> Result<u64> {
    let mut used = 0u64;
    for entry in fs::read_dir(path)? {
        used = used.saturating_add(entry?.metadata()?.len());
    }
    Ok(used)
}

/// Only the sender holding the state lock can extend its immutable spool.
/// Recovery precedes the first sample. Retirement requires an offline owner.
#[derive(Default)]
pub(crate) struct SenderSpool {
    sample: Option<(std::time::Instant, u64)>,
    #[cfg(test)]
    pub(crate) scans: usize,
}

impl SenderSpool {
    pub fn capacity(&mut self, c: &crate::config::Config) -> Result<u64> {
        let bytes = match self.sample {
            Some((at, bytes)) if at.elapsed() < std::time::Duration::from_secs(60) => bytes,
            _ => {
                let bytes = directory_bytes(&c.state.join("spool"))?;
                self.sample = Some((std::time::Instant::now(), bytes));
                #[cfg(test)]
                {
                    self.scans += 1;
                }
                bytes
            }
        };
        capacity_with_spool(c, bytes)
    }

    pub fn captured(&mut self, bytes: u64) {
        if let Some((_, used)) = &mut self.sample {
            *used = used.saturating_add(bytes);
        }
    }
}

pub fn capacity(c: &crate::config::Config) -> Result<u64> {
    capacity_with_spool(c, directory_bytes(&c.state.join("spool"))?)
}

fn capacity_with_spool(c: &crate::config::Config, spool: u64) -> Result<u64> {
    let usage =
        storage_dirs(c)
            .filter(|dir| *dir != "spool")
            .try_fold(spool, |used, dir| -> Result<u64> {
                Ok(used.saturating_add(directory_bytes(&c.state.join(dir))?))
            });
    if c.monitor.is_some() {
        crate::telemetry::spool_sample(
            usage
                .as_ref()
                .ok()
                .map(|&used| c.spool_quota.saturating_sub(used)),
        );
    }
    let used = usage?;
    let available = fs2::available_space(&c.state)?;
    ensure!(used <= c.spool_quota, no_space("spool quota exceeded"));
    ensure!(
        available >= c.reserve_free_bytes,
        no_space("disk reserve exhausted")
    );
    Ok((c.spool_quota - used).min(available - c.reserve_free_bytes))
}

/// Only uncommitted parts with generated names from the private stage can be rebuilt.
pub fn clear_incomplete(dir: &Path) -> Result<()> {
    root(dir)?;
    for item in fs::read_dir(dir)? {
        let path = item?.path();
        if path.extension().is_some_and(|x| x == "part" || x == "tmp")
            && path.file_stem().and_then(|n| n.to_str()).is_some_and(|s| {
                s.trim_start_matches('.').len() == 32
                    && s.trim_start_matches('.')
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit())
            })
        {
            check_node(&path)?;
            fs::remove_file(path)?;
        }
    }
    sync(dir)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn r3_03_names() {
        for s in [
            "..", "CON.txt", "../a", "a:b", "Lpt1", "a/b", "a.", "\\z", "NUL", "",
        ] {
            assert!(name(s).is_err());
        }
        name("пакет.enc").unwrap();
    }
    #[test]
    fn sender_archive_requires_a_separate_locked_directory() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut c: crate::config::Config =
            toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        c.state = tmp.path().join("state");
        c.exchange = tmp.path().join("exchange");
        fs::create_dir(&c.state)?;
        fs::create_dir(&c.exchange)?;
        assert!(lock_archive(&c)?.is_none());
        c.sender_archive_dir = Some(c.exchange.clone());
        assert!(lock_archive(&c).is_err());
        let archive = tmp.path().join("sent");
        c.sender_archive_dir = Some(archive.clone());
        assert!(lock_archive(&c).is_err());
        fs::create_dir(&archive)?;
        let guard = lock_archive(&c)?.unwrap();
        assert!(lock(&archive).is_err());
        drop(guard);
        drop(lock(&archive)?);
        Ok(())
    }

    #[test]
    fn r3_03_storage_probe() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        for name in ["spool", "stage", "inbox", "exchange"] {
            fs::create_dir(d.join(name))?;
        }
        let exchange = d.join("exchange");
        for receiver in [true, false] {
            check_storage(d, &exchange, receiver, false)?;
        }
        assert!(check_storage(d, &d.join("missing"), true, false).is_err());
        assert!(check_storage(d, &exchange, true, true).is_err());
        fs::create_dir(d.join("archive"))?;
        check_storage(d, &exchange, true, true)?;
        for entry in fs::read_dir(d)? {
            assert!(fs::read_dir(entry?.path())?.next().is_none());
        }
        Ok(())
    }
    #[test]
    fn capture_partial_group_is_recoverable_without_overwriting() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let input = dir.path().join("input");
        let spool = dir.path().join("spool");
        fs::create_dir(&input)?;
        fs::create_dir(&spool)?;
        let (a, b) = (input.join("a"), input.join("b"));
        let (x, y) = (spool.join("x"), spool.join("y"));
        fs::write(&a, b"a")?;
        fs::write(&b, b"too large")?;
        assert!(capture_sources(&[(&a, &x), (&b, &y)], 1, 2).is_err());
        assert_eq!(fs::read(&a)?, b"a");
        assert!(!x.try_exists()?);
        fs::write(&b, b"b")?;
        fs::write(&y, b"unrelated")?;
        assert!(capture_sources(&[(&a, &x), (&b, &y)], 1, 1).is_err());
        assert!(!a.try_exists()?);
        assert_eq!(fs::read(&x)?, b"a");
        assert_eq!(fs::read(&b)?, b"b");
        assert_eq!(fs::read(&y)?, b"unrelated");
        resume_capture(&a, &x, 1)?;
        assert!(resume_capture(&b, &y, 1).is_err());
        fs::remove_file(&y)?;
        resume_capture(&b, &y, 1)?;
        assert_eq!(fs::read(&y)?, b"b");
        assert!(!b.try_exists()?);
        Ok(())
    }

    #[test]
    fn capture_validates_group_roots_before_moving() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        let c = dir.path().join("other").join("c");
        fs::write(&a, b"a")?;
        assert!(capture_sources(&[(&a, &b), (&b, &c)], 1, 2).is_err());
        assert!(capture_sources(&[(&a, &b)], 0, 1).is_err());
        assert_eq!(fs::read(&a)?, b"a");
        assert!(!b.try_exists()?);
        Ok(())
    }

    #[test]
    fn prepared_output_is_independent_and_preserves_creation_mode() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let src = dir.path().join("inbox");
        let dst = dir.path().join("file.enc");
        let data = vec![0x5a; 8193];
        fs::write(&src, &data)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&src, fs::Permissions::from_mode(0o700))?;
        }
        let (digest, len) = sha256(regular(&src)?)?;
        let tmp = prepare(&src, &dst, digest, len)?;
        assert!(!dst.try_exists()?);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let control = File::create_new(dir.path().join("control"))?;
            let prepared = fs::metadata(&tmp)?;
            assert_ne!(prepared.ino(), fs::metadata(&src)?.ino());
            assert_eq!(prepared.mode(), control.metadata()?.mode());
        }
        install(&tmp, &dst)?;
        assert_eq!(fs::read(&dst)?, data);
        fs::write(&dst, b"consumer changed the output")?;
        assert_eq!(fs::read(&src)?, data);
        Ok(())
    }

    #[test]
    fn invalid_output_does_not_leave_a_temporary_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let src = dir.path().join("inbox");
        let dst = dir.path().join("file.enc");
        fs::write(&src, b"payload")?;
        let (digest, len) = sha256(regular(&src)?)?;
        assert!(prepare(&src, &dst, digest, len + 1).is_err());
        assert!(prepare(&src, &dst, [0; 32], len).is_err());
        assert_eq!(fs::read(&src)?, b"payload");
        assert_eq!(fs::read_dir(dir.path())?.count(), 1);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reflink_fallback_does_not_mask_storage_errors() {
        for code in [libc::EOPNOTSUPP, libc::EXDEV, libc::ENOTTY] {
            assert!(clone_unavailable(&std::io::Error::from_raw_os_error(code)));
        }
        for code in [
            libc::EIO,
            libc::ENOSPC,
            libc::EDQUOT,
            libc::EROFS,
            libc::EACCES,
        ] {
            assert!(!clone_unavailable(&std::io::Error::from_raw_os_error(code)));
        }
    }

    #[test]
    fn r3_03_no_replace() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let d = dir.path();
        let _l = lock(d)?;
        assert!(lock(d).is_err());
        let src = d.join("src");
        let dst = d.join("dst");
        fs::write(&src, b"abc")?;
        let (h, n) = sha256(regular(&src)?)?;
        let tmp = prepare(&src, &dst, h, n)?;
        fs::write(&dst, b"other")?;
        assert!(capture(&tmp, &dst).is_err());
        assert!(install(&tmp, &dst).is_err());
        assert_eq!(fs::read(&dst)?, b"other");
        assert!(prepare(&src, &d.join("Dst"), h, n).is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&src, d.join("alias"))?;
            assert!(regular(&d.join("alias")).is_err());
        }
        Ok(())
    }
}
