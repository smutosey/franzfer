//! Disposable SQLite storage. No previous projection is ever opened.
use crate::{Error, Result};
use rusqlite::{Connection, OpenFlags};
use std::{
    fs::{self, File, Metadata, OpenOptions},
    path::{Path, PathBuf},
};

const INVALID: Error = Error::Conflict("unsafe projection directory or file");
const PAGE_SIZE: u32 = 4096;

fn check(path: &Path, directory: bool) -> Result<()> {
    let m = fs::symlink_metadata(path)?;
    if (directory && !m.is_dir()) || (!directory && !m.is_file()) || !private(&m) {
        return Err(INVALID);
    }
    Ok(())
}

#[cfg(unix)]
fn private(m: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    m.mode() & 0o077 == 0 && (m.is_dir() || m.nlink() == 1)
}

#[cfg(windows)]
fn private(m: &Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    // Inherit the service account ACL of the private state directory.
    m.file_attributes() & 0x400 == 0
}

#[cfg(not(any(unix, windows)))]
fn private(_: &Metadata) -> bool {
    false
}

fn create_file(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}

pub(crate) struct FileGuard {
    path: PathBuf,
    _lock: File,
    pages: u32,
}

impl FileGuard {
    pub(super) fn create(parent: &Path, id: &str, mib: u32, reserve: u64) -> Result<Self> {
        if !(16..=65536).contains(&mib) || rusqlite::version_number() < 3_051_003 {
            return Err(Error::Conflict(
                "projection requires 16..65536 MiB and SQLite >= 3.51.3",
            ));
        }
        check(parent, true)?;
        let dir = parent.join(".projection-v1");
        let builder = fs::DirBuilder::new();
        #[cfg(unix)]
        let builder = {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = builder;
            builder.mode(0o700);
            builder
        };
        if let Err(e) = builder.create(&dir)
            && e.kind() != std::io::ErrorKind::AlreadyExists
        {
            return Err(e.into());
        }
        check(&dir, true)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if dir.metadata()?.uid() != parent.metadata()?.uid() {
                return Err(INVALID);
            }
        }
        let lock_path = dir.join("owner.lock");
        let lock = if lock_path.try_exists()? {
            check(&lock_path, false)?;
            OpenOptions::new().read(true).write(true).open(&lock_path)?
        } else {
            create_file(&lock_path)?
        };
        lock.try_lock()
            .map_err(|_| Error::Conflict("projection already in use"))?;
        if lock.metadata()?.len() != 0 {
            return Err(INVALID);
        }

        // The agent supplies the complete backend marker including its nonce.
        // Only this exact filename is disposable. Never remove by prefix.
        let (hash, _) = franzfer_core::sha256(id.as_bytes())?;
        let token = u128::from_be_bytes(hash[..16].try_into().unwrap());
        let path = dir.join(format!("{token:032x}.sqlite"));
        for entry in fs::read_dir(&dir)? {
            let other = entry?.path();
            if other != path && other != lock_path {
                return Err(INVALID);
            }
        }
        if path.try_exists()? {
            check(&path, false)?;
            fs::remove_file(&path)?;
        }
        if fs2::available_space(&dir)?.saturating_sub(reserve) < u64::from(mib) * 1024 * 1024 {
            return Err(Error::Conflict(
                "insufficient free space for projection and reserve",
            ));
        }
        create_file(&path)?;
        Ok(Self {
            path,
            _lock: lock,
            pages: mib * (1024 * 1024 / PAGE_SIZE),
        })
    }

    pub(super) fn connect(&self) -> Result<Connection> {
        let db = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        // Rollback remains enabled for a failed operation. Crash recovery
        // always uses the authoritative backend, never this cache.
        db.execute_batch(&format!(
            "PRAGMA page_size={PAGE_SIZE}; PRAGMA max_page_count={};
             PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF;
             PRAGMA cache_size=-4096; PRAGMA mmap_size=0;",
            self.pages
        ))?;
        let page: u32 = db.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        let pages: u32 = db.query_row("PRAGMA max_page_count", [], |r| r.get(0))?;
        let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if page != PAGE_SIZE || pages != self.pages || mode != "memory" {
            return Err(Error::Conflict("projection settings unavailable"));
        }
        Ok(db)
    }
}

impl Drop for FileGuard {
    fn drop(&mut self) {
        // Failure leaves the single reserved file for the next open to discard.
        let _ = fs::remove_file(&self.path);
    }
}
