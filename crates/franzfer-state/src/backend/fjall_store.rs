use super::Store;
use crate::{Error, Result};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use std::{fs, path::Path};

const STATE: &str = "franzfer_state_v1";

struct FjallStore {
    state: Keyspace,
    db: Database,
}

fn backend(error: fjall::Error) -> Error {
    Error::Backend(format!("Fjall: {error}"))
}

pub(super) fn open(path: &Path, create: bool) -> Result<Box<dyn Store>> {
    if create {
        // Exclusive reservation. Leave incomplete initialization for inspection.
        fs::create_dir(path)?;
    } else {
        // Fjall 3.1.13's create_or_recover chooses creation if "version" is
        // missing. Never hand it a missing or uninitialized journal to open.
        if !fs::symlink_metadata(path)?.is_dir()
            || !fs::symlink_metadata(path.join("version"))?.is_file()
        {
            return Err(Error::Conflict("invalid Fjall directory or version marker"));
        }
    }

    let db = Database::builder(path).open().map_err(backend)?;
    if !create && !db.keyspace_exists(STATE) {
        return Err(Error::Conflict("missing Fjall journal keyspace"));
    }
    let state = db
        .keyspace(STATE, KeyspaceCreateOptions::default)
        .map_err(backend)?;
    if create {
        db.persist(PersistMode::SyncAll).map_err(backend)?;
        // Fjall syncs its own directory. Also persist the new directory entry.
        #[cfg(unix)]
        {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            fs::File::open(parent)?.sync_all()?;
        }
    } else if state.is_empty().map_err(backend)? {
        return Err(Error::Conflict("empty Fjall journal"));
    }
    Ok(Box::new(FjallStore { state, db }))
}

impl Store for FjallStore {
    fn visit(&mut self, visitor: &mut super::Visitor<'_>) -> Result<()> {
        for guard in self.state.iter() {
            let (key, value) = guard.into_inner().map_err(backend)?;
            visitor(&key, &value)?;
        }
        Ok(())
    }

    fn apply(&mut self, changes: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        // The journal writer supplies one final change per distinct key.
        // Reject lengths that would panic in Fjall's batch item constructor.
        if u32::try_from(changes.len()).is_err() {
            return Err(Error::Conflict("too many changes in Fjall batch"));
        }
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        for (key, value) in changes {
            if key.is_empty() || u16::try_from(key.len()).is_err() {
                return Err(Error::Conflict("invalid Fjall key length"));
            }
            if let Some(value) = value {
                if u32::try_from(value.len()).is_err() {
                    return Err(Error::Conflict("invalid Fjall value length"));
                }
                batch.insert(&self.state, key.as_slice(), value.as_slice());
            } else {
                batch.remove(&self.state, key.as_slice());
            }
        }
        batch.commit().map_err(backend)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_and_incomplete_journals_are_not_initialized_on_open() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        assert!(open(&path, false).is_err());
        assert!(!path.try_exists()?);
        fs::create_dir(&path)?;
        assert!(open(&path, false).is_err());
        assert!(open(&path, true).is_err());
        assert!(fs::read_dir(&path)?.next().is_none());
        let empty = dir.path().join("empty");
        drop(open(&empty, true)?);
        assert!(open(&empty, false).is_err());
        Ok(())
    }

    #[test]
    fn foreign_database_is_not_given_a_journal_keyspace() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("foreign");
        drop(Database::builder(&path).open().map_err(backend)?);
        assert!(open(&path, false).is_err());
        let db = Database::builder(&path).open().map_err(backend)?;
        assert!(!db.keyspace_exists(STATE));
        Ok(())
    }

    #[test]
    fn exclusive_writer_and_atomic_changes_survive_reopen() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        let mut store = open(&path, true)?;
        assert!(store.load()?.is_empty());
        store.apply(&[(vec![0], Some(vec![1])), (vec![255], Some(vec![2]))])?;
        assert!(open(&path, true).is_err());
        assert!(open(&path, false).is_err());
        store.apply(&[])?;
        assert!(
            store
                .apply(&[(vec![0], None), (vec![], Some(vec![3]))])
                .is_err()
        );
        assert!(store.apply(&[(vec![1; 65536], None)]).is_err());
        drop(store);

        let mut store = open(&path, false)?;
        assert_eq!(
            store.load()?,
            vec![(vec![0], vec![1]), (vec![255], vec![2])]
        );
        store.apply(&[
            (vec![0], Some(vec![0, 255])),
            (vec![1], Some(vec![])),
            (vec![255], None),
        ])?;
        drop(store);
        let mut reopened = open(&path, false)?;
        assert_eq!(
            reopened.load()?,
            vec![(vec![0], vec![0, 255]), (vec![1], vec![])]
        );
        Ok(())
    }
}
