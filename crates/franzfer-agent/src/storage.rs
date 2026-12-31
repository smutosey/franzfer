use crate::{
    config::{Config, JournalBackend},
    fs, kafka,
};
use anyhow::{Context, Result, ensure};
use franzfer_state::{Backend, Journal};
use std::path::Path;

// A stopped writer cannot be reused. A lost Valkey reply can mean that the
// write succeeded, so only reopening the journal can establish its state.
pub(crate) fn journal_stopped(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<franzfer_state::Error>(),
        Some(franzfer_state::Error::Stopped)
    )
}

// The marker is published only after both storage and assignment are initialized.
// An uninitialized directory is never silently adopted by another backend.
fn identity(c: &Config, owner: &str) -> Result<String> {
    Ok(format!(
        "v1:{:?}:{}:{}:{}",
        c.journal_backend,
        c.valkey_aof,
        owner,
        hex::encode(c.digest()?)
    ))
}

fn secret(name: Option<&str>) -> Result<Option<String>> {
    name.map(std::env::var)
        .transpose()
        .map_err(|_| anyhow::anyhow!("missing or invalid Valkey password variable"))
}

fn journal(c: &Config, owner: &str, marker: &str, create: bool) -> Result<Journal> {
    let state = c.state.join("fjall");
    let (password, sentinel_password);
    let backend = match c.journal_backend {
        JournalBackend::Offsets => Backend::Offsets,
        JournalBackend::Fjall => Backend::Fjall(&state),
        JournalBackend::Valkey => {
            password = secret(c.valkey_password_env.as_deref())?;
            match (c.valkey_address.as_deref(), c.valkey_ca.as_deref()) {
                (None, _) => {
                    sentinel_password = secret(c.valkey_sentinel_password_env.as_deref())?;
                    Backend::ValkeyDiscovery(c.valkey_discovery(
                        owner,
                        password.as_deref(),
                        sentinel_password.as_deref(),
                    ))
                }
                #[cfg(feature = "valkey-tls")]
                (Some(address), Some(ca)) => Backend::ValkeyTls {
                    address,
                    password: password.as_deref(),
                    namespace: owner,
                    aof: c.valkey_aof,
                    ca,
                },
                #[cfg(not(feature = "valkey-tls"))]
                (Some(_), Some(_)) => anyhow::bail!("Valkey TLS disabled"),
                (Some(address), None) => Backend::Valkey {
                    address,
                    password: password.as_deref(),
                    namespace: owner,
                    aof: c.valkey_aof,
                },
            }
        }
        JournalBackend::Sqlite => anyhow::bail!("unexpected KV backend"),
    };
    // Init creates just the initial positions in RAM. The nonce identifying
    // disposable files becomes stable only after publishing backend.v1.
    if !create && let Some(mib) = c.projection_disk_mib {
        // The private parent and its ancestors are checked before using it.
        // One owner holds the state lock throughout the projection's lifetime.
        let parent = crate::control::directory(c)?;
        return Ok(Journal::alternative_on_disk(
            marker,
            create,
            backend,
            &parent,
            mib,
            c.reserve_free_bytes,
        )?);
    }
    Ok(Journal::alternative(marker, create, backend)?)
}

pub fn init(c: &Config, owner: &str, path: &Path) -> Result<()> {
    let intent = c.state.join(kafka::INIT_INTENT);
    let offsets = c.journal_backend == JournalBackend::Offsets;
    ensure!(
        offsets || !intent.try_exists()?,
        "unfinished offsets initialization"
    );
    let sqlite = c.journal_backend == JournalBackend::Sqlite;
    let tmp = fs::unique(&c.state);
    let marker = format!(
        "{}:{}",
        identity(c, owner)?,
        hex::encode(franzfer_core::new_id())
    );
    let j = if sqlite {
        Journal::create(&tmp, owner)?
    } else {
        journal(c, owner, &marker, true)?
    };
    if let Some(kib) = c.sqlite_cache_kib {
        j.set_cache_kib(kib)?;
    }
    j.bind_route(&c.route, c.revision, c.digest()?)?;
    kafka::verify_route(c, &j, kafka::Purpose::Init)?;
    drop(j);
    if sqlite {
        fs::capture(&tmp, path)?;
    } else {
        fs::save_new(&c.state.join("backend.v1"), marker.as_bytes())?;
        if offsets {
            // backend.v1 is authoritative now. A leftover intent after a
            // crash here cannot trigger initialization on an active route.
            std::fs::remove_file(intent)
                .context("backend.v1 initialized, failed to remove offsets-init.v1")?;
            fs::sync(&c.state).context("backend.v1 initialized, failed to sync cleanup")?;
        }
    }
    Ok(())
}

pub fn verify_route(c: &Config, j: &Journal) -> Result<()> {
    let digest = c.digest()?;
    if c.journal_backend == JournalBackend::Sqlite {
        j.verify_sqlite_route(&c.route, c.revision, digest)?;
    } else {
        // The non-SQLite marker is checked separately. Volatile projections
        // must still be able to populate their in-memory route on each open.
        j.bind_route(&c.route, c.revision, digest)?;
    }
    Ok(())
}

/// Offline only. A crash can leave verified bytes before READY. Keep them
/// private for replay, without inferring delivery or authorizing deletion.
pub fn review_inbox(c: &Config, journal: &Journal, recipient: &str) -> Result<serde_json::Value> {
    let dir = c.state.join("inbox");
    fs::root(&dir)?;
    let mut unmatched = 0u64;
    let mut other = 0u64;
    let mut sample = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(id) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|s| s.strip_suffix(".bin"))
            .and_then(|s| {
                crate::control::parse_id(s)
                    .ok()
                    .filter(|id| hex::encode(id) == s)
            })
        else {
            other += 1;
            continue;
        };
        let size = fs::single_link_len(&fs::regular(&path)?)?;
        if journal
            .inbox_status(&c.route, c.revision, &c.sender, recipient, Some(id))?
            .is_empty()
        {
            unmatched += 1;
            if sample.len() < 32 {
                sample.push(serde_json::json!({"transfer": hex::encode(id), "size": size}));
            }
        }
    }
    Ok(serde_json::json!({"unregistered":unmatched,"other_entries":other,"sample":sample}))
}

/// Run once under the directory locks, before Kafka or the input scanner starts.
/// A durable sender always journals a claim before creating a snapshot. A
/// receiver can install an inbox file before READY and must allow Kafka replay.
pub fn verify_sender_spool(c: &Config, journal: &Journal) -> Result<()> {
    if c.recipient.is_some()
        || c.mode != crate::config::Mode::KafkaOnly
        || c.journal_backend != JournalBackend::Sqlite
        || c.process_durability
    {
        return Ok(());
    }
    let spool = c.state.join("spool");
    fs::root(&spool)?;
    let check = |files| {
        journal
            .verify_spool_batch(&c.route, c.revision, &c.sender, files)
            .context("spool and journal disagree, reconcile the original volume before startup")
    };
    const PAGE: usize = 128;
    let mut files = Vec::new();
    let mut pending = 0;
    for entry in std::fs::read_dir(spool)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("invalid spool name")?;
        // A storage probe interrupted during startup can leave a private temp file.
        if let Some(stem) = name.strip_prefix('.').and_then(|s| s.strip_suffix(".tmp"))
            && crate::control::parse_id(stem).is_ok()
        {
            ensure!(
                fs::regular(&path)?.metadata()?.len() == 0,
                "unexpected spool probe contents"
            );
            continue;
        }
        let stem = name
            .strip_suffix(".bin")
            .context("unexpected entry in sender spool")?;
        let id = crate::control::parse_id(stem).context("invalid spool snapshot ID")?;
        ensure!(stem == hex::encode(id), "noncanonical spool snapshot ID");
        let size = crate::send::input_length(&path)?;
        files.push((
            id,
            path.to_str().context("invalid spool path")?.to_owned(),
            size,
        ));
        if files.len() == PAGE {
            pending += check(std::mem::take(&mut files))?;
        }
    }
    if !files.is_empty() {
        pending += check(files)?;
    }
    ensure!(
        pending == journal.pending_snapshot_count()?,
        "missing pending spool snapshot, reconcile before startup"
    );
    Ok(())
}

pub fn open(c: &Config, owner: &str) -> Result<Journal> {
    ensure!(
        !c.state.join("journal.sqlite").try_exists()?,
        "unexpected SQLite journal"
    );
    let path = c.state.join("backend.v1");
    let file = fs::regular(&path)?;
    ensure!(file.metadata()?.len() < 4096, "invalid backend marker");
    let marker = std::io::read_to_string(file)?;
    let (binding, nonce) = marker.rsplit_once(':').context("invalid backend marker")?;
    ensure!(
        binding == identity(c, owner)?
            && nonce.len() == 32
            && nonce.bytes().all(|b| b.is_ascii_hexdigit()),
        "different backend, route or storage owner"
    );
    journal(c, owner, &marker, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r3_11_spool_verification_never_adopts_or_removes_a_snapshot() -> Result<()> {
        use franzfer_state::Transfer;
        use std::fs as disk;

        let tmp = tempfile::tempdir()?;
        let raw = include_str!("../../../deploy/examples/franzfer.toml").replace(
            "/srv/franzfer",
            &tmp.path().to_string_lossy().replace('\\', "/"),
        );
        let mut c = Config::parse(&raw)?;
        c.receipts = false;
        let spool = c.state.join("spool");
        disk::create_dir_all(&spool)?;
        let journal = c.state.join("journal.sqlite");
        let j = Journal::create(&journal, "sender")?;
        j.bind_route(&c.route, c.revision, c.digest()?)?;
        let mut claims = Vec::new();
        for n in 1..=129u128 {
            let id = n.to_be_bytes();
            let path = spool.join(format!("{}.bin", hex::encode(id)));
            disk::write(&path, b"abc")?;
            claims.push(Transfer {
                id,
                route: c.route.clone(),
                revision: c.revision,
                sender: c.sender.clone(),
                source: format!("input-{n}"),
                spool: path.to_str().unwrap().into(),
            });
        }
        let first = claims[0].clone();
        let orphan = claims.pop().unwrap();
        j.claim_batch(claims)?;
        j.captured(first.id, franzfer_core::sha256(&b"abc"[..])?.0, 3)?;
        drop(j);
        for _ in 0..2 {
            let j = Journal::open(&journal, "sender")?;
            verify_route(&c, &j)?;
            let error = verify_sender_spool(&c, &j).unwrap_err();
            assert!(error.to_string().contains("reconcile"));
            assert!(!format!("{error:?}").contains(&orphan.spool));
            assert!(j.stage(orphan.id)?.is_none());
            assert_eq!(j.unfinished()?.len(), 128);
            assert_eq!(disk::read(&orphan.spool)?, b"abc");
        }
        let j = Journal::open(&journal, "sender")?;
        j.claim(orphan)?;
        verify_sender_spool(&c, &j)?;
        let probe = fs::unique(&spool);
        disk::write(&probe, b"unexpected")?;
        assert!(verify_sender_spool(&c, &j).is_err());
        disk::write(&probe, [])?;
        verify_sender_spool(&c, &j)?;
        disk::remove_file(&first.spool)?;
        assert!(verify_sender_spool(&c, &j).is_err());
        disk::write(&first.spool, b"shortened or extended")?;
        assert!(verify_sender_spool(&c, &j).is_err());
        disk::write(&first.spool, b"abc")?;
        verify_sender_spool(&c, &j)?;
        c.revision += 1;
        assert!(verify_sender_spool(&c, &j).is_err());
        Ok(())
    }

    #[test]
    fn sqlite_rejects_journal_without_kafka_namespace() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let raw = include_str!("../../../deploy/examples/franzfer.toml").replace(
            "/srv/franzfer",
            &tmp.path().to_string_lossy().replace('\\', "/"),
        );
        let c = Config::parse(&raw)?;
        let previous = franzfer_core::sha256(serde_json::to_vec(&c)?.as_slice())?.0;
        let path = tmp.path().join("journal.sqlite");
        let j = Journal::create(&path, "sender")?;
        j.bind_route(&c.route, c.revision, previous)?;
        drop(j);
        let reopened = Journal::open(&path, "sender")?;
        assert!(
            verify_route(&c, &reopened)
                .unwrap_err()
                .to_string()
                .contains("route revision changed")
        );
        reopened.verify_sqlite_route(&c.route, c.revision, previous)?;
        Ok(())
    }

    #[test]
    fn r3_02_sqlite_reopen_requires_original_binding() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        let raw = include_str!("../../../deploy/examples/franzfer.toml")
            .replace("/srv/franzfer", &dir.to_string_lossy().replace('\\', "/"));
        let mut c = Config::parse(&raw)?;
        let path = dir.join("journal.sqlite");
        let owner = "gateway_local:packages:1:gateway:-";
        std::fs::create_dir(dir.join("certs"))?;
        std::fs::write(&c.private_key, "first_synthetic_secret")?;
        let original = c.digest()?;
        let j = Journal::create(&path, owner)?;
        assert!(verify_route(&c, &j).is_err());
        // A failed check must not fill a missing row as a new init would.
        assert!(j.bind_route(&c.route, c.revision, original)?);
        drop(j);

        std::fs::write(&c.private_key, "second_synthetic_secret")?;
        let j = Journal::open(&path, owner)?;
        c.upload_workers = 1;
        assert_eq!(c.digest()?, original);
        verify_route(&c, &j)?;
        c.max_parts += 1;
        let changed = verify_route(&c, &j).unwrap_err();
        assert!(changed.to_string().contains("route revision changed"));
        assert!(!format!("{changed:?}").contains("synthetic_secret"));
        c.max_parts -= 1;
        c.revision += 1;
        let missing = verify_route(&c, &j).unwrap_err();
        assert!(missing.to_string().contains("missing route revision"));
        c.revision -= 1;
        verify_route(&c, &j)?;
        drop(j);
        let db = std::fs::read(path)?;
        let token = b"synthetic_secret";
        assert!(!db.windows(token.len()).any(|part| part == token));
        Ok(())
    }
}
