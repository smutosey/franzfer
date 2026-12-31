//! External archive names depend only on persisted timestamps, never on a retry clock.
use crate::{config::Config, fs};
use anyhow::{Result, ensure};
use franzfer_core::protocol::Id;
use franzfer_state::{Delivery, Journal};
use std::path::{Path, PathBuf};

fn days_before(year: u64) -> u64 {
    let y = year - 1;
    365 * y + y / 4 - y / 100 + y / 400
}

fn utc_date(ms: u64) -> Result<[String; 3]> {
    let day = days_before(1970) + ms / 86_400_000;
    let (mut year, mut end) = (1970, 10_000);
    ensure!(day < days_before(end), "archive year exceeds 9999");
    while year + 1 < end {
        let mid = (year + end) / 2;
        if days_before(mid) <= day {
            year = mid;
        } else {
            end = mid;
        }
    }
    let mut remaining = day - days_before(year);
    let leap = days_before(year + 1) - days_before(year) == 366;
    let february = if leap { 29 } else { 28 };
    let lengths = [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    for (i, length) in lengths.into_iter().enumerate() {
        if remaining < length {
            return Ok([
                format!("{year:04}"),
                format!("{:02}", i + 1),
                format!("{:02}", remaining + 1),
            ]);
        }
        remaining -= length;
    }
    anyhow::bail!("invalid archive day")
}

pub(crate) fn destination(root: &Path, id: Id, date: Option<u64>, create: bool) -> Result<PathBuf> {
    let mut dir = root.to_path_buf();
    if let Some(ms) = date {
        fs::root(root)?;
        for component in utc_date(ms)? {
            let next = dir.join(component);
            if create {
                match std::fs::create_dir(&next) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(e.into()),
                }
            }
            // Validate each component before descending. A previous attempt
            // may have stopped between creating the directory and syncing it.
            fs::root(&next)?;
            if create {
                fs::sync(&dir)?;
            }
            dir = next;
        }
    }
    Ok(dir.join(format!("{}.bin", hex::encode(id))))
}

pub fn path(c: &Config, root: &Path, id: Id, created_ms: u64) -> Result<PathBuf> {
    destination(root, id, c.archive_layout.map(|_| created_ms), true)
}

pub fn received(c: &Config, j: &Journal, root: &Path, d: &Delivery) -> Result<PathBuf> {
    let date = c.archive_layout.map(|_| j.ready_at(d)).transpose()?;
    // DELIVERED has no inbox path. Recovery may only inspect the existing copy.
    destination(root, d.transfer_id, date, !d.path.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzfer_core::protocol::Manifest;

    #[test]
    fn utc_midnight_leap_centuries_and_four_digit_years() -> Result<()> {
        for (ms, expected) in [
            (0, "1970/01/01"),
            (946_684_799_999, "1999/12/31"),
            (946_684_800_000, "2000/01/01"),
            (951_868_799_999, "2000/02/29"),
            (951_868_800_000, "2000/03/01"),
            (4_107_542_399_999, "2100/02/28"),
            (4_107_542_400_000, "2100/03/01"),
            (253_402_300_799_999, "9999/12/31"),
        ] {
            assert_eq!(utc_date(ms)?.join("/"), expected);
        }
        assert!(utc_date(253_402_300_800_000).is_err());
        assert!(utc_date(u64::MAX).is_err());
        Ok(())
    }

    #[test]
    fn date_survives_ack_move_replay_and_reopen() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let db = root.join("journal");
        let j = Journal::create(&db, "dated")?;
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        let mut d = Delivery {
            route: c.route.clone(),
            sender: c.sender.clone(),
            recipient: "archive".into(),
            transfer_id: [1; 16],
            publication_id: [2; 16],
            revision: c.revision,
            manifest: Manifest {
                name: "test".into(),
                size: 3,
                sha256: franzfer_core::sha256(&b"abc"[..])?.0,
                business_id: None,
            },
            path: "inbox/file".into(),
        };
        let name = format!("{}.bin", hex::encode(d.transfer_id));
        assert_eq!(received(&c, &j, root, &d)?, root.join(&name));
        c.archive_layout = Some(crate::config::ArchiveLayout::UtcYmd);
        assert!(received(&c, &j, root, &d).is_err());
        let timestamp = 951_868_799_999;
        j.mark_ready(d.clone(), timestamp)?;
        let expected = root.join("2000/02/29").join(name);
        assert_eq!(received(&c, &j, root, &d)?, expected);
        assert_eq!(path(&c, root, d.transfer_id, timestamp)?, expected);
        std::fs::write(&expected, b"abc")?;
        let event = j.outbox()?.remove(0);
        let franzfer_core::protocol::Body::Receipt { event_id, .. } = event.body else {
            anyhow::bail!("missing READY receipt")
        };
        j.ack(event_id)?;
        j.output_intent(d.clone(), "exchange/test".into())?;
        j.mark_moved_batch(vec![d.clone()], timestamp + 1)?;
        d.publication_id = [3; 16];
        j.replay_receipt(d, timestamp + 2)?;
        drop(j);
        let j = Journal::open(&db, "dated")?;
        let moved = j.pending_archives()?.remove(0);
        assert!(moved.path.is_empty());
        assert_eq!(received(&c, &j, root, &moved)?, expected);
        std::fs::remove_file(&expected)?;
        std::fs::remove_dir(root.join("2000/02/29"))?;
        assert!(received(&c, &j, root, &moved).is_err());
        assert!(!root.join("2000/02/29").exists());
        Ok(())
    }

    #[test]
    fn date_component_must_be_a_real_directory() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        std::fs::write(root.join("1970"), b"occupied")?;
        assert!(destination(root, [0; 16], Some(0), true).is_err());
        assert_eq!(std::fs::read(root.join("1970"))?, b"occupied");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn linked_month_is_rejected_before_creating_a_day() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let root = tmp.path();
        std::fs::create_dir(root.join("1970"))?;
        std::os::unix::fs::symlink(outside.path(), root.join("1970/01"))?;
        assert!(destination(root, [0; 16], Some(0), true).is_err());
        assert!(!outside.path().join("01").exists());
        Ok(())
    }
}
