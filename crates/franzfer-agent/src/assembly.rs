//! One instance per (topic, partition, assignment generation) with private staging.
//! The caller owns disk quota, delivery deduplication and recovery/cleanup.
//! An error fences further work until the owner reconciles this partition.
use anyhow::{Context, Result, bail, ensure};
use franzfer_core::{
    new_id,
    protocol::{Body, Envelope, Manifest, chunk_range, part_count},
    sha256,
};
use franzfer_wire::Limits;
use std::{
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

#[derive(Default)]
pub struct Assembly {
    // KFTP forbids interleaving multipart transfers by a single publisher.
    active: HashMap<String, Transfer>,
    fenced: bool,
}

struct Transfer {
    begin: Envelope,
    path: PathBuf,
    // A replay can compare chunks against an installed file opened read-only.
    // Keep the original staging context even when the file lives in inbox.
    replay_stage: Option<PathBuf>,
    file: File,
    offset: u64,
    // Chunks below prefix are complete. Only arrivals beyond a gap need storage.
    prefix: u32,
    ahead: HashSet<u32>,
}

impl Transfer {
    fn first_arrival(&mut self, index: u32) -> bool {
        if index != self.prefix {
            return index > self.prefix && self.ahead.insert(index);
        }
        self.prefix += 1;
        while !self.ahead.is_empty() && self.ahead.remove(&self.prefix) {
            self.prefix += 1;
        }
        true
    }
}

fn create(dir: &Path) -> Result<(File, PathBuf)> {
    let path = dir.join(format!("{}.part", hex::encode(new_id())));
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)?;
    Ok((file, path))
}

fn finish(
    mut file: File,
    path: PathBuf,
    manifest: &Manifest,
    created: bool,
) -> Result<(Manifest, PathBuf)> {
    if created && crate::fs::force_storage() {
        let _sync = crate::telemetry::ASSEMBLY_SYNC.start();
        file.sync_all()?;
    }
    file.rewind()?;
    let (digest, length) = {
        let _hash = crate::telemetry::ASSEMBLY_HASH.start();
        sha256(&mut file)?
    };
    ensure!(
        length == manifest.size && digest == manifest.sha256,
        "file integrity mismatch"
    );
    // The .part name is disposable until installation. fs::install forces
    // both directories after the no-replace move, before READY or offset
    // advancement. A crash before installation must replay from Kafka.
    Ok((manifest.clone(), path))
}

impl Assembly {
    pub fn owns_publication(&self, e: &Envelope) -> bool {
        self.active.get(&e.sender).is_some_and(|t| {
            t.begin.transfer_id == e.transfer_id && t.begin.publication_id == e.publication_id
        })
    }

    /// Only a different original can be a replay of an earlier batch member.
    /// A reused publication ID or a targeted retry must pass the normal checks.
    pub fn interrupted_by_original(&self, e: &Envelope) -> bool {
        e.target.is_none()
            && self.active.get(&e.sender).is_some_and(|t| {
                t.begin.target.is_none()
                    && t.begin.transfer_id != e.transfer_id
                    && t.begin.publication_id != e.publication_id
            })
    }

    pub fn accept(
        &mut self,
        envelope: &Envelope,
        dir: &Path,
        limits: &Limits,
    ) -> Result<Option<(Manifest, PathBuf)>> {
        self.accept_with_inbox(envelope, dir, limits, None)
    }

    pub fn accept_with_inbox(
        &mut self,
        envelope: &Envelope,
        dir: &Path,
        limits: &Limits,
        existing: Option<&Path>,
    ) -> Result<Option<(Manifest, PathBuf)>> {
        ensure!(!self.fenced, "assembly requires reconciliation");
        let result = self.process(envelope, dir, limits, existing);
        self.fenced = result.is_err();
        result
    }

    fn process(
        &mut self,
        e: &Envelope,
        dir: &Path,
        l: &Limits,
        existing: Option<&Path>,
    ) -> Result<Option<(Manifest, PathBuf)>> {
        let active = self.active.get_mut(&e.sender);
        if let Some(t) = active.as_ref() {
            let b = &t.begin;
            ensure!(
                b.route == e.route
                    && b.revision == e.revision
                    && b.target == e.target
                    && b.transfer_id == e.transfer_id
                    && b.publication_id == e.publication_id
                    && t.replay_stage.as_deref().or_else(|| t.path.parent()) == Some(dir),
                "active transfer context mismatch"
            );
        }
        match &e.body {
            Body::Inline { manifest, data } => {
                ensure!(active.is_none(), "unexpected Inline during multipart");
                ensure!(
                    manifest.size <= l.max_file_bytes
                        && data.len() <= l.max_record_bytes
                        && data.len() as u64 == manifest.size,
                    "inline size outside limits"
                );
                if let Some(path) = existing {
                    ensure!(manifest.matches_data(data), "inline integrity mismatch");
                    return finish(crate::fs::regular(path)?, path.to_owned(), manifest, false)
                        .map(Some);
                }
                let (mut file, path) = create(dir)?;
                {
                    let _write = crate::telemetry::ASSEMBLY_WRITE.start();
                    file.write_all(data)?;
                }
                finish(file, path, manifest, true).map(Some)
            }
            Body::Begin {
                manifest,
                chunk_bytes,
                part_count: n,
            } => {
                ensure!(
                    manifest.size <= l.max_file_bytes
                        && *chunk_bytes as usize <= l.max_record_bytes
                        && *n <= l.max_parts
                        && part_count(manifest.size, *chunk_bytes) == Some(*n),
                    "invalid multipart geometry"
                );
                if let Some(t) = active {
                    ensure!(t.begin.body == e.body, "conflicting Begin");
                } else {
                    let (file, path) = match existing {
                        Some(path) => (crate::fs::regular(path)?, path.to_owned()),
                        None => create(dir)?,
                    };
                    self.active.insert(
                        e.sender.clone(),
                        Transfer {
                            begin: e.clone(),
                            file,
                            path,
                            replay_stage: existing.map(|_| dir.to_owned()),
                            offset: 0,
                            prefix: 0,
                            ahead: HashSet::new(),
                        },
                    );
                }
                Ok(None)
            }
            Body::Chunk { index, data } => {
                let t = active.context("Chunk without Begin")?;
                let Body::Begin {
                    manifest,
                    chunk_bytes,
                    ..
                } = &t.begin.body
                else {
                    unreachable!()
                };
                let range = chunk_range(manifest.size, *chunk_bytes, *index)
                    .context("invalid chunk index")?;
                ensure!(
                    data.len() <= l.max_record_bytes
                        && data.len() as u64 == range.end - range.start,
                    "invalid chunk length"
                );
                if t.offset != range.start {
                    t.file.seek(SeekFrom::Start(range.start))?;
                }
                if !t.first_arrival(*index) || t.replay_stage.is_some() {
                    let mut buf = [0_u8; 8192];
                    for expected in data.chunks(buf.len()) {
                        let part = &mut buf[..expected.len()];
                        t.file.read_exact(part)?;
                        ensure!(part == expected, "conflicting chunk data");
                    }
                } else {
                    let _write = crate::telemetry::ASSEMBLY_WRITE.start();
                    t.file.write_all(data)?;
                }
                t.offset = range.end;
                Ok(None)
            }
            Body::End {
                part_count: n,
                sha256,
            } => {
                let t = self.active.remove(&e.sender).context("End without Begin")?;
                let Body::Begin {
                    manifest,
                    part_count: count,
                    ..
                } = &t.begin.body
                else {
                    unreachable!()
                };
                ensure!(
                    count == n && &manifest.sha256 == sha256,
                    "End conflicts with Begin"
                );
                ensure!(t.prefix == *count, "incomplete transfer");
                finish(t.file, t.path, manifest, t.replay_stage.is_none()).map(Some)
            }
            Body::Claim { .. } | Body::Receipt { .. } => bail!("non-file event in assembly"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn corpus() -> Value {
        serde_json::from_str(include_str!("../../../tests/wire/vectors.json")).unwrap()
    }

    fn message(id: &str) -> Envelope {
        let suite = corpus();
        let v = suite["vectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["id"] == id)
            .unwrap();
        franzfer_wire::decode(
            v["topic"].as_str().unwrap(),
            &hex::decode(v["key_hex"].as_str().unwrap()).unwrap(),
            &hex::decode(v["value_hex"].as_str().unwrap()).unwrap(),
            &Limits::default(),
        )
        .unwrap()
    }

    #[test]
    fn assembly_vectors() {
        for sequence in corpus()["sequences"].as_array().unwrap() {
            let dir = tempfile::tempdir().unwrap();
            let mut assembly = Assembly::default();
            let mut result = Ok(None);
            for id in sequence["ids"].as_array().unwrap() {
                result = assembly.accept(
                    &message(id.as_str().unwrap()),
                    dir.path(),
                    &Limits::default(),
                );
                if !matches!(result, Ok(None)) {
                    break;
                }
            }
            match sequence["expected"].as_str().unwrap() {
                "ready" => {
                    let (manifest, path) = result.unwrap().unwrap();
                    assert_eq!(manifest.size, 9);
                    assert_eq!(std::fs::read(path).unwrap(), b"123456789");
                }
                reason => {
                    let error = result.unwrap_err();
                    assert!(error.to_string().contains(reason), "{error}");
                    assert!(
                        assembly
                            .accept(&message("begin"), dir.path(), &Limits::default())
                            .is_err()
                    );
                }
            }
        }
    }

    #[test]
    fn coverage_and_file_position_diverge_when_filling_a_gap() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut a = Assembly::default();
        let limits = Limits::default();
        assert!(a.accept(&message("begin"), dir.path(), &limits)?.is_none());
        for (id, prefix, ahead) in [
            ("chunk0", 1, 0),
            ("chunk2", 1, 1),
            ("chunk2", 1, 1),
            ("chunk1", 3, 0),
            ("chunk2", 3, 0),
        ] {
            let e = message(id);
            assert!(a.accept(&e, dir.path(), &limits)?.is_none());
            let t = a.active.get_mut(&e.sender).unwrap();
            assert_eq!((t.prefix, t.ahead.len()), (prefix, ahead));
            assert_eq!(t.file.stream_position()?, t.offset);
        }
        assert!(a.accept(&message("end"), dir.path(), &limits)?.is_some());
        Ok(())
    }

    #[test]
    fn r3_08_sync_failure_fences_completed_assembly() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let limits = Limits::default();
        let mut a = Assembly::default();
        for id in ["begin", "chunk0", "chunk1", "chunk2"] {
            assert!(a.accept(&message(id), dir.path(), &limits)?.is_none());
        }
        let end = message("end");
        let t = a.active.get_mut(&end.sender).unwrap();
        // Substitute a handle on which the OS rejects sync_all. Keep the
        // production completion path and avoid a process-wide fault switch.
        #[cfg(unix)]
        let bad = {
            use std::os::{fd::OwnedFd, unix::net::UnixStream};
            File::from(OwnedFd::from(UnixStream::pair()?.0))
        };
        #[cfg(windows)]
        let bad = File::open(&t.path)?;
        let failure = bad.sync_all().unwrap_err().raw_os_error();
        t.file = bad;
        let error = a.accept(&end, dir.path(), &limits).unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            failure
        );
        assert!(a.fenced);
        assert!(a.accept(&end, dir.path(), &limits).is_err());
        Ok(())
    }

    #[test]
    fn inline_unique_and_synced() {
        let dir = tempfile::tempdir().unwrap();
        let mut a = Assembly::default();
        for id in ["empty", "inline", "single"] {
            let e = message(id);
            let (m, path) = a
                .accept(&e, dir.path(), &Limits::default())
                .unwrap()
                .unwrap();
            assert!(m.matches_data(&std::fs::read(path).unwrap()));
        }
        assert_eq!(dir.path().read_dir().unwrap().count(), 3);
    }

    /// Same indices as the 58-part hole seen in the JVM lab, scaled to one
    /// byte per part. The last part makes the sparse file the correct size.
    #[test]
    fn legacy_middle_hole_is_never_ready() -> Result<()> {
        const COUNT: u32 = 1611;
        let (digest, size) = sha256(&vec![1u8; COUNT as usize][..])?;
        for (omit, expected) in [
            (true, "incomplete transfer"),
            (false, "file integrity mismatch"),
        ] {
            let dir = tempfile::tempdir()?;
            let mut a = Assembly::default();
            let limits = Limits::default();
            let mut e = message("begin");
            let Body::Begin {
                manifest,
                chunk_bytes,
                part_count,
            } = &mut e.body
            else {
                unreachable!()
            };
            *chunk_bytes = 1;
            *part_count = COUNT;
            manifest.size = size;
            manifest.sha256 = digest;
            assert!(a.accept(&e, dir.path(), &limits)?.is_none());
            for index in 0..COUNT {
                let missing = (122..180).contains(&index);
                if omit && missing {
                    continue;
                }
                e.body = Body::Chunk {
                    index,
                    data: vec![u8::from(!missing)],
                };
                assert!(a.accept(&e, dir.path(), &limits)?.is_none());
            }
            let t = &a.active[&e.sender];
            assert_eq!(t.file.metadata()?.len(), size);
            if !omit {
                assert_eq!(t.prefix, COUNT);
                assert_eq!(t.ahead.capacity(), 0);
            }
            e.body = Body::End {
                part_count: COUNT,
                sha256: digest,
            };
            let err = a.accept(&e, dir.path(), &limits).unwrap_err();
            assert_eq!(err.to_string(), expected);
            assert!(a.fenced);
        }
        Ok(())
    }

    #[test]
    fn context_index_length_and_limits() {
        let dir = tempfile::tempdir().unwrap();
        let l = Limits::default();
        for i in 0..5 {
            let mut a = Assembly::default();
            let mut e = message("chunk0");
            assert!(
                a.accept(&message("begin"), dir.path(), &l)
                    .unwrap()
                    .is_none()
            );
            match i {
                0 => e.publication_id = new_id(),
                1 => e.transfer_id = new_id(),
                2 => {
                    e.body = Body::Chunk {
                        index: 3,
                        data: vec![0],
                    }
                }
                3 => {
                    e.body = Body::Chunk {
                        index: 0,
                        data: vec![0],
                    }
                }
                _ => {
                    e.body = Body::End {
                        part_count: 3,
                        sha256: [0; 32],
                    }
                }
            }
            assert!(a.accept(&e, dir.path(), &l).is_err());
        }
        let low = Limits {
            max_file_bytes: 8,
            ..l
        };
        for id in ["begin", "inline", "chunk0", "end", "receipt", "claim"] {
            assert!(
                Assembly::default()
                    .accept(&message(id), dir.path(), &low)
                    .is_err()
            );
        }
    }
}
