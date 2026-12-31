//! KFTP/1 object transport. The caller owns an immutable snapshot and serializes
//! operations for its transfer ID. Only a verified version may enter the outbox.
pub mod client;
mod ranges;
pub mod retention;

use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{
    Client,
    primitives::{ByteStream, Length},
    types::{CompletedMultipartUpload, CompletedPart},
};
use franzfer_core::protocol::Manifest;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

const STREAM_BUFFER: usize = 256 * 1024;
const MIN_PART: u64 = 8 * 1024 * 1024;
const MAX_SIDECAR: u64 = 32 * 1024 * 1024;

fn part_size(size: u64) -> Result<u64> {
    let len = MIN_PART.max(size.div_ceil(10_000));
    ensure!(
        len <= 5 * 1024 * 1024 * 1024,
        "file exceeds multipart capacity"
    );
    Ok(len)
}

fn check_version(version: &str) -> Result<()> {
    ensure!(
        !version.trim().is_empty()
            && version != "null"
            && version.len() <= 1024
            && !version.contains(char::is_control),
        "invalid version"
    );
    Ok(())
}

async fn verified_stream(
    client: &Client,
    bucket: &str,
    key: &str,
    version: &str,
    manifest: &Manifest,
    dest: Option<&mut fs::File>,
) -> Result<()> {
    check_version(version)?;
    let _get = crate::telemetry::S3_GET.start();
    let mut object = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .version_id(version)
        .send()
        .await?;
    ensure!(
        object.version_id() == Some(version),
        "unexpected S3 version"
    );
    ensure!(
        object.content_length() == Some(i64::try_from(manifest.size)?),
        "unexpected S3 length"
    );
    let mut dest = dest.map(|file| tokio::io::BufWriter::with_capacity(STREAM_BUFFER, file));
    let mut left = manifest.size;
    let mut digest = Sha256::new();
    while let Some(chunk) = object.body.next().await {
        let data = chunk?;
        left = left
            .checked_sub(data.len() as u64)
            .context("oversized S3 response")?;
        digest.update(&data);
        if let Some(file) = &mut dest {
            file.write_all(&data).await?;
        }
    }
    ensure!(
        left == 0 && digest.finalize()[..] == manifest.sha256,
        "S3 integrity mismatch"
    );
    if let Some(mut file) = dest {
        file.flush().await?;
    }
    Ok(())
}

pub struct DownloadOptions {
    pub force_storage: bool,
    pub workers: usize,
}

#[cfg(test)]
#[allow(dead_code)]
pub async fn get(
    client: &Client,
    bucket: &str,
    key: &str,
    version: &str,
    path: &Path,
    manifest: &Manifest,
    force_storage: bool,
) -> Result<()> {
    download(
        client,
        bucket,
        key,
        version,
        path,
        manifest,
        DownloadOptions {
            force_storage,
            workers: 1,
        },
    )
    .await
}

/// Path is a fresh, reserved staging path, never the application's final name.
pub async fn download(
    client: &Client,
    bucket: &str,
    key: &str,
    version: &str,
    path: &Path,
    manifest: &Manifest,
    options: DownloadOptions,
) -> Result<()> {
    check_version(version)?;
    part_size(manifest.size)?;
    ensure!(
        (1..=4).contains(&options.workers),
        "invalid range concurrency"
    );
    let mut file = fs::File::create_new(path).await?;
    let result = async {
        if let Some(_permits) = ranges::reserve(manifest.size, options.workers) {
            ranges::fetch(
                client,
                bucket,
                key,
                version,
                manifest,
                &mut file,
                options.workers,
            )
            .await?;
        } else {
            verified_stream(client, bucket, key, version, manifest, Some(&mut file)).await?;
        }
        if options.force_storage {
            file.sync_all().await?;
        }
        Ok(())
    }
    .await;
    drop(file);
    if result.is_err() {
        fs::remove_file(path)
            .await
            .context("remove failed S3 download")?;
    }
    result
}

fn transfer(key: &str) -> Result<&str> {
    key.rsplit('/')
        .next()
        .filter(|v| {
            v.len() == 32
                && v.bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        })
        .context("invalid S3 transfer ID")
}

pub(crate) async fn confirm(
    client: &Client,
    bucket: &str,
    key: &str,
    version: Option<&str>,
    manifest: &Manifest,
) -> Result<String> {
    lookup(client, bucket, key, version, manifest)
        .await?
        .context("missing S3 object")
}

/// Only HEAD 404 for the current key without a tombstone proves absence.
/// A denied HEAD (including profiles without ListBucket) never allows a restart.
async fn lookup(
    client: &Client,
    bucket: &str,
    key: &str,
    version: Option<&str>,
    manifest: &Manifest,
) -> Result<Option<String>> {
    if let Some(v) = version {
        check_version(v)?;
    }
    let timer = crate::telemetry::S3_HEAD.start();
    let head = match client
        .head_object()
        .bucket(bucket)
        .key(key)
        .set_version_id(version.map(str::to_owned))
        .send()
        .await
    {
        Ok(head) => head,
        Err(e)
            if version.is_none()
                && e.raw_response().is_some_and(|r| {
                    r.status().as_u16() == 404 && r.headers().get("x-amz-delete-marker").is_none()
                }) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e.into()),
    };
    drop(timer);
    let actual = head.version_id().context("missing S3 version")?;
    check_version(actual)?;
    ensure!(version.is_none_or(|v| v == actual), "wrong S3 version");
    let meta = head.metadata().context("missing S3 metadata")?;
    ensure!(
        meta.get("transfer-id").map(String::as_str) == Some(transfer(key)?)
            && meta.get("sha256") == Some(&hex::encode(manifest.sha256))
            && meta.get("size") == Some(&manifest.size.to_string())
            && head.content_length() == Some(i64::try_from(manifest.size)?),
        "S3 object conflict"
    );
    if version.is_none() {
        // Lost acknowledgement or precondition failure: metadata alone is insufficient.
        verified_stream(client, bucket, key, actual, manifest, None).await?;
    }
    Ok(Some(actual.to_owned()))
}

fn sidecar(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".multipart");
    PathBuf::from(name)
}

#[cfg(test)]
#[allow(dead_code)] // Legacy single-worker entry point for tests/claim.rs.
pub async fn put(
    client: &Client,
    bucket: &str,
    key: &str,
    path: &Path,
    manifest: &Manifest,
) -> Result<String> {
    put_with_workers(client, bucket, key, path, manifest, 1).await
}

pub async fn put_with_workers(
    client: &Client,
    bucket: &str,
    key: &str,
    path: &Path,
    manifest: &Manifest,
    workers: usize,
) -> Result<String> {
    ensure!((1..=4).contains(&workers), "invalid multipart worker count");
    transfer(key)?;
    part_size(manifest.size)?;
    let metadata = fs::symlink_metadata(path).await?;
    ensure!(
        metadata.is_file() && metadata.len() == manifest.size,
        "snapshot length changed"
    );
    if manifest.size >= MIN_PART {
        return multipart(client, bucket, key, path, manifest, workers).await;
    }
    ensure!(
        !fs::try_exists(sidecar(path)).await?,
        "multipart state for small object"
    );
    let timer = crate::telemetry::S3_PUT.start();
    let response = client
        .put_object()
        .bucket(bucket)
        .key(key)
        .if_none_match("*")
        .metadata("transfer-id", transfer(key)?)
        .metadata("sha256", hex::encode(manifest.sha256))
        .metadata("size", manifest.size.to_string())
        .body(
            ByteStream::read_from()
                .path(path)
                .buffer_size(STREAM_BUFFER)
                .length(Length::Exact(manifest.size))
                .build()
                .await?,
        )
        .send()
        .await;
    drop(timer);
    match response {
        Ok(done) => {
            confirm(
                client,
                bucket,
                key,
                Some(done.version_id().context("missing PUT version")?),
                manifest,
            )
            .await
        }
        Err(err) => confirm(client, bucket, key, None, manifest)
            .await
            .with_context(|| format!("PUT failed: {err}")),
    }
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
enum Entry {
    Intent {
        bucket: String,
        key: String,
        sha256: String,
        size: u64,
        part_size: u64,
    },
    Created {
        id: String,
    },
    Restart,
    Part {
        number: i32,
        size: u64,
        tag: String,
    },
    Finished {
        version: String,
    },
}

struct Journal {
    file: fs::File,
    upload: Option<String>,
    parts: BTreeMap<i32, (u64, String)>,
    finished: Option<String>,
}

impl Journal {
    async fn record(&mut self, entry: &Entry) -> Result<()> {
        let mut bytes = serde_json::to_vec(entry)?;
        bytes.push(b'\n');
        ensure!(
            self.file
                .metadata()
                .await?
                .len()
                .saturating_add(bytes.len() as u64)
                <= MAX_SIDECAR,
            "multipart journal too large"
        );
        self.file.write_all(&bytes).await?;
        self.file.flush().await?;
        self.file.sync_all().await?;
        Ok(())
    }

    async fn open(path: &Path, bucket: &str, key: &str, m: &Manifest, chunk: u64) -> Result<Self> {
        let name = sidecar(path);
        let fresh = match fs::symlink_metadata(&name).await {
            Ok(meta) => {
                ensure!(
                    meta.is_file() && meta.len() <= MAX_SIDECAR,
                    "unsafe multipart journal"
                );
                false
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
            Err(e) => return Err(e.into()),
        };
        let mut file = fs::OpenOptions::new()
            .create_new(fresh)
            .append(true)
            .read(true)
            .open(name)
            .await?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await?;
        let end = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        ensure!(fresh || end > 0, "incomplete multipart journal header");
        let mut journal = Self {
            file,
            upload: None,
            parts: BTreeMap::new(),
            finished: None,
        };
        let intended = Entry::Intent {
            bucket: bucket.into(),
            key: key.into(),
            sha256: hex::encode(m.sha256),
            size: m.size,
            part_size: chunk,
        };
        if end == 0 {
            journal.record(&intended).await?;
        }
        for (index, line) in bytes[..end].split_inclusive(|b| *b == b'\n').enumerate() {
            let entry: Entry = serde_json::from_slice(line)?;
            if index == 0 {
                ensure!(entry == intended, "different multipart intent");
                continue;
            }
            ensure!(
                journal.finished.is_none(),
                "multipart entry after completion"
            );
            match entry {
                Entry::Intent { .. } => anyhow::bail!("duplicate multipart intent"),
                Entry::Created { id } => {
                    ensure!(
                        journal.upload.is_none()
                            && !id.is_empty()
                            && id.len() <= 4096
                            && !id.contains(char::is_control),
                        "invalid multipart identity"
                    );
                    journal.upload = Some(id);
                }
                Entry::Restart => {
                    ensure!(
                        journal.upload.take().is_some(),
                        "multipart restart before creation"
                    );
                    journal.parts.clear();
                }
                Entry::Part { number, size, tag } => {
                    ensure!(
                        journal.upload.is_some()
                            && (1..=m.size.div_ceil(chunk) as i32).contains(&number)
                            && size == chunk.min(m.size - (number as u64 - 1) * chunk)
                            && !tag.is_empty()
                            && tag.len() <= 2048
                            && !tag.contains(char::is_control),
                        "invalid multipart part"
                    );
                    journal.parts.insert(number, (size, tag));
                }
                Entry::Finished { version } => {
                    ensure!(journal.upload.is_some(), "completion before upload");
                    check_version(&version)?;
                    journal.finished = Some(version);
                }
            }
        }
        if end != bytes.len() {
            journal.file.set_len(end as u64).await?;
            journal.file.seek(std::io::SeekFrom::End(0)).await?;
        }
        Ok(journal)
    }
}

// Each request owns a separate range reader. The coordinator is the sole
// checkpoint writer, including when a later part finishes ahead of an earlier one.
async fn upload_parts<F: Future<Output = Result<String>>>(
    journal: &mut Journal,
    remote: &BTreeMap<i32, (u64, String)>,
    length: u64,
    chunk: u64,
    workers: usize,
    mut upload: impl FnMut(i32, u64, u64) -> F,
) -> Result<CompletedMultipartUpload> {
    use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};

    // Journal::open has already checked each recorded part number and length.
    // Never use an ETag known only from ListParts to complete an upload.
    journal
        .parts
        .retain(|number, part| remote.get(number) == Some(part));
    let count = i32::try_from(length.div_ceil(chunk))?;
    let mut numbers = 1..=count;
    let mut pending = FuturesUnordered::new();
    let mut failure = None;
    let mut writable = true;
    loop {
        while failure.is_none() && pending.len() < workers {
            let Some(number) = numbers.next() else { break };
            if journal.parts.contains_key(&number) {
                continue;
            }
            let offset = (number as u64 - 1) * chunk;
            let size = chunk.min(length - offset);
            pending.push(upload(number, offset, size).map(move |result| (number, size, result)));
        }
        let Some((number, size, result)) = pending.next().await else {
            break;
        };
        // Drain all started uploads on failure. Never append past a possibly
        // torn checkpoint. Recovery will upload unrecorded parts again.
        if !writable {
            continue;
        }
        let tag = match result {
            Ok(tag) => tag,
            Err(error) => {
                failure.get_or_insert(error);
                continue;
            }
        };
        let entry = Entry::Part {
            number,
            size,
            tag: tag.clone(),
        };
        if let Err(error) = journal.record(&entry).await {
            writable = false;
            failure.get_or_insert(error);
        } else {
            journal.parts.insert(number, (size, tag));
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    ensure!(
        journal.parts.len() == count as usize,
        "incomplete multipart upload"
    );
    // CompleteMultipartUpload requires strictly ascending part numbers.
    let mut completed = CompletedMultipartUpload::builder();
    for (&number, (_, tag)) in &journal.parts {
        completed = completed.parts(
            CompletedPart::builder()
                .part_number(number)
                .e_tag(tag)
                .build(),
        );
    }
    Ok(completed.build())
}

async fn multipart(
    client: &Client,
    bucket: &str,
    key: &str,
    path: &Path,
    m: &Manifest,
    workers: usize,
) -> Result<String> {
    let chunk = part_size(m.size)?;
    let mut journal = Journal::open(path, bucket, key, m, chunk).await?;
    if let Some(v) = &journal.finished {
        let version = confirm(client, bucket, key, Some(v), m).await?;
        verified_stream(client, bucket, key, &version, m, None).await?;
        return Ok(version);
    }
    let mut remote = BTreeMap::new();
    if let Some(id) = &journal.upload {
        let mut marker = None;
        loop {
            let response = client
                .list_parts()
                .bucket(bucket)
                .key(key)
                .upload_id(id)
                .set_part_number_marker(marker.clone())
                .send()
                .await;
            let page = match response {
                Ok(page) => page,
                Err(err)
                    if err
                        .raw_response()
                        .is_some_and(|r| r.status().as_u16() == 404) =>
                {
                    if let Some(version) = lookup(client, bucket, key, None, m).await? {
                        journal
                            .record(&Entry::Finished {
                                version: version.clone(),
                            })
                            .await?;
                        return Ok(version);
                    }
                    journal.record(&Entry::Restart).await?;
                    journal.upload = None;
                    journal.parts.clear();
                    remote.clear();
                    break;
                }
                Err(err) => return Err(err.into()),
            };
            for part in page.parts() {
                let n = part.part_number().context("missing part number")?;
                let size = u64::try_from(part.size().context("missing part size")?)?;
                let tag = part.e_tag().context("missing part ETag")?.to_owned();
                ensure!(
                    (1..=m.size.div_ceil(chunk) as i32).contains(&n)
                        && !tag.is_empty()
                        && tag.len() <= 2048
                        && remote.insert(n, (size, tag)).is_none(),
                    "bad part list"
                );
            }
            if !page.is_truncated().unwrap_or(false) {
                break;
            }
            let next = page
                .next_part_number_marker()
                .context("missing pagination marker")?;
            ensure!(
                next.parse::<u32>()? > marker.as_deref().unwrap_or("0").parse::<u32>()?,
                "invalid part marker"
            );
            marker = Some(next.to_owned());
        }
    }
    if journal.upload.is_none() {
        let id = client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .metadata("transfer-id", transfer(key)?)
            .metadata("sha256", hex::encode(m.sha256))
            .metadata("size", m.size.to_string())
            .send()
            .await
            .context("check for orphaned multipart upload")?
            .upload_id
            .context("missing upload ID")?;
        journal.record(&Entry::Created { id: id.clone() }).await?;
        journal.upload = Some(id);
    }
    let id = journal.upload.clone().context("missing upload ID")?;
    let upload_id = id.as_str();
    let completed = upload_parts(
        &mut journal,
        &remote,
        m.size,
        chunk,
        workers,
        |number, offset, size| async move {
            let body = ByteStream::read_from()
                .path(path)
                .buffer_size(STREAM_BUFFER)
                .offset(offset)
                .length(Length::Exact(size))
                .build()
                .await?;
            let tag = client
                .upload_part()
                .bucket(bucket)
                .key(key)
                .upload_id(upload_id)
                .part_number(number)
                .body(body)
                .send()
                .await?
                .e_tag
                .context("missing upload ETag")?;
            ensure!(
                !tag.is_empty() && tag.len() <= 2048 && !tag.contains(char::is_control),
                "invalid upload ETag"
            );
            Ok(tag)
        },
    )
    .await?;
    let result = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(id)
        .if_none_match("*")
        .multipart_upload(completed)
        .send()
        .await;
    let version = match result {
        Ok(done) => {
            confirm(
                client,
                bucket,
                key,
                Some(done.version_id().context("missing Complete version")?),
                m,
            )
            .await?
        }
        Err(err) => match lookup(client, bucket, key, None, m).await? {
            Some(version) => version,
            None => {
                if err
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 409)
                {
                    journal.record(&Entry::Restart).await?;
                }
                return Err(err.into());
            }
        },
    };
    journal
        .record(&Entry::Finished {
            version: version.clone(),
        })
        .await?;
    Ok(version)
}

#[cfg(test)]
mod multipart_tests {
    use super::*;
    use std::{cell::Cell, time::Duration};
    use tokio::{sync::Notify, time::timeout};

    const SIZE: u64 = 2 * MIN_PART + 1;

    async fn journal(path: &Path) -> Result<Journal> {
        let m = Manifest {
            name: "file.enc".into(),
            size: SIZE,
            sha256: [42; 32],
            business_id: None,
        };
        let mut state = Journal::open(path, "bucket", "key", &m, MIN_PART).await?;
        if state.upload.is_none() {
            state
                .record(&Entry::Created {
                    id: "upload".into(),
                })
                .await?;
            state.upload = Some("upload".into());
        }
        Ok(state)
    }

    #[tokio::test]
    async fn refill_before_first_part_finishes_and_complete_in_order() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("snapshot");
        let mut state = journal(&path).await?;
        let release = &Notify::new();
        let started = &Cell::new(0);
        let complete = timeout(
            Duration::from_secs(10),
            upload_parts(
                &mut state,
                &BTreeMap::new(),
                SIZE,
                MIN_PART,
                2,
                |number, offset, size| {
                    started.set(started.get() + 1);
                    assert_eq!(offset, (number as u64 - 1) * MIN_PART);
                    assert_eq!(size, if number == 3 { 1 } else { MIN_PART });
                    async move {
                        match number {
                            1 => release.notified().await,
                            2 => assert_eq!(started.get(), 2),
                            3 => release.notify_one(),
                            _ => unreachable!(),
                        }
                        Ok(format!("tag-{number}"))
                    }
                },
            ),
        )
        .await??;
        let tags: Vec<_> = complete
            .parts()
            .iter()
            .map(|p| (p.part_number().unwrap(), p.e_tag().unwrap()))
            .collect();
        assert_eq!(tags, [(1, "tag-1"), (2, "tag-2"), (3, "tag-3")]);
        drop(state);
        assert_eq!(journal(&path).await?.parts.len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn failed_upload_drains_successes_and_resumes_only_matching_parts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("snapshot");
        let mut state = journal(&path).await?;
        let release = &Notify::new();
        let mut started = Vec::new();
        let failed = timeout(
            Duration::from_secs(10),
            upload_parts(
                &mut state,
                &BTreeMap::new(),
                SIZE,
                MIN_PART,
                2,
                |number, _, _| {
                    started.push(number);
                    async move {
                        if number == 2 {
                            release.notify_one();
                            anyhow::bail!("part failed");
                        }
                        release.notified().await;
                        Ok("tag-1".into())
                    }
                },
            ),
        )
        .await?;
        assert_eq!(failed.unwrap_err().to_string(), "part failed");
        assert_eq!(started, [1, 2]);
        state
            .record(&Entry::Part {
                number: 3,
                size: 1,
                tag: "stale".into(),
            })
            .await?;
        drop(state);
        let mut state = journal(&path).await?;
        assert_eq!(state.parts[&1].1, "tag-1");
        let remote = BTreeMap::from([
            (1, (MIN_PART, "tag-1".into())),
            (2, (MIN_PART, "remote-only".into())),
            (3, (1, "changed".into())),
        ]);
        started.clear();
        let complete = upload_parts(&mut state, &remote, SIZE, MIN_PART, 2, |number, _, _| {
            started.push(number);
            async move { Ok(format!("tag-{number}")) }
        })
        .await?;
        assert_eq!(started, [2, 3]);
        assert_eq!(complete.parts()[2].e_tag(), Some("tag-3"));
        drop(state);
        assert_eq!(journal(&path).await?.parts[&3].1, "tag-3");
        Ok(())
    }

    #[tokio::test]
    async fn failed_checkpoint_stops_new_parts_and_drains_inflight() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("snapshot");
        let mut state = journal(&path).await?;
        state.file = fs::File::open(sidecar(&path)).await?; // read-only
        let completed = &Cell::new(0);
        let result = upload_parts(
            &mut state,
            &BTreeMap::new(),
            SIZE,
            MIN_PART,
            2,
            |number, _, _| async move {
                completed.set(completed.get() + 1);
                Ok(format!("tag-{number}"))
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(completed.get(), 2);
        drop(state);
        assert!(journal(&path).await?.parts.is_empty());
        Ok(())
    }
}
