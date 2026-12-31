use crate::{config::Config, fs, kafka, now, telemetry};
use anyhow::{Context, Result, ensure};
use franzfer_core::{new_id, protocol::*, sha256};
use franzfer_state::{CapturedPlan, Journal, Transfer};
use rdkafka::producer::FutureProducer;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    io::Read,
    path::{Path, PathBuf},
};

pub(crate) mod durable_replay;
mod prefetch;

#[derive(Serialize, Deserialize)]
pub(crate) struct Plan {
    pub(crate) created: u64,
    pub(crate) partition: i32,
    pub(crate) object: bool,
    pub(crate) chunk: u32,
}

fn source_name(t: &Transfer) -> Result<&str> {
    let name = Path::new(&t.source)
        .file_name()
        .and_then(|n| n.to_str())
        .context("invalid UTF-8 name")?;
    fs::name(name)?;
    Ok(name)
}

// An original within the multipart budget fits the configured header reserve.
// Replay adds a target to the header, so check both alternatives before
// registering the replay. UUIDs and digest have fixed width.
fn check_budget(c: &Config, t: &Transfer, size: u64, replay: Option<(&str, u64)>) -> Result<()> {
    if c.mode != crate::config::Mode::KafkaOnly
        || (replay.is_none() && size <= u64::from(c.chunk_bytes) * u64::from(c.max_parts))
    {
        return Ok(());
    }
    let m = Manifest {
        name: source_name(t)?.into(),
        sha256: [0; 32],
        size,
        business_id: None,
    };
    let mut header = Envelope {
        minor: 0,
        route: t.route.clone(),
        revision: t.revision,
        sender: t.sender.clone(),
        transfer_id: t.id,
        publication_id: t.id,
        created_ms: replay.map_or_else(now, |(_, created)| created),
        target: replay.map(|(recipient, _)| recipient.to_owned()),
        body: Body::End {
            part_count: 1,
            sha256: m.sha256,
        },
    };
    if franzfer_wire::inline_len(&header, &m).is_some_and(|n| n <= c.max_record_bytes) {
        return Ok(());
    }
    let parts = part_count(size, c.chunk_bytes)
        .filter(|&n| n <= c.max_parts)
        .context("file exceeds both inline and part limits")?;
    header.body = Body::Begin {
        manifest: m,
        chunk_bytes: c.chunk_bytes,
        part_count: parts,
    };
    franzfer_wire::encode(&header, &c.limits()).context("replay Begin exceeds record budget")?;
    Ok(())
}

pub(crate) fn input_length(path: &Path) -> Result<u64> {
    fs::single_link_len(&fs::regular(path)?)
}

fn resume_claim(c: &Config, t: &Transfer) -> Result<()> {
    source_name(t)?;
    let src = Path::new(&t.source);
    let dst = Path::new(&t.spool);
    let relative = src
        .strip_prefix(&c.exchange)
        .context("claim outside exchange")?;
    ensure!(
        relative
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
            && dst
                == c.state
                    .join("spool")
                    .join(format!("{}.bin", hex::encode(t.id))),
        "invalid claim path"
    );
    // A changed filter must not strand an already claimed file. Recheck
    // both roots, even if the original directory was replaced after a crash.
    fs::root(src.parent().context("missing source directory")?)?;
    fs::root(&c.state.join("spool"))?;
    input_length(if dst.try_exists()? { dst } else { src })?;
    fs::resume_capture(src, dst, c.max_file_bytes)
}

fn snapshot(t: &Transfer, c: &Config) -> Result<Manifest> {
    let name = source_name(t)?;
    let _hash = telemetry::SENDER_HASH.start();
    let (digest, size) = sha256(fs::regular(Path::new(&t.spool))?)?;
    ensure!(size <= c.max_file_bytes, "snapshot too large");
    Ok(Manifest {
        name: name.into(),
        sha256: digest,
        size,
        business_id: None,
    })
}

impl Plan {
    fn new(t: &Transfer, c: &Config, size: u64) -> Result<Self> {
        Ok(Self {
            created: now(),
            partition: partition(&t.id, c.partitions).context("no partitions")? as i32,
            object: c.use_s3(size),
            chunk: c.chunk_bytes,
        })
    }
}
struct Prepared {
    transfer: Transfer,
    manifest: Manifest,
    publication: Id,
    plan: Plan,
    #[cfg(feature = "s3")]
    bound: Option<String>,
}

fn archive(c: &Config, jobs: &[Prepared]) -> Result<()> {
    let Some(dir) = &c.sender_archive_dir else {
        return Ok(());
    };
    // The scan owner holds the archive lock. Finish all copies before any
    // parallel S3 upload can start, including uploads ahead of Kafka sends.
    for job in jobs {
        let id = job.transfer.id;
        let m = &job.manifest;
        telemetry::files::SENDER_ARCHIVED.run(id, m.size, || {
            fs::archive_copy(
                Path::new(&job.transfer.spool),
                &crate::archive::path(c, dir, id, job.plan.created)?,
                m.sha256,
                m.size,
                c.reserve_free_bytes,
            )
        })?;
    }
    Ok(())
}

#[cfg(feature = "s3")]
async fn upload(c: &Config, j: &Journal, job: &Prepared, replay: bool) -> Result<String> {
    let s = c.store.as_ref().context("missing S3 configuration")?;
    let key = c.object_key(&job.transfer.id)?;
    let path = Path::new(&job.transfer.spool);
    let marker = path.with_extension("version");
    let bound = j.object_version(job.transfer.id, key.clone())?;
    if bound.is_some() || marker.try_exists()? {
        let version = match bound {
            Some(v) => v,
            None => std::fs::read_to_string(&marker)?,
        };
        let started = std::time::Instant::now();
        let result = crate::s3::confirm(
            &crate::object_client(s)?,
            &s.bucket,
            &key,
            Some(&version),
            &job.manifest,
        )
        .await;
        telemetry::files::S3_CONFIRM.finish(
            job.transfer.id,
            Some(job.manifest.size),
            started,
            result,
        )
    } else {
        ensure!(!replay, "cannot replay without confirmed object version");
        let client = crate::object_client(s)?;
        let upload = telemetry::SENDER_UPLOAD.start();
        let started = std::time::Instant::now();
        let result = crate::s3::put_with_workers(
            &client,
            &s.bucket,
            &key,
            path,
            &job.manifest,
            c.s3_part_workers,
        )
        .await;
        drop(upload);
        telemetry::files::S3_UPLOAD.finish(
            job.transfer.id,
            Some(job.manifest.size),
            started,
            result,
        )
    }
}

#[cfg(feature = "s3")]
fn bind_marker(job: &mut Prepared, version: String) -> Result<()> {
    let _marker = telemetry::SENDER_MARKER.start();
    let marker = Path::new(&job.transfer.spool).with_extension("version");
    if marker.try_exists()? {
        ensure!(
            std::fs::read_to_string(&marker)? == version,
            "S3 version marker conflict"
        );
    }
    // Existing markers remain conflict witnesses. New versions already live
    // in the committed object_ready_batch transaction before any Claim.
    job.bound = Some(version);
    Ok(())
}

#[cfg(feature = "s3")]
fn wave_len(jobs: &[Prepared], workers: usize) -> usize {
    jobs.iter()
        .take(workers.min(crate::config::WORKER_LIMIT))
        .take_while(|job| job.plan.object && job.bound.is_none())
        .count()
}

#[cfg(feature = "s3")]
fn bind_results(
    j: &Journal,
    jobs: &mut [Prepared],
    versions: Vec<Result<String>>,
    replay: bool,
    mut key: impl FnMut(&Id) -> Result<String>,
) -> Result<()> {
    ensure!(jobs.len() == versions.len(), "missing upload results");
    if !replay {
        let mut bindings = Vec::new();
        for (job, result) in jobs.iter().zip(&versions) {
            if let Ok(version) = result {
                bindings.push((
                    job.transfer.id,
                    job.publication,
                    key(&job.transfer.id)?,
                    version.clone(),
                ));
            }
        }
        if !bindings.is_empty() {
            j.object_ready_batch(bindings)?;
        }
    }
    let mut outcome = Ok(());
    for (job, result) in jobs.iter_mut().zip(versions) {
        // Preserve the first failure, but pin every other confirmed version.
        // The entire wave remains unpublished until recovery on any error.
        let bound = result.and_then(|version| bind_marker(job, version));
        if outcome.is_ok() {
            outcome = bound;
        }
    }
    outcome
}

#[cfg(feature = "s3")]
async fn prepare_wave(c: &Config, j: &Journal, jobs: &mut [Prepared], replay: bool) -> Result<()> {
    // Cap the unbound prefix even when a route captures up to 128 inputs.
    let count = wave_len(jobs, crate::config::WORKER_LIMIT);
    if count == 0 {
        return Ok(());
    }
    let wave = &mut jobs[..count];
    let versions = {
        let _wall = telemetry::OBJECT.start();
        collect_uploads(
            wave.iter().map(|job| upload(c, j, job, replay)),
            c.upload_workers,
        )
        .await
    };
    if c.upload_workers > 1 {
        telemetry::UPLOAD_WAVES.observe(versions.len());
    }
    bind_results(j, &mut wave[..versions.len()], versions, replay, |id| {
        c.object_key(id)
    })
}

// Replace completed requests immediately. Stop admitting work on first error,
// drain requests already started and bind their successes in input order.
#[cfg(feature = "s3")]
async fn collect_uploads<F: Future<Output = Result<String>>>(
    jobs: impl Iterator<Item = F>,
    workers: usize,
) -> Vec<Result<String>> {
    use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
    let mut pending = FuturesUnordered::new();
    let mut jobs = jobs.enumerate();
    let mut done = Vec::new();
    let mut failed = false;
    loop {
        while !failed && pending.len() < workers {
            let Some((index, task)) = jobs.next() else {
                break;
            };
            pending.push(task.map(move |result| (index, result)));
        }
        let Some((index, result)) = pending.next().await else {
            break;
        };
        failed |= result.is_err();
        done.push((index, result));
    }
    done.sort_unstable_by_key(|(index, _)| *index);
    done.into_iter().map(|(_, result)| result).collect()
}

fn prepare_snapshot(
    c: &Config,
    j: &Journal,
    t: Transfer,
    target: Option<&str>,
) -> Result<Prepared> {
    ensure!(
        t.route == c.route && t.revision == c.revision && t.sender == c.sender,
        "wrong journal route"
    );
    let stage = j.stage(t.id)?;
    if let Some(recipient) = target {
        // A replay request cannot take ownership of an unfinished input.
        ensure!(
            c.recipients.iter().any(|r| r.id == recipient),
            "unknown recipient"
        );
        ensure!(
            stage.as_deref() == Some("PUBLISHED"),
            "replay before original publication"
        );
    } else if stage.as_deref() == Some("CLAIM_INTENT") {
        let _capture = telemetry::SENDER_CAPTURE.start();
        resume_claim(c, &t)?;
    }
    let m = snapshot(&t, c).inspect_err(|err| telemetry::files::CAPTURE.report(t.id, err))?;
    let (publication_id, plan) = match j.plan_for(t.id)? {
        Some((id, v)) => {
            j.captured(t.id, m.sha256, m.size)?;
            let plan = serde_json::from_slice::<Plan>(&v)?;
            if c.mode == crate::config::Mode::KafkaOnly {
                ensure!(
                    !plan.object
                        && plan.chunk == c.chunk_bytes
                        && u32::try_from(plan.partition).ok() == partition(&t.id, c.partitions),
                    "stored Kafka plan conflicts with route"
                );
            }
            (id, plan)
        }
        None => {
            ensure!(target.is_none(), "missing original replay plan");
            let plan = Plan::new(&t, c, m.size)?;
            let id = new_id();
            j.captured_plan(t.id, m.sha256, m.size, id, serde_json::to_vec(&plan)?)?;
            (id, plan)
        }
    };
    Ok(Prepared {
        transfer: t,
        manifest: m,
        publication: publication_id,
        plan,
        #[cfg(feature = "s3")]
        bound: None,
    })
}

impl Prepared {
    fn retarget(
        &mut self,
        c: &Config,
        recipient: &str,
        publication: Id,
        created: u64,
    ) -> Result<()> {
        if c.mode == crate::config::Mode::KafkaOnly {
            check_budget(
                c,
                &self.transfer,
                self.manifest.size,
                Some((recipient, created)),
            )?;
            self.plan.created = created;
        }
        self.publication = publication;
        Ok(())
    }
}

async fn prepare_pending(
    c: &Config,
    j: &Journal,
    t: Transfer,
    target: Option<&str>,
) -> Result<Prepared> {
    let mut job = prepare_snapshot(c, j, t, target)?;
    if let Some(recipient) = target {
        job.retarget(c, recipient, new_id(), now())?;
        j.replay(job.transfer.id, job.publication, recipient.to_owned())?;
    } else {
        archive(c, std::slice::from_ref(&job))?;
    }
    #[cfg(feature = "s3")]
    prepare_wave(c, j, std::slice::from_mut(&mut job), target.is_some()).await?;
    Ok(job)
}

async fn publish(
    c: &Config,
    j: &Journal,
    p: &FutureProducer,
    t: Transfer,
    target: Option<String>,
) -> Result<()> {
    let job = prepare_pending(c, j, t, target.as_deref()).await?;
    let id = job.transfer.id;
    let publication_id = job.publication;
    let size = job.manifest.size;
    let original = target.is_none();
    // Recovery confirms each job immediately. Targeted replays use a separate topic.
    publish_ready(c, p, job, target)
        .await
        .inspect_err(|err| telemetry::files::PUBLISH.report(id, err))?;
    if original {
        j.published(id, publication_id)?;
    }
    report_published(id, size);
    Ok(())
}

async fn publish_ready(
    c: &Config,
    p: &FutureProducer,
    prepared: Prepared,
    target: Option<String>,
) -> Result<()> {
    let _publish = telemetry::SENDER_PUBLISH.start();
    let Prepared {
        transfer: t,
        manifest: m,
        publication: publication_id,
        plan,
        #[cfg(feature = "s3")]
        bound,
    } = prepared;
    let path = Path::new(&t.spool);
    let mut e = Envelope {
        minor: 0,
        route: t.route,
        revision: t.revision,
        sender: t.sender,
        transfer_id: t.id,
        publication_id,
        created_ms: if target.is_some() && c.mode != crate::config::Mode::KafkaOnly {
            now()
        } else {
            plan.created
        },
        target,
        body: Body::End {
            part_count: 1,
            sha256: m.sha256,
        },
    };
    let part = plan.partition;
    if plan.object {
        #[cfg(not(feature = "s3"))]
        anyhow::bail!("requires S3");
        #[cfg(feature = "s3")]
        {
            let s = c.store.as_ref().context("missing S3 configuration")?;
            let key = c.object_key(&t.id)?;
            let version = bound.context("missing durable S3 version")?;
            e.body = Body::Claim {
                manifest: m,
                profile: s.profile.clone(),
                object_key: key,
                version_id: version,
            };
            let _send = telemetry::SENDER_KAFKA.start();
            kafka::send(p, c, &e, part).await?;
        }
    } else if franzfer_wire::inline_len(&e, &m).is_some_and(|n| n <= c.max_record_bytes) {
        let mut data = Vec::new();
        let read = telemetry::SENDER_READ.start();
        fs::regular(path)?.take(m.size + 1).read_to_end(&mut data)?;
        drop(read);
        // wire::encode verifies size and SHA-256 against this manifest
        // before enqueueing. Avoid hashing the same immutable bytes twice.
        e.body = Body::Inline { manifest: m, data };
        let _send = telemetry::SENDER_KAFKA.start();
        kafka::send(p, c, &e, part).await?;
    } else {
        let n = part_count(m.size, plan.chunk).context("invalid chunk count")?;
        ensure!(n <= c.max_parts, "part limit");
        e.body = Body::Begin {
            manifest: m.clone(),
            chunk_bytes: plan.chunk,
            part_count: n,
        };
        // Measure wall time inside the send calls only. In-flight records
        // overlap local reads and hashing, so do not sum delivery latencies.
        let begin = telemetry::SENDER_KAFKA.start();
        kafka::send(p, c, &e, part).await?;
        drop(begin);
        let mut f = fs::regular(path)?;
        if prefetch::enabled(m.size, plan.chunk) {
            prefetch::send(c, p, &mut e, &plan, f, &m, n).await?;
        } else {
            let mut digest = sha2::Sha256::default();
            use sha2::Digest;
            let mut window = kafka::ChunkWindow::new(c, part);
            for i in 0..n {
                let range = chunk_range(m.size, plan.chunk, i).context("invalid chunk index")?;
                let mut data = vec![0; (range.end - range.start) as usize];
                let read = telemetry::SENDER_READ.start();
                f.read_exact(&mut data)?;
                drop(read);
                let verify = telemetry::SENDER_VERIFY.start();
                digest.update(&data);
                drop(verify);
                e.body = Body::Chunk { index: i, data };
                let _send = telemetry::SENDER_KAFKA.start();
                window.push(p, c, &e).await?;
            }
            let drain = telemetry::SENDER_KAFKA.start();
            window.finish().await?;
            drop(drain);
            ensure!(
                <[u8; 32]>::from(digest.finalize()) == m.sha256 && f.read(&mut [0])? == 0,
                "snapshot changed"
            );
        }
        e.body = Body::End {
            part_count: n,
            sha256: m.sha256,
        };
        let _send = telemetry::SENDER_KAFKA.start();
        kafka::send(p, c, &e, part).await?;
    }
    Ok(())
}

fn report_published(id: Id, size: u64) {
    crate::telemetry::COUNTERS
        .published
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    crate::telemetry::published(id, size);
}
enum Entries {
    Flat(Box<std::fs::ReadDir>),
    Tree(std::vec::IntoIter<PathBuf>),
}

fn selected(c: &Config, name: &str) -> Result<bool> {
    if name.starts_with('.')
        || name.ends_with(".part")
        || name.ends_with(".tmp")
        || (!c.include_suffixes.is_empty() && !c.include_suffixes.iter().any(|s| name.ends_with(s)))
        || c.include_regex
            .as_ref()
            .is_some_and(|re| !re.is_match(name))
    {
        return Ok(false);
    }
    fs::name(name)?;
    Ok(true)
}

impl Entries {
    fn start(c: &Config) -> Result<Self> {
        if !c.scan_recursive {
            return Ok(Self::Flat(Box::new(std::fs::read_dir(&c.exchange)?)));
        }
        // The wire manifest has one basename. Check the entire candidate set
        // before any claim, while bounding memory even for ignored entries.
        let mut dirs = vec![(c.exchange.clone(), 0)];
        let mut files = Vec::new();
        let mut names = HashSet::new();
        let mut remaining = 65_536usize;
        let mut bytes = 16 * 1024 * 1024usize;
        #[cfg(unix)]
        let mut visited = HashSet::new();
        #[cfg(unix)]
        let device = std::os::unix::fs::MetadataExt::dev(&c.exchange.metadata()?);
        while let Some((dir, depth)) = dirs.pop() {
            fs::root(&dir)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let meta = dir.metadata()?;
                ensure!(
                    meta.dev() == device && visited.insert(meta.ino()),
                    "recursive scan encountered a repeated directory or another device"
                );
            }
            for entry in std::fs::read_dir(&dir)? {
                let entry = entry?;
                remaining = remaining
                    .checked_sub(1)
                    .context("recursive scan entry limit")?;
                let raw = entry.file_name();
                let name = raw.to_str().context("invalid UTF-8 name")?;
                if name.starts_with('.') {
                    continue;
                }
                let kind = entry.file_type()?;
                ensure!(!kind.is_symlink(), "link in recursive scan");
                let path = entry.path();
                bytes = bytes
                    .checked_sub(path.as_os_str().len())
                    .context("recursive scan path limit")?;
                if kind.is_dir() {
                    ensure!(depth < 32, "recursive scan depth limit");
                    fs::name(name)?;
                    dirs.push((path, depth + 1));
                } else if selected(c, name)? {
                    ensure!(kind.is_file(), "not a regular input");
                    ensure!(
                        names.insert(name.to_lowercase()),
                        "duplicate recursive filename"
                    );
                    files.push(path);
                }
            }
        }
        Ok(Self::Tree(files.into_iter()))
    }

    fn next(&mut self, c: &Config) -> Result<Option<PathBuf>> {
        match self {
            Self::Tree(paths) => Ok(paths.next()),
            Self::Flat(entries) => {
                for entry in entries {
                    let entry = entry?;
                    if selected(c, entry.file_name().to_str().context("invalid UTF-8 name")?)?
                        && !entry.file_type()?.is_dir()
                    {
                        return Ok(Some(entry.path()));
                    }
                }
                Ok(None)
            }
        }
    }
}

#[derive(Default)]
struct Inputs {
    spool: fs::SenderSpool,
    entries: Option<Entries>,
    held: Option<PathBuf>,
}
impl Inputs {
    fn scheduled_batch(
        &mut self,
        c: &Config,
        mut clock: impl FnMut() -> u64,
    ) -> Result<Vec<Transfer>> {
        let Some(window) = c.capture_window_utc else {
            return self.next_batch(c);
        };
        if !window.contains(clock()) {
            return Ok(Vec::new());
        }
        let batch = self.next_batch(c)?;
        // A recursive scan can cross the boundary. No CLAIM_INTENT exists
        // yet, so the next scan can safely rediscover the entire batch.
        if !window.contains(clock()) {
            return Ok(Vec::new());
        }
        Ok(batch)
    }

    fn next_batch(&mut self, c: &Config) -> Result<Vec<Transfer>> {
        // Group metadata only. Never read a whole batch of file contents into memory.
        // A larger first file travels alone, still subject to max_file_bytes
        // and available spool space. The batch limit cannot starve it.
        let _scan = telemetry::SENDER_SCAN.start();
        let entries = match self.entries.as_mut() {
            Some(entries) => entries,
            None => self.entries.insert(Entries::start(c)?),
        };
        let mut budget = 0;
        let mut batch: Vec<Transfer> = Vec::new();
        let mut bytes = 0u64;
        while batch.len() < c.capture_batch_files && bytes < c.capture_batch_bytes {
            let path = if let Some(path) = self.held.take() {
                path
            } else if let Some(path) = entries.next(c)? {
                path
            } else {
                break;
            };
            if c.scan_recursive {
                // capture_sources synchronizes exactly one source directory.
                if batch
                    .first()
                    .is_some_and(|t| Path::new(&t.source).parent() != path.parent())
                {
                    self.held = Some(path);
                    break;
                }
                if batch.is_empty() {
                    fs::root(path.parent().context("missing source directory")?)?;
                }
            }
            let length = input_length(&path)?;
            // Admission only. Previously journaled claims always finish under their original ID.
            if c.skip_empty_files && length == 0 {
                continue;
            }
            ensure!(length <= c.max_file_bytes, "file too large");
            let total = bytes.checked_add(length).context("scan size overflow")?;
            if batch.is_empty() {
                let _space = telemetry::SENDER_SPACE.start();
                budget = self.spool.capacity(c)?;
                ensure!(
                    length <= budget,
                    fs::no_space("spool quota or disk reserve exhausted")
                );
            } else if total > budget.min(c.capture_batch_bytes) {
                self.held = Some(path);
                break;
            }
            bytes = total;
            let id = new_id();
            let t = Transfer {
                id,
                route: c.route.clone(),
                revision: c.revision,
                sender: c.sender.clone(),
                source: path.to_str().context("source path")?.into(),
                spool: c
                    .state
                    .join("spool")
                    .join(format!("{}.bin", hex::encode(id)))
                    .to_str()
                    .context("spool path")?
                    .into(),
            };
            check_budget(c, &t, length, None)?;
            batch.push(t);
        }
        Ok(batch)
    }
}

struct Acknowledged {
    transfer: Id,
    publication: Id,
    size: u64,
}

impl From<&Prepared> for Acknowledged {
    fn from(job: &Prepared) -> Self {
        Self {
            transfer: job.transfer.id,
            publication: job.publication,
            size: job.manifest.size,
        }
    }
}

/// A live scan yields after each publication, even with a large backlog.
/// A new session always resumes prior journal intents before claiming files.
pub struct Scan {
    pending: std::vec::IntoIter<Transfer>,
    inputs: Inputs,
    prepared: std::vec::IntoIter<Prepared>,
    acknowledged: Vec<Acknowledged>,
}
impl Scan {
    pub fn start(j: &Journal, resume: bool) -> Result<Self> {
        // A failed publish always ends the session. Only a new session can
        // inherit unfinished jobs; idle scans need no journal round trip.
        Ok(Self {
            pending: if resume { j.unfinished()? } else { Vec::new() }.into_iter(),
            inputs: Inputs::default(),
            prepared: Default::default(),
            acknowledged: Vec::with_capacity(fs::CAPTURE_LIMIT),
        })
    }

    pub async fn step(&mut self, c: &Config, j: &Journal, p: &FutureProducer) -> Result<bool> {
        crate::telemetry::backlog(self.pending.len() + self.prepared.len());
        if let Some(t) = self.pending.next() {
            publish(c, j, p, t, None).await?;
            return Ok(true);
        }
        if !self.prepared.as_slice().is_empty() {
            return self.publish_next(c, j, p).await;
        }
        let batch = self.inputs.scheduled_batch(c, now)?;
        if batch.is_empty() {
            // Drop directory handles and any deferred entry across idle scans.
            self.inputs.entries = None;
            self.inputs.held = None;
            return Ok(false);
        }
        self.capture(c, j, batch)?;
        crate::telemetry::backlog(self.prepared.len());
        self.publish_next(c, j, p).await
    }

    fn capture(&mut self, c: &Config, j: &Journal, batch: Vec<Transfer>) -> Result<()> {
        let jobs = Self::prepare_batch(c, j, batch)?;
        // Charge the verified snapshots, not the pre-capture directory stat.
        // On any capture error the session ends and the next owner recounts.
        for job in &jobs {
            self.inputs.spool.captured(job.manifest.size);
        }
        self.prepared = jobs.into_iter();
        Ok(())
    }

    fn prepare_batch(c: &Config, j: &Journal, batch: Vec<Transfer>) -> Result<Vec<Prepared>> {
        {
            let _timer = telemetry::SENDER_CLAIM.start();
            j.claim_batch(batch.clone())?;
        }
        let paths: Vec<_> = batch
            .iter()
            .map(|t| (Path::new(&t.source), Path::new(&t.spool)))
            .collect();
        let capture = telemetry::SENDER_CAPTURE.start();
        fs::capture_sources(&paths, c.max_file_bytes, c.capture_workers)?;
        drop(capture);
        let mut jobs = Vec::with_capacity(batch.len());
        let mut plans = Vec::with_capacity(batch.len());
        for t in batch {
            let manifest =
                snapshot(&t, c).inspect_err(|err| telemetry::files::CAPTURE.report(t.id, err))?;
            let plan = Plan::new(&t, c, manifest.size)?;
            let publication = new_id();
            plans.push(CapturedPlan {
                id: t.id,
                digest: manifest.sha256,
                size: manifest.size,
                publication_id: publication,
                plan: serde_json::to_vec(&plan)?,
            });
            jobs.push(Prepared {
                transfer: t,
                manifest,
                publication,
                plan,
                #[cfg(feature = "s3")]
                bound: None,
            });
        }
        {
            let _timer = telemetry::SENDER_PLAN.start();
            j.plan_batch(plans)?;
        }
        archive(c, &jobs)?;
        Ok(jobs)
    }

    async fn publish_next(&mut self, c: &Config, j: &Journal, p: &FutureProducer) -> Result<bool> {
        #[cfg(feature = "s3")]
        if let Err(error) = prepare_wave(c, j, self.prepared.as_mut_slice(), false).await {
            self.flush(j)?;
            return Err(error);
        }
        let job = self.prepared.next().context("missing planned job")?;
        let ack = Acknowledged::from(&job);
        if let Err(error) = publish_ready(c, p, job, None).await {
            telemetry::files::PUBLISH.report(ack.transfer, &error);
            self.flush(j)?;
            return Err(error);
        }
        self.acknowledged.push(ack);
        if self.prepared.as_slice().is_empty() {
            self.flush(j)?;
        }
        Ok(true)
    }

    /// Only completed sends enter this bounded buffer. Until commit, recovery
    /// can repeat an earlier original over an unfinished successor.
    pub fn flush(&mut self, j: &Journal) -> Result<()> {
        if !self.acknowledged.is_empty() {
            {
                let _timer = telemetry::SENDER_PUBLISHED.start();
                j.published_batch(
                    self.acknowledged
                        .iter()
                        .map(|ack| (ack.transfer, ack.publication))
                        .collect(),
                )?;
            }
            for ack in self.acknowledged.drain(..) {
                report_published(ack.transfer, ack.size);
            }
        }
        Ok(())
    }
}
pub async fn replay(
    c: &Config,
    j: &Journal,
    p: &FutureProducer,
    id: Id,
    recipient: String,
) -> Result<()> {
    ensure!(c.recipient.is_none(), "only the publisher can replay");
    publish(c, j, p, j.transfer(id)?, Some(recipient)).await
}

#[cfg(test)]
mod scan_tests;

#[cfg(all(test, feature = "s3"))]
mod tests {
    use super::*;

    fn job(root: &Path, n: u8) -> Prepared {
        Prepared {
            transfer: Transfer {
                id: [n; 16],
                route: "route".into(),
                revision: 1,
                sender: "sender".into(),
                source: format!("input-{n}"),
                spool: root.join(format!("{n}.bin")).to_str().unwrap().into(),
            },
            publication: [n + 10; 16],
            manifest: Manifest {
                name: format!("input-{n}"),
                size: 1,
                sha256: [n; 32],
                business_id: None,
            },
            plan: Plan {
                created: 1,
                partition: 0,
                object: true,
                chunk: 1,
            },
            bound: None,
        }
    }

    #[tokio::test]
    async fn uploads_refill_before_slowest_and_preserve_order() {
        let release = tokio::sync::Notify::new();
        let jobs = (0..3).map(|i| {
            let release = &release;
            async move {
                match i {
                    0 => release.notified().await,
                    2 => release.notify_one(),
                    _ => {}
                }
                Ok(i.to_string())
            }
        });
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(2), collect_uploads(jobs, 2))
                .await
                .unwrap()
                .into_iter()
                .collect::<Result<Vec<_>>>()
                .unwrap();
        assert_eq!(result, ["0", "1", "2"]);
    }

    #[tokio::test]
    async fn failed_window_drains_inflight_without_new_uploads() {
        let jobs = (0..4).map(|i| async move {
            if i == 0 {
                anyhow::bail!("failed upload");
            }
            assert_eq!(i, 1);
            Ok(i.to_string())
        });
        let versions = collect_uploads(jobs, 2).await;
        assert_eq!(versions.len(), 2);
        assert!(versions[0].is_err());
        assert_eq!(versions[1].as_deref().unwrap(), "1");
    }

    #[test]
    fn upload_waves_respect_worker_limit_and_route_order() {
        let mut jobs: Vec<_> = (1..=33).map(|n| job(Path::new("."), n)).collect();
        assert_eq!(wave_len(&jobs, 1), 1);
        assert_eq!(wave_len(&jobs, 4), 4);
        assert_eq!(wave_len(&jobs, usize::MAX), crate::config::WORKER_LIMIT);
        jobs[2].plan.object = false;
        assert_eq!(wave_len(&jobs, 4), 2);
        assert_eq!(wave_len(&jobs[2..], 4), 0);
        jobs[0].bound = Some("already-uploaded".into());
        assert_eq!(wave_len(&jobs, 4), 0);
    }

    #[test]
    fn failed_upload_wave_pins_successes_without_publishing() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let db = root.join("journal");
        let mut jobs = [job(root, 1), job(root, 2), job(root, 3)];
        let journal = Journal::create(&db, "sender")?;
        for job in &jobs {
            journal.claim(job.transfer.clone())?;
            journal.captured_plan(
                job.transfer.id,
                job.manifest.sha256,
                1,
                job.publication,
                vec![1],
            )?;
        }
        let mut order = Vec::new();
        let results = vec![
            Ok("v1".into()),
            Err(anyhow::anyhow!("timeout")),
            Ok("v3".into()),
        ];
        let result = bind_results(&journal, &mut jobs, results, false, |transfer| {
            let id = transfer[0];
            order.push(id);
            Ok(format!("key-{id}"))
        });
        assert_eq!(result.unwrap_err().to_string(), "timeout");
        assert_eq!(order, [1, 3]);
        drop(journal);
        let journal = Journal::open(&db, "sender")?;
        assert_eq!(journal.unfinished()?.len(), 3);
        let mut inventory = journal.object_inventory()?;
        inventory.sort();
        assert_eq!(
            inventory,
            vec![
                ([1; 16], "key-1".into(), "v1".into()),
                ([3; 16], "key-3".into(), "v3".into())
            ]
        );
        for n in [1, 3] {
            assert_eq!(
                journal.object_version([n; 16], format!("key-{n}"))?,
                Some(format!("v{n}"))
            );
            assert!(!root.join(format!("{n}.version")).try_exists()?);
        }
        assert_eq!(journal.stage([2; 16])?.as_deref(), Some("PLANNED"));
        assert!(!root.join("2.version").try_exists()?);
        Ok(())
    }
}
