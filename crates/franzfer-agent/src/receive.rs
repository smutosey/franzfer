use crate::{assembly::Assembly, config::Config, fs, kafka, now, telemetry::files};
use anyhow::{Context, Result, bail, ensure};
use franzfer_core::{protocol::*, sha256};
use franzfer_state::{Delivery, Journal};
use rdkafka::producer::FutureProducer;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Default)]
pub struct Assemblies {
    defer_inbox_sync: bool,
    active: HashMap<(String, i32), Assembly>,
    // At most one journal-proven duplicate can interrupt a partition.
    // Keep the original file and its reservation until it resumes.
    duplicates: HashMap<(String, i32), Assembly>,
    // Bytes still needed per publication, including any local archive.
    reserved: HashMap<Id, u64>,
}

/// Only admission failures can be retried by seeking this partition alone.
/// A failed write or sync may have changed the assembly and requires recovery.
#[derive(Debug)]
pub(crate) struct AdmissionBlocked;
impl std::fmt::Display for AdmissionBlocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("receiver storage admission blocked")
    }
}

fn inbox_reservation(c: &Config, size: u64) -> Result<u64> {
    if c.archive_local {
        size.checked_mul(2).context("archive reservation overflow")
    } else {
        Ok(size)
    }
}

impl Assemblies {
    pub fn new() -> Self {
        Self::default()
    }
    fn reserve(&self, c: &Config, id: Id, bytes: u64) -> Result<()> {
        let _timer = crate::telemetry::RECEIVER_SPACE.start();
        if self.reserved.contains_key(&id) {
            return Ok(());
        }
        let total = self
            .reserved
            .values()
            .fold(bytes, |a, n| a.saturating_add(*n));
        let staged = std::fs::read_dir(c.state.join("stage"))?.try_fold(
            0u64,
            |size, item| -> std::io::Result<u64> {
                Ok(size.saturating_add(item?.metadata()?.len()))
            },
        )?;
        fs::reserve(c, total.saturating_sub(staged))?;
        ensure!(
            fs2::available_space(&c.state)? >= total.saturating_add(c.reserve_free_bytes),
            fs::no_space("in-flight disk reserve exhausted")
        );
        Ok(())
    }
}
fn verify_owner(c: &Config, d: &Delivery) -> Result<()> {
    ensure!(
        d.route == c.route
            && d.revision == c.revision
            && d.sender == c.sender
            && Some(&d.recipient) == c.recipient.as_ref(),
        "wrong delivery owner"
    );
    Ok(())
}

fn archive(c: &Config, j: &Journal, d: Delivery) -> Result<()> {
    files::ARCHIVED.run(d.transfer_id, d.manifest.size, || archive_local(c, j, d))
}

fn archive_local(c: &Config, j: &Journal, d: Delivery) -> Result<()> {
    verify_owner(c, &d)?;
    let name = format!("{}.bin", hex::encode(d.transfer_id));
    let src = c.state.join("inbox").join(&name);
    ensure!(src == Path::new(&d.path), "unexpected inbox path");
    let dir = c.state.join("archive");
    fs::root(&dir)?;
    let dst = dir.join(name);
    let m = &d.manifest;
    if dst.try_exists()? {
        // A crash after no-replace installation can leave DELIVERED in SQLite.
        ensure!(
            sha256(fs::regular(&dst)?)? == (m.sha256, m.size),
            "archive conflict"
        );
        fs::sync(&dir)?;
    } else {
        fs::reserve(c, m.size)?;
        let tmp = fs::prepare(&src, &dst, m.sha256, m.size)?;
        fs::install(&tmp, &dst)?;
    }
    j.mark_archived(d, now())?;
    Ok(())
}

#[cfg(test)]
fn archive_path(dir: &Path, d: &Delivery) -> PathBuf {
    dir.join(format!("{}.bin", hex::encode(d.transfer_id)))
}

pub fn recover(c: &Config, j: &Journal, owner: impl Fn() -> Result<()>) -> Result<()> {
    let pending = j.pending_deliveries()?;
    // A previous recovery may itself have crashed partway through this pass.
    // Resolve every outstanding intent before considering any READY output.
    let mut unresolved = false;
    for (d, stage, _) in &pending {
        verify_owner(c, d)?;
        match stage.as_str() {
            "OUTPUT_INTENT" => {
                j.mark_uncertain(d.clone(), now())?;
                unresolved = true;
            }
            "UNCERTAIN" => unresolved = true,
            "READY" => {}
            _ => bail!("unresolved delivery"),
        }
    }
    ensure!(
        !unresolved,
        "uncertain output after restart; reconcile before delivery"
    );
    if c.archive_local {
        for d in j.pending_archives()? {
            archive(c, j, d)?;
        }
    } else if let Some(dir) = &c.archive_dir {
        // The inbox was already moved and may have been picked up. A crash
        // before the final receipt must never authorize a second delivery.
        fs::root(dir)?;
        for d in j.pending_archives()? {
            files::ARCHIVED.run(d.transfer_id, d.manifest.size, || {
                verify_owner(c, &d)?;
                ensure!(d.path.is_empty(), "expected retired inbox path");
                let file = fs::regular(&crate::archive::received(c, j, dir, &d)?)?;
                ensure!(
                    sha256(file)? == (d.manifest.sha256, d.manifest.size),
                    "archive conflict after delivery"
                );
                j.mark_archived(d, now())?;
                Ok(())
            })?;
        }
    }
    for (d, _, _) in pending {
        owner()?;
        handoff(c, j, prepare(c, d), false, &owner)?;
    }
    Ok(())
}

pub enum Accepted {
    Partial,
    Complete,
    Ready,
    Staged(Box<Prepared>),
    VerifiedOriginal(Box<Delivery>),
}

pub struct Prepared {
    delivery: Delivery,
    temporary: Result<PathBuf>,
}

// Keep preparation errors private until the owner reaches this record.
// An earlier failure must never enqueue later outputs for recovery.
fn prepare(c: &Config, d: Delivery) -> Prepared {
    let output = c.exchange.join(&d.manifest.name);
    let prep = (|| -> Result<_> {
        verify_owner(c, &d)?;
        if c.move_on_delivery {
            let src = c
                .state
                .join("inbox")
                .join(format!("{}.bin", hex::encode(d.transfer_id)));
            ensure!(
                !c.archive_local && fs::force_storage() && src == Path::new(&d.path),
                "invalid move source"
            );
            fs::name(&d.manifest.name)?;
            return fs::prepare_move(&src, &output, d.manifest.sha256, d.manifest.size);
        }
        ensure!(
            fs2::available_space(&c.exchange)?
                >= d.manifest.size.saturating_add(c.reserve_free_bytes),
            fs::no_space("output disk reserve exhausted")
        );
        fs::prepare(
            Path::new(&d.path),
            &output,
            d.manifest.sha256,
            d.manifest.size,
        )
    })();
    Prepared {
        delivery: d,
        temporary: prep,
    }
}

#[cfg(test)]
fn deliver(c: &Config, j: &Journal, d: Delivery, fresh: bool) -> Result<()> {
    handoff(c, j, prepare(c, d), fresh, || Ok(()))
}

pub fn publish(
    c: &Config,
    j: &Journal,
    prepared: Prepared,
    owner: impl Fn() -> Result<()>,
) -> Result<()> {
    handoff(c, j, prepared, true, owner)
}

/// Batch only a complete, successful prefix of independent preparations.
/// The caller still finishes each Kafka record individually in poll order.
pub fn publish_wave(
    c: &Config,
    j: &Journal,
    results: &mut [Result<Accepted>],
    owner: impl FnOnce() -> Result<()>,
) -> Result<()> {
    // The entire preparation wave has joined. No late worker can write
    // through this gate after the route has changed hands.
    owner()?;
    if c.archive_local || c.archive_dir.is_some() {
        // The archive must finish before the following output is authorized.
        return Ok(());
    }
    let mut files = Vec::new();
    let mut intents = Vec::new();
    for result in results.iter() {
        match result {
            Ok(Accepted::Partial) => continue,
            Ok(Accepted::Staged(prepared)) => {
                let Ok(tmp) = &prepared.temporary else {
                    return Ok(());
                };
                let d = &prepared.delivery;
                verify_owner(c, d)?;
                let output = c.exchange.join(&d.manifest.name);
                ensure!(
                    fs::parent(tmp)? == c.state.join("inbox") && fs::parent(&output)? == c.exchange,
                    "unexpected handoff directories"
                );
                intents.push((
                    d.clone(),
                    output.to_str().context("output path")?.to_owned(),
                ));
                files.push((d, tmp, output));
            }
            // Errors, duplicate deliveries and replay use the original path.
            _ => return Ok(()),
        }
    }
    if files.len() < 2 {
        return Ok(());
    }
    {
        let _timer = crate::telemetry::READY_INTENT.start();
        j.ready_with_intent_batch(intents, now())?;
    }
    // No-replace moves are ordered, not atomic across filenames. If any move
    // fails, sync even the partial prefix and leave all intents for recovery.
    let installed = files.iter().try_for_each(|(d, tmp, dst)| {
        fs::install_deferred(tmp, dst).inspect_err(|err| files::INSTALL.report(d.transfer_id, err))
    });
    fs::sync_install(files[0].1, &files[0].2)?;
    installed?;
    {
        let _timer = crate::telemetry::DELIVERED.start();
        let entries = files.iter().map(|(d, _, _)| (*d).clone()).collect();
        if c.move_on_delivery {
            j.mark_moved_batch(entries, now())?;
        } else {
            j.mark_delivered_batch(entries, now())?;
        }
    }
    for (d, _, _) in files {
        note_delivery(d);
    }
    for result in results {
        if matches!(result, Ok(Accepted::Staged(_))) {
            *result = Ok(Accepted::Complete);
        }
    }
    Ok(())
}

fn handoff(
    c: &Config,
    j: &Journal,
    prepared: Prepared,
    fresh: bool,
    owner: impl Fn() -> Result<()>,
) -> Result<()> {
    let Prepared {
        delivery: d,
        temporary,
    } = prepared;
    verify_owner(c, &d)?;
    // The dated archive path is derived from the durable first READY,
    // including a retry after midnight. Flat archives keep the combined tx.
    let fresh = if fresh && c.archive_layout.is_some() {
        owner()?;
        let _timer = crate::telemetry::READY.start();
        ensure!(
            j.mark_ready(d.clone(), now())?,
            "archive delivery already registered"
        );
        false
    } else {
        fresh
    };
    let output = c.exchange.join(&d.manifest.name);
    // Archive only at the head of the ordered queue. Copy on the archive
    // volume before OUTPUT_INTENT, while a failed job can safely stay READY.
    let tmp = match temporary
        .inspect_err(|err| files::PREPARE.report(d.transfer_id, err))
        .and_then(|path| {
            if let Some(dir) = &c.archive_dir {
                ensure!(
                    c.move_on_delivery && !c.archive_local,
                    "invalid archive mode"
                );
                files::ARCHIVE_COPY.run(d.transfer_id, d.manifest.size, || {
                    fs::archive_copy(
                        &path,
                        &crate::archive::received(c, j, dir, &d)?,
                        d.manifest.sha256,
                        d.manifest.size,
                        c.reserve_free_bytes,
                    )
                })?;
            }
            Ok(path)
        }) {
        Ok(path) => path,
        Err(error) => {
            if fresh {
                owner()?;
                let _timer = crate::telemetry::READY.start();
                j.mark_ready(d, now())?;
            }
            return Err(error);
        }
    };
    let name = output.to_str().context("output path")?.to_owned();
    // A copy or archive may outlast max.poll.interval.ms. Check again
    // before consuming the authorization. Once issued, finish the handoff.
    owner()?;
    let authorized = if fresh {
        let _timer = crate::telemetry::READY_INTENT.start();
        j.ready_with_intent(d.clone(), name, now())?
    } else {
        let _timer = crate::telemetry::INTENT.start();
        j.output_intent(d.clone(), name)?
    };
    ensure!(authorized, "output authorization was already used");
    fs::install(&tmp, &output).inspect_err(|err| files::INSTALL.report(d.transfer_id, err))?;
    {
        let _timer = crate::telemetry::DELIVERED.start();
        if c.move_on_delivery {
            j.mark_moved_batch(vec![d.clone()], now())?;
        } else {
            j.mark_delivered(d.clone(), now())?;
        }
    }
    note_delivery(&d);
    if c.archive_local {
        archive(c, j, d)?;
    } else if c.archive_dir.is_some() {
        // mark_moved_batch retired the inbox reference in the journal.
        let mut moved = d;
        moved.path.clear();
        files::ARCHIVED.run(moved.transfer_id, moved.manifest.size, || {
            j.mark_archived(moved, now())?;
            Ok(())
        })?;
    }
    Ok(())
}

fn note_delivery(d: &Delivery) {
    crate::telemetry::COUNTERS
        .delivered
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    crate::telemetry::COUNTERS
        .bytes
        .fetch_add(d.manifest.size, std::sync::atomic::Ordering::Relaxed);
    crate::telemetry::delivered(d.transfer_id, d.manifest.size);
}

// Outbox rows are already durable. Amortize their ACK transaction without
// delaying the file handoff or advancing any offset before durable acceptance.
#[derive(Default)]
pub(super) struct ReceiptBatch {
    count: usize,
    first: Option<Instant>,
}
impl ReceiptBatch {
    pub(super) fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub(super) fn add(&mut self) {
        self.first.get_or_insert_with(Instant::now);
        self.count += 1;
    }
    pub(super) fn due(&self, c: &Config) -> bool {
        self.count >= receipt_batch_files(c)
            || self
                .first
                .is_some_and(|t| t.elapsed() >= Duration::from_secs(1))
    }
    pub(super) async fn flush(
        &mut self,
        c: &Config,
        j: &Journal,
        p: Option<&FutureProducer>,
        reader: &kafka::Reader,
    ) -> Result<()> {
        if self.count > 0 {
            receipts(c, j, p, || reader.check_owner()).await?;
            *self = Self::default();
        }
        Ok(())
    }
}

fn durable_kafka(c: &Config) -> bool {
    use crate::config::{JournalBackend, Mode};
    c.mode == Mode::KafkaOnly
        && c.journal_backend == JournalBackend::Sqlite
        && !c.process_durability
}

pub fn receipt_batch_files(c: &Config) -> usize {
    if durable_kafka(c) {
        c.receipt_batch_files.unwrap_or(32)
    } else {
        16
    }
}

pub async fn receipts(
    c: &Config,
    j: &Journal,
    p: Option<&FutureProducer>,
    check_owner: impl Fn() -> Result<()>,
) -> Result<()> {
    if !c.receipts {
        return Ok(());
    }
    let p = p.context("receipt publisher unavailable")?;
    let _timer = crate::telemetry::RECEIPTS_OUT.start();
    // READY and DELIVERED normally fit in one ACK transaction per batch.
    // Archives and replays may emit a different number of events.
    let ack_limit = 2 * receipt_batch_files(c);
    if durable_kafka(c) {
        loop {
            check_owner()?;
            let events = j.outbox_page(ack_limit)?;
            if events.is_empty() {
                return Ok(());
            }
            let confirmed = kafka::send_receipts(p, c, &events).await?;
            check_owner()?;
            let _timer = crate::telemetry::ACK_RECEIPTS.start();
            j.ack_batch(confirmed)?;
            // On shutdown leave any remaining pages durable for the next owner.
            if events.len() < ack_limit || crate::stopping() {
                return Ok(());
            }
        }
    }
    let mut confirmed = Vec::new();
    for e in j.outbox()? {
        let Body::Receipt { event_id, .. } = e.body else {
            bail!("unexpected outbox event")
        };
        kafka::send(
            p,
            c,
            &e,
            partition(&e.transfer_id, c.partitions).context("partition")? as i32,
        )
        .await?;
        confirmed.push(event_id);
        if confirmed.len() == ack_limit {
            let _timer = crate::telemetry::ACK_RECEIPTS.start();
            j.ack_batch(std::mem::take(&mut confirmed))?;
        }
    }
    if !confirmed.is_empty() {
        let _timer = crate::telemetry::ACK_RECEIPTS.start();
        j.ack_batch(confirmed)?;
    }
    Ok(())
}
// Only isolate a prefix of complete publications. A partial multipart or a
// targeted replay stays on the owning reader's ordered path.
fn independent_prefix(
    records: &[kafka::Record],
    workers: usize,
    budget: u64,
) -> (Vec<&[kafka::Record]>, u64) {
    let mut groups = Vec::new();
    let mut transfers = HashSet::new();
    let mut publications = HashSet::new();
    let mut names = HashSet::new();
    let mut bytes = 0u64;
    let mut rest = records;
    while let Some(first) = rest.first() {
        let e = &first.data;
        if groups.len() >= workers || e.target.is_some() || first.expensive() {
            break;
        }
        let (manifest, count) = match &e.body {
            Body::Claim { manifest, .. } | Body::Inline { manifest, .. } => (manifest, 1),
            Body::Begin { manifest, .. } => {
                let chunks = rest[1..]
                    .iter()
                    .take_while(|r| matches!(r.data.body, Body::Chunk { .. }))
                    .count();
                if !rest
                    .get(chunks + 1)
                    .is_some_and(|r| matches!(r.data.body, Body::End { .. }) && !r.expensive())
                {
                    break;
                }
                (manifest, chunks + 2)
            }
            _ => break,
        };
        let (group, next) = rest.split_at(count);
        if !group.iter().all(|r| {
            r.key == first.key
                && r.data.transfer_id == e.transfer_id
                && r.data.publication_id == e.publication_id
                && r.data.target.is_none()
                && r.data.sender == e.sender
        }) || !transfers.insert(e.transfer_id)
            || !publications.insert(e.publication_id)
            || !names.insert(manifest.name.to_lowercase())
            || manifest.size > 16 * 1024 * 1024
            || manifest.size > budget - bytes
        {
            break;
        }
        bytes += manifest.size;
        groups.push(group);
        rest = next;
    }
    (groups, bytes)
}

/// Prepare independent files privately. The owner publishes successful results
/// in order, stops on the first error and processes any suffix via receive().
pub async fn receive_batch(
    c: &Config,
    j: &Journal,
    assemblies: &Assemblies,
    records: &[kafka::Record],
) -> Vec<Result<Accepted>> {
    if c.receive_workers < 2 || c.recipient.is_none() || !assemblies.reserved.is_empty() {
        return Vec::new();
    }
    let (groups, bytes) = independent_prefix(records, c.receive_workers, c.receive_batch_bytes);
    if groups.len() < 2 {
        return Vec::new();
    }
    let runtime = tokio::runtime::Handle::current();
    if !matches!(
        runtime.runtime_flavor(),
        tokio::runtime::RuntimeFlavor::MultiThread
    ) {
        return Vec::new();
    }
    {
        let _timer = crate::telemetry::RECEIVER_SPACE.start();
        // Snapshot before any worker changes the directories. Account for all
        // staged bytes, all temporary copies and optional archive copies.
        let copies = if c.move_on_delivery {
            1
        } else if c.archive_local {
            3
        } else {
            2
        };
        if fs::reserve(c, bytes * copies).is_err() {
            return Vec::new();
        }
    }
    crate::telemetry::RECEIVE_WAVES.observe(groups.len());
    let results = std::thread::scope(|scope| {
        let jobs = groups
            .into_iter()
            .map(|group| {
                let handle = runtime.clone();
                std::thread::Builder::new().spawn_scoped(scope, move || {
                    let mut local = Assemblies {
                        defer_inbox_sync: true,
                        ..Default::default()
                    };
                    // Skip per-file capacity scans while other files are moving.
                    local.reserved.insert(group[0].data.publication_id, 0);
                    let mut results = Vec::with_capacity(group.len());
                    for record in group {
                        // Only the poll owner may authorize a READY or replay receipt.
                        let result = handle.block_on(receive(c, j, &mut local, record, &|| {
                            bail!("unexpected journal write in preparation worker")
                        }));
                        let failed = result.is_err();
                        results.push(result);
                        if failed {
                            break;
                        }
                    }
                    results
                })
            })
            .collect::<Vec<_>>();
        let mut results = Vec::new();
        for job in jobs {
            let outcome = job.map_err(anyhow::Error::from).and_then(|job| {
                job.join()
                    .map_err(|_| anyhow::anyhow!("receiver worker panicked"))
            });
            if results.last().is_some_and(Result::is_err) {
                continue;
            }
            match outcome {
                Ok(group) => results.extend(group),
                Err(error) => results.push(Err(error)),
            }
        }
        results
    });
    // Workers never register READY for these small independent files. Fence
    // the whole prefix before the caller can authorize even its first output.
    if results.iter().any(|r| matches!(r, Ok(Accepted::Staged(_))))
        && let Err(error) = fs::sync(&c.state.join("inbox")).and_then(|_| {
            if c.move_on_delivery {
                Ok(())
            } else {
                fs::sync(&c.state.join("stage"))
            }
        })
    {
        return vec![Err(error)];
    }
    results
}

pub async fn receive(
    c: &Config,
    j: &Journal,
    assemblies: &mut Assemblies,
    r: &kafka::Record,
    owner: &(dyn Fn() -> Result<()> + Sync),
) -> Result<Accepted> {
    let e = &r.data;
    let Some(to) = &c.recipient else {
        ensure!(matches!(e.body, Body::Receipt { .. }), "expected receipt");
        {
            let _timer = crate::telemetry::RECORD_RECEIPTS.start();
            if (c.journal_backend == crate::config::JournalBackend::Offsets
                || c.valkey_history_ttl_secs.is_some())
                && j.stage(e.transfer_id)?.is_none()
            {
                // A late receipt from a prior process has no trustworthy local
                // publication to match. Never count it as a new confirmation.
                files::unmatched_receipt(e.transfer_id);
            } else {
                j.record_receipt(e.clone())?;
            }
        }
        return Ok(Accepted::Complete);
    };
    ensure!(e.target.as_ref().is_none_or(|v| v == to), "wrong recipient");
    // A move wave builds private .part files in inbox. The no-replace
    // rename to .bin then changes only inbox, fenced once by receive_batch.
    // Streaming and individual transfers keep their original stage paths.
    let stage = c
        .state
        .join(if assemblies.defer_inbox_sync && c.move_on_delivery {
            "inbox"
        } else {
            "stage"
        });
    let dst = c
        .state
        .join("inbox")
        .join(format!("{}.bin", hex::encode(e.transfer_id)));
    let delivery = |m: Manifest| Delivery {
        route: c.route.clone(),
        revision: e.revision,
        sender: e.sender.clone(),
        recipient: to.clone(),
        publication_id: e.publication_id,
        transfer_id: e.transfer_id,
        manifest: m,
        path: dst.to_string_lossy().into_owned(),
    };
    let mut duplicate = assemblies.duplicates.contains_key(&r.key);
    let (manifest, tmp) = match &e.body {
        Body::Claim {
            manifest,
            profile,
            object_key,
            version_id,
        } => {
            ensure!(!duplicate, "Claim during duplicate assembly");
            // A Claim must never close an unfinished Kafka publication,
            // even on the short path for an already-known delivery. Wave
            // workers hold a private reservation for their own single file.
            ensure!(
                assemblies.defer_inbox_sync || !assemblies.reserved.contains_key(&e.publication_id),
                "Claim conflicts with open publication"
            );
            ensure!(
                c.objects()
                    && c.store.as_ref().is_some_and(|s| &s.profile == profile)
                    && &c.object_key(&e.transfer_id)? == object_key,
                "invalid S3 binding"
            );
            fs::name(&manifest.name)?;
            let d = delivery(manifest.clone());
            if j.known_delivery(d.clone())?.is_some() {
                crate::telemetry::duplicate(e.transfer_id);
                if e.target.is_some() {
                    j.replay_receipt(d, now())?;
                }
                return Ok(Accepted::Complete);
            }
            assemblies.reserve(c, e.publication_id, inbox_reservation(c, manifest.size)?)?;
            #[cfg(feature = "s3")]
            {
                let s = c.store.as_ref().context("missing object profile")?;
                let tmp = fs::unique(&stage);
                let _timer = crate::telemetry::OBJECT.start();
                let started = std::time::Instant::now();
                let result = crate::s3::download(
                    &crate::object_client(s)?,
                    &s.bucket,
                    object_key,
                    version_id,
                    &tmp,
                    manifest,
                    crate::s3::DownloadOptions {
                        force_storage: fs::force_storage(),
                        workers: c.s3_part_workers,
                    },
                )
                .await;
                files::S3_DOWNLOAD.finish(e.transfer_id, Some(manifest.size), started, result)?;
                (manifest.clone(), tmp)
            }
            #[cfg(not(feature = "s3"))]
            {
                let _ = version_id;
                bail!("S3 disabled")
            }
        }
        _ => {
            ensure!(c.kafka(), "Kafka byte transport disabled");
            let mut existing = None;
            if let Body::Begin { manifest, .. } | Body::Inline { manifest, .. } = &e.body {
                fs::name(&manifest.name)?;
                // Only a retry on the owning topic and partition may reuse
                // an open reservation. Wave workers have a private preflight.
                if !assemblies.defer_inbox_sync
                    && assemblies.reserved.contains_key(&e.publication_id)
                {
                    let slots = if duplicate {
                        &assemblies.duplicates
                    } else {
                        &assemblies.active
                    };
                    ensure!(
                        slots.get(&r.key).is_some_and(|a| a.owns_publication(e)),
                        "publication reserved by another assembly"
                    );
                }
                // A sender can restart before its grouped acknowledgment and
                // repeat a completed original over an unfinished successor.
                // Never suspend that successor for an unknown file or retry.
                if !duplicate
                    && !assemblies.reserved.is_empty()
                    && assemblies
                        .active
                        .get(&r.key)
                        .is_some_and(|a| a.interrupted_by_original(e))
                {
                    let known = j.known_original(delivery(manifest.clone()))?;
                    ensure!(
                        matches!(
                            known.as_deref(),
                            Some("READY" | "DELIVERED" | "ARCHIVED" | "EXTERNAL_PICKUP")
                        ),
                        "interleaved original without verified delivery"
                    );
                    duplicate = true;
                }
                // A duplicate is verified, never archived a second time.
                let mut bytes = if duplicate {
                    manifest.size
                } else {
                    inbox_reservation(c, manifest.size)?
                };
                if let Err(error) = assemblies.reserve(c, e.publication_id, bytes) {
                    // A crash between installation and READY can leave the only
                    // copy in inbox. Capacity already includes it. Recheck all
                    // other reservations and verify the replay against it.
                    fs::root(fs::parent(&dst)?)?;
                    if !dst.try_exists()? {
                        if c.partitions > 1
                            && error
                                .downcast_ref::<std::io::Error>()
                                .is_some_and(|e| e.kind() == std::io::ErrorKind::StorageFull)
                        {
                            return Err(error.context(AdmissionBlocked));
                        }
                        return Err(error);
                    }
                    bytes -= manifest.size;
                    assemblies.reserve(c, e.publication_id, bytes)?;
                    existing = Some(dst.as_path());
                }
                if matches!(e.body, Body::Begin { .. }) {
                    assemblies.reserved.entry(e.publication_id).or_insert(bytes);
                }
            }
            let slots = if duplicate {
                &mut assemblies.duplicates
            } else {
                &mut assemblies.active
            };
            let a = slots.entry(r.key.clone()).or_default();
            let Some(v) = a
                .accept_with_inbox(e, &stage, &c.limits(), existing)
                .inspect_err(|err| files::ASSEMBLE.report(e.transfer_id, err))?
            else {
                return Ok(Accepted::Partial);
            };
            if duplicate {
                slots.remove(&r.key);
            }
            v
        }
    };
    assemblies.reserved.remove(&e.publication_id);
    fs::name(&manifest.name)?;
    let d = delivery(manifest);
    let mut bind_original = false;
    let known = if duplicate {
        j.known_original(d.clone())?
    } else if durable_kafka(c) && e.target.is_none() {
        j.delivery_identity(d.clone())?.map(|(first, stage)| {
            bind_original = first != d.publication_id;
            stage
        })
    } else {
        j.known_delivery(d.clone())?
    };
    if let Some(stage) = known {
        crate::telemetry::duplicate(e.transfer_id);
        if tmp != dst {
            std::fs::remove_file(tmp)?;
        }
        // A duplicate is not evidence that the earlier handoff succeeded.
        // Never allow finish() to accept it while reconciliation is pending.
        ensure!(
            !matches!(stage.as_str(), "OUTPUT_INTENT" | "UNCERTAIN"),
            "unresolved handoff requires reconciliation"
        );
        if bind_original {
            // A parallel worker may verify bytes but only the owner may bind
            // this publication, in poll order, before crossing the offset.
            if assemblies.defer_inbox_sync {
                return Ok(Accepted::VerifiedOriginal(Box::new(d)));
            }
            owner()?;
            j.bind_verified_original(d)?;
        } else if e.target.is_some() {
            owner()?;
            j.replay_receipt(d, now())?;
        }
        return Ok(Accepted::Complete);
    }
    ensure!(!duplicate, "duplicate delivery disappeared during assembly");
    if tmp == dst || dst.try_exists()? {
        // Check the installed name too. A replay's read handle may have
        // been open since Begin, before the final directory barrier.
        ensure!(
            sha256(fs::regular(&dst)?)? == (d.manifest.sha256, d.manifest.size),
            "unregistered inbox conflict"
        );
        fs::sync(fs::parent(&dst)?)?;
        if tmp != dst {
            std::fs::remove_file(tmp)?;
        }
    } else if assemblies.defer_inbox_sync && !r.expensive() {
        fs::install_deferred(&tmp, &dst)?;
    } else {
        fs::install(&tmp, &dst)?;
    }
    if !r.expensive() {
        return Ok(Accepted::Staged(Box::new(prepare(c, d))));
    }
    // Assembly, disk barriers and digest verification may have exceeded
    // max.poll.interval.ms since this record was polled.
    owner()?;
    let _timer = crate::telemetry::READY.start();
    j.mark_ready(d, now())?;
    Ok(Accepted::Ready)
}

#[cfg(test)]
mod tests;
