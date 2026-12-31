//! Read-only recovery for one configured recipient.
//! `franzfer --config receiver.toml refetch --transfer <hex> --directory <absolute-path>`
//! Supply a new absolute
//! directory with an existing, trusted parent outside state, exchange and archives.
//! The first verified publication wins (data, then this recipient's replay).
//! No receipt, journal update, group subscription or offset commit is made.
use crate::{assembly::Assembly, config::Config, fs, kafka, telemetry};
use anyhow::{Context, Result, bail, ensure};
use franzfer_core::protocol::names;
use franzfer_core::protocol::{Body, Envelope, Id, partition};
use rdkafka::{
    Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
};
use std::{
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

const TIMEOUT: Duration = Duration::from_secs(300);

fn remaining(deadline: Instant) -> Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .context("refetch timed out")
}

fn destination(directory: &Path, state: &Path, exchange: &Path) -> Result<PathBuf> {
    ensure!(
        directory.is_absolute()
            && !directory
                .components()
                .any(|c| matches!(c, Component::ParentDir)),
        "refetch requires an absolute directory without parent traversal"
    );
    let parent = fs::parent(directory)?;
    fs::root(parent)?;
    let name = directory
        .file_name()
        .and_then(|v| v.to_str())
        .context("invalid refetch directory")?;
    fs::name(name)?;
    let path = parent.canonicalize()?.join(name);
    for protected in [state, exchange] {
        fs::separate(&path, &protected.canonicalize()?)?;
    }
    ensure!(!path.try_exists()?, "refetch requires a new directory");
    Ok(path)
}

/// Check the whole manifest before --instance discards the other owners.
pub fn check_roots<'a>(directory: &Path, configs: impl Iterator<Item = &'a Config>) -> Result<()> {
    for config in configs {
        checked_output(directory, config)?;
    }
    Ok(())
}

fn checked_output(directory: &Path, c: &Config) -> Result<PathBuf> {
    let output = destination(directory, &c.state, &c.exchange)?;
    if let Some(dir) = c.archive_root() {
        fs::separate(&dir.canonicalize()?, &output)?;
    }
    Ok(output)
}

fn private_dir(path: &Path) -> Result<()> {
    let builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    let builder = {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = builder;
        builder.mode(0o700);
        builder
    };
    builder.create(path)?;
    Ok(())
}

struct Stage(PathBuf);

impl Stage {
    fn new(parent: &Path) -> Result<Self> {
        let path = fs::unique(parent);
        private_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        // Only remove generated files in our own private directory.
        let _ = fs::clear_incomplete(&self.0);
        let _ = std::fs::remove_dir(&self.0);
    }
}

struct Snapshot {
    topic: String,
    low: i64,
    high: i64,
}

impl Snapshot {
    fn capture(
        consumer: &BaseConsumer,
        topic: String,
        part: i32,
        count: u32,
        deadline: Instant,
    ) -> Result<Self> {
        let timeout = || Ok::<_, anyhow::Error>(remaining(deadline)?.min(Duration::from_secs(10)));
        let metadata = consumer.fetch_metadata(Some(&topic), timeout()?)?;
        let info = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .context("missing refetch topic")?;
        ensure!(
            info.error().is_none() && info.partitions().len() == count as usize,
            "unexpected refetch partitions or ACL"
        );
        let (low, high) = consumer.fetch_watermarks(&topic, part, timeout()?)?;
        ensure!(0 <= low && low <= high, "invalid refetch watermarks");
        Ok(Self { topic, low, high })
    }

    fn contains(&self, offset: i64) -> bool {
        (self.low..self.high).contains(&offset)
    }
}

fn authorize(c: &Config, id: Id, event: &Envelope, dir: &Path) -> Result<()> {
    let recipient = c
        .recipient
        .as_ref()
        .context("refetch requires a recipient")?;
    ensure!(
        event.transfer_id == id
            && event.route == c.route
            && event.revision == c.revision
            && event.sender == c.sender
            && event.target.as_ref().is_none_or(|t| t == recipient),
        "wrong refetch context"
    );
    let manifest = match &event.body {
        Body::Claim {
            manifest,
            profile,
            object_key,
            ..
        } => {
            ensure!(
                c.objects()
                    && c.store.as_ref().is_some_and(|s| &s.profile == profile)
                    && c.object_key(&id)? == *object_key,
                "invalid refetch S3 binding"
            );
            manifest
        }
        Body::Receipt { .. } => bail!("unexpected receipt in refetch"),
        body => {
            ensure!(c.kafka(), "Kafka byte transport disabled");
            match body {
                Body::Begin { manifest, .. } | Body::Inline { manifest, .. } => manifest,
                _ => return Ok(()),
            }
        }
    };
    fs::name(&manifest.name)?;
    ensure!(
        manifest.size <= c.max_file_bytes
            && fs2::available_space(dir)? >= manifest.size.saturating_add(c.reserve_free_bytes),
        "insufficient refetch space or oversized file"
    );
    Ok(())
}

fn publish(file: &Path, output: &Path, id: Id) -> Result<PathBuf> {
    private_dir(output)?;
    let dst = output.join(format!("{}.bin", hex::encode(id)));
    fs::install(file, &dst)?;
    fs::sync(fs::parent(output)?)?;
    Ok(dst)
}

async fn retrieve(
    c: &Config,
    id: Id,
    consumer: &BaseConsumer,
    part: i32,
    snapshot: Snapshot,
    stage: &Path,
    deadline: Instant,
) -> Result<Option<(PathBuf, u64)>> {
    if snapshot.low == snapshot.high {
        return Ok(None);
    }
    let mut list = TopicPartitionList::new();
    list.add_partition_offset(&snapshot.topic, part, Offset::Offset(snapshot.low))?;
    consumer.assign(&list)?;
    let mut assembly = Assembly::default();
    let mut started = false;
    let mut next = snapshot.low;
    while next < snapshot.high {
        let message = match consumer.poll(remaining(deadline)?.min(Duration::from_millis(250))) {
            None => continue,
            Some(Err(KafkaError::PartitionEOF(p))) if p == part => break,
            Some(result) => result?,
        };
        ensure!(
            message.topic() == snapshot.topic
                && message.partition() == part
                && message.offset() >= next,
            "unexpected refetch cursor"
        );
        if !snapshot.contains(message.offset()) {
            break;
        }
        next = message.offset() + 1;
        if message.key() != Some(id.as_slice()) {
            continue;
        }
        let event = franzfer_wire::decode(
            &snapshot.topic,
            &id,
            message.payload().context("missing refetch payload")?,
            &c.limits(),
        )?;
        drop(message);
        authorize(c, id, &event, stage)?;
        match &event.body {
            Body::Claim {
                manifest,
                object_key,
                version_id,
                ..
            } => {
                ensure!(!started, "claim during multipart refetch");
                #[cfg(feature = "s3")]
                {
                    let store = c.store.as_ref().context("missing S3 store")?;
                    let tmp = fs::unique(stage);
                    let client = crate::object_client(store)?;
                    let get = crate::s3::download(
                        &client,
                        &store.bucket,
                        object_key,
                        version_id,
                        &tmp,
                        manifest,
                        crate::s3::DownloadOptions {
                            force_storage: true,
                            workers: c.s3_part_workers,
                        },
                    );
                    let start = Instant::now();
                    let result = tokio::time::timeout(remaining(deadline)?, get)
                        .await
                        .context("refetch S3 timeout")
                        .and_then(|res| res);
                    telemetry::files::S3_DOWNLOAD.finish(id, Some(manifest.size), start, result)?;
                    return Ok(Some((tmp, manifest.size)));
                }
                #[cfg(not(feature = "s3"))]
                {
                    let _ = (manifest, object_key, version_id);
                    bail!("S3 disabled");
                }
            }
            // Retention can leave a tail without its Begin. Never assemble it.
            Body::Chunk { .. } | Body::End { .. } if !started => continue,
            Body::Begin { .. } => started = true,
            _ => {}
        }
        if let Some((manifest, file)) = assembly.accept(&event, stage, &c.limits())? {
            return Ok(Some((file, manifest.size)));
        }
    }
    Ok(None)
}

pub async fn run(c: &Config, id: Id, directory: &Path) -> Result<()> {
    // This is a separate CLI process. Do not bind the running receiver's port.
    let _guard = telemetry::init(c)?;
    let start = Instant::now();
    let outcome = recover(c, id, directory).await;
    let size = outcome.as_ref().ok().copied();
    let result = telemetry::files::REFETCH.finish(id, size, start, outcome);
    telemetry::flush().await;
    result.map(|_| ())
}

async fn recover(c: &Config, id: Id, directory: &Path) -> Result<u64> {
    let recipient = c
        .recipient
        .as_ref()
        .context("refetch requires a recipient")?;
    let output = checked_output(directory, c)?;
    let parent = fs::parent(&output)?;
    let deadline = Instant::now() + TIMEOUT;
    let part = partition(&id, c.partitions).context("no refetch partitions")? as i32;
    // librdkafka requires a group ID for the consumer queue. Only use manual
    // assignment with explicit offsets, no subscribe/commit. The broker still
    // checks the configured group ACL even when reading at explicit offsets.
    let consumer: BaseConsumer = kafka::consumer_settings(c)?
        .set("group.id", names::group(&c.route, recipient))
        .set("enable.partition.eof", "true")
        .create()?;
    let snapshots = [
        Snapshot::capture(
            &consumer,
            names::data(&c.route),
            part,
            c.partitions,
            deadline,
        )?,
        Snapshot::capture(
            &consumer,
            names::replay(&c.route, recipient),
            part,
            c.partitions,
            deadline,
        )?,
    ];
    for snapshot in snapshots {
        let stage = Stage::new(parent)?;
        if let Some((file, size)) =
            retrieve(c, id, &consumer, part, snapshot, &stage.0, deadline).await?
        {
            remaining(deadline)?;
            let dst = publish(&file, &output, id)?;
            println!("{}", dst.display());
            return Ok(size);
        }
    }
    bail!("no complete retained publication for {}", hex::encode(id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use franzfer_core::protocol::Manifest;

    fn fixture() -> Result<(Config, Envelope)> {
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        c.recipient = Some("archive".into());
        c.reserve_free_bytes = 0;
        let data = b"private".to_vec();
        let (sha256, size) = franzfer_core::sha256(data.as_slice())?;
        let event = Envelope {
            minor: 0,
            route: c.route.clone(),
            revision: c.revision,
            sender: c.sender.clone(),
            transfer_id: franzfer_core::new_id(),
            publication_id: franzfer_core::new_id(),
            target: None,
            created_ms: 123,
            body: Body::Inline {
                manifest: Manifest {
                    name: "input.enc".into(),
                    size,
                    sha256,
                    business_id: None,
                },
                data,
            },
        };
        Ok((c, event))
    }

    #[test]
    fn snapshot_excludes_new_records() {
        let s = Snapshot {
            topic: "data".into(),
            low: 10,
            high: 12,
        };
        assert!(!s.contains(9));
        assert!(s.contains(10));
        assert!(s.contains(11));
        assert!(!s.contains(12));
        assert!(!s.contains(13));
        assert!(remaining(Instant::now() - Duration::from_secs(1)).is_err());
    }

    #[test]
    fn reject_other_recipients_senders_and_ids() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (c, mut e) = fixture()?;
        let id = e.transfer_id;
        let check = |event: &Envelope| authorize(&c, id, event, root.path());
        check(&e)?;
        e.target = c.recipient.clone();
        check(&e)?;
        e.target = Some("crypto".into());
        assert!(check(&e).is_err());
        e.target = None;
        e.sender = "wrong".into();
        assert!(check(&e).is_err());
        e.sender = c.sender.clone();
        e.transfer_id = [0; 16];
        assert!(check(&e).is_err());
        Ok(())
    }

    #[test]
    fn reject_other_manifest_roots_before_selecting_a_recipient() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (mut a, _) = fixture()?;
        let (mut b, _) = fixture()?;
        a.state = root.path().join("a-state");
        a.exchange = root.path().join("a-exchange");
        b.state = root.path().join("b-state");
        b.exchange = root.path().join("b-exchange");
        b.archive_dir = Some(root.path().join("b-archive"));
        private_dir(&a.state)?;
        private_dir(&a.exchange)?;
        let roots = [&b.state, &b.exchange].into_iter().chain(&b.archive_dir);
        for dir in roots.clone() {
            private_dir(dir)?;
        }
        for dir in roots {
            let output = dir.join("copy");
            checked_output(&output, &a)?;
            assert!(check_roots(&output, [&a, &b].into_iter()).is_err());
        }
        b.recipient = None;
        b.sender_archive_dir = b.archive_dir.take();
        let output = root.path().join("b-archive/copy");
        assert!(check_roots(&output, [&a, &b].into_iter()).is_err());
        check_roots(&root.path().join("copy"), [&a, &b].into_iter())
    }

    #[test]
    fn reject_protected_or_existing_directories_and_symlink_parents() -> Result<()> {
        let root = tempfile::tempdir()?;
        let state = root.path().join("state");
        let exchange = root.path().join("exchange");
        private_dir(&state)?;
        private_dir(&exchange)?;
        let validate = |dir: &Path| destination(dir, &state, &exchange);
        assert!(validate(&state.join("copy")).is_err());
        assert!(validate(&exchange.join("copy")).is_err());
        assert!(validate(&state.join("../copy")).is_err());
        assert!(validate(&root.path().join("missing/parent")).is_err());
        let output = root.path().join("copy");
        validate(&output)?;
        private_dir(&output)?;
        assert!(validate(&output).is_err());
        #[cfg(unix)]
        {
            let alias = root.path().join("alias");
            std::os::unix::fs::symlink(&exchange, &alias)?;
            assert!(validate(&alias.join("copy")).is_err());
        }
        Ok(())
    }

    #[test]
    fn verify_then_publish_once_and_discard_failed_bytes() -> Result<()> {
        let root = tempfile::tempdir()?;
        let output = root.path().join("recovered");
        let (c, mut e) = fixture()?;
        let stage = Stage::new(root.path())?;
        let (_, file) = Assembly::default()
            .accept(&e, &stage.0, &c.limits())?
            .unwrap();
        assert!(!output.try_exists()?);
        let dst = publish(&file, &output, e.transfer_id)?;
        assert_eq!(
            dst,
            output.join(format!("{}.bin", hex::encode(e.transfer_id)))
        );
        let other = fs::unique(&stage.0);
        std::fs::write(&other, b"other")?;
        assert!(publish(&other, &output, e.transfer_id).is_err());
        assert_eq!(std::fs::read(&dst)?, b"private");
        if let Body::Inline { data, .. } = &mut e.body {
            data[0] ^= 1;
        }
        assert!(
            Assembly::default()
                .accept(&e, &stage.0, &c.limits())
                .is_err()
        );
        drop(stage);
        assert_eq!(std::fs::read_dir(root.path())?.count(), 1);
        Ok(())
    }
}
