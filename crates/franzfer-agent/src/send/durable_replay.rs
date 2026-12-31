//! A single durable replay may be in flight per SQLite FULL sender. A lost
//! Kafka acknowledgement can repeat records, but never changes their identity.
use super::{Plan, Prepared, prepare_snapshot, publish_ready, report_published};
use crate::{
    config::{Config, JournalBackend, Mode},
    kafka, now, telemetry,
};
use anyhow::{Context, Result, ensure};
use franzfer_core::{new_id, protocol::Id};
use franzfer_state::{Journal, ReplayJob};
use rdkafka::producer::FutureProducer;
use std::path::Path;

pub(crate) fn enabled(c: &Config) -> bool {
    c.mode == Mode::KafkaOnly
        && c.journal_backend == JournalBackend::Sqlite
        && !c.process_durability
        && c.recipient.is_none()
}

// An IPC failure after registration must enter normal session backoff.
#[derive(Debug)]
pub(crate) struct Pending;
impl std::fmt::Display for Pending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("targeted replay pending")
    }
}

fn snapshot(c: &Config, j: &Journal, transfer: Id, recipient: &str) -> Result<Prepared> {
    ensure!(
        j.spool_retirement(transfer)?.is_none(),
        "spool retirement blocks replay"
    );
    let t = j.transfer(transfer)?;
    let path = c
        .state
        .join("spool")
        .join(format!("{}.bin", hex::encode(transfer)));
    ensure!(Path::new(&t.spool) == path, "invalid replay snapshot path");
    prepare_snapshot(c, j, t, Some(recipient))
}

fn restore(c: &Config, j: &Journal, saved: &ReplayJob) -> Result<Prepared> {
    let mut job = snapshot(c, j, saved.transfer, &saved.recipient)?;
    let plan: Plan = serde_json::from_slice(&saved.plan)?;
    job.retarget(c, &saved.recipient, saved.publication, plan.created)?;
    ensure!(
        serde_json::to_vec(&job.plan)? == saved.plan,
        "stored replay plan conflicts with original"
    );
    Ok(job)
}

async fn publish(
    c: &Config,
    j: &Journal,
    p: &FutureProducer,
    saved: ReplayJob,
    job: Prepared,
) -> Result<()> {
    let id = saved.transfer;
    let size = job.manifest.size;
    publish_ready(c, p, job, Some(saved.recipient.clone()))
        .await
        .inspect_err(|err| telemetry::files::PUBLISH.report(id, err))?;
    j.finish_replay(saved, now())?;
    report_published(id, size);
    Ok(())
}

pub(crate) async fn recover(c: &Config, j: &Journal, p: &FutureProducer) -> Result<()> {
    if enabled(c)
        && let Some(saved) = j.pending_replay()?
    {
        let job = restore(c, j, &saved)?;
        publish(c, j, p, saved, job).await?;
    }
    Ok(())
}

pub(crate) async fn request(
    c: &Config,
    j: &Journal,
    transfer: Id,
    recipient: String,
    request: Id,
    reason: String,
    actor: String,
) -> Result<()> {
    // Validate the request before touching Kafka, even on an already completed
    // operation or when a different replay is waiting for its final ACK.
    if j.replay_complete(
        request,
        transfer,
        recipient.clone(),
        reason.clone(),
        actor.clone(),
    )? {
        return Ok(());
    }
    let producer = if let Some(pending) = j.pending_replay()? {
        let job = restore(c, j, &pending).context(Pending)?;
        let p = kafka::producer(c).context(Pending)?;
        let same_request = pending.request == request;
        publish(c, j, &p, pending, job).await.context(Pending)?;
        if same_request {
            return Ok(());
        }
        Some(p)
    } else {
        None
    };
    let mut job = snapshot(c, j, transfer, &recipient)?;
    job.retarget(c, &recipient, new_id(), now())?;
    let proposed = ReplayJob {
        request,
        transfer,
        recipient,
        publication: job.publication,
        plan: serde_json::to_vec(&job.plan)?,
    };
    let Some(saved) = j.start_replay(proposed, reason, actor, now())? else {
        return Ok(());
    };
    // A prior durable decision always wins over a fresh proposal.
    if saved.publication != job.publication {
        job = restore(c, j, &saved).context(Pending)?;
    }
    let p = match producer {
        Some(p) => p,
        None => kafka::producer(c).context(Pending)?,
    };
    publish(c, j, &p, saved, job).await.context(Pending)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        assembly::Assembly,
        control::{self, Command},
        send::{Inputs, scan_tests::setup},
    };
    use franzfer_core::protocol::{Body, Envelope, part_count};

    #[tokio::test]
    async fn multipart_replay_resumes_after_first_chunk_before_next_request() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut c = setup(root.path())?;
        c.producer.insert("forbidden".into(), "true".into());
        c.chunk_bytes = 1024;
        c.max_record_bytes = 1600;
        let data = (0..2049).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        std::fs::write(c.exchange.join("doc1.enc"), &data)?;
        let t = Inputs::default().next_batch(&c)?.remove(0);
        let path = root.path().join("journal");
        let mut j = Journal::create(&path, "sender")?;
        j.claim(t.clone())?;
        let original = prepare_snapshot(&c, &j, t.clone(), None)?;
        j.published(t.id, original.publication)?;
        let mut assembly = Assembly::default();
        let mut first = None;
        for pass in 0..3 {
            if pass == 1 {
                drop(j);
                j = Journal::open(&path, "sender")?;
            } else {
                let retry = Command::Retry {
                    transfer: t.id,
                    recipient: c.recipients[0].id.clone(),
                    request: [pass + 1; 16],
                    reason: "test".into(),
                };
                assert!(
                    control::apply(&c, &j, retry)
                        .await
                        .unwrap_err()
                        .is::<Pending>()
                );
            }
            let saved = j.pending_replay()?.context("missing replay")?;
            let job = restore(&c, &j, &saved)?;
            assert_eq!(job.plan.partition, original.plan.partition);
            let chunk_bytes = job.plan.chunk;
            let part_count = part_count(job.manifest.size, chunk_bytes).unwrap();
            let mut e = Envelope {
                minor: 0,
                route: t.route.clone(),
                sender: t.sender.clone(),
                revision: t.revision,
                transfer_id: t.id,
                publication_id: job.publication,
                created_ms: job.plan.created,
                target: Some(saved.recipient.clone()),
                body: Body::Begin {
                    manifest: job.manifest.clone(),
                    chunk_bytes,
                    part_count,
                },
            };
            match pass {
                0 => first = Some(e.clone()),
                1 => assert_eq!(first.as_ref(), Some(&e)),
                _ => assert_ne!(first.as_ref().unwrap().publication_id, e.publication_id),
            }
            let mut accept = |record: &Envelope| assembly.accept(record, root.path(), &c.limits());
            assert!(accept(&e)?.is_none());
            for (i, bytes) in data.chunks(chunk_bytes as usize).enumerate() {
                e.body = Body::Chunk {
                    index: i as u32,
                    data: bytes.to_vec(),
                };
                assert!(accept(&e)?.is_none());
                if pass == 0 {
                    break;
                }
            }
            if pass == 0 {
                continue;
            }
            e.body = Body::End {
                part_count,
                sha256: job.manifest.sha256,
            };
            let (manifest, output) = accept(&e)?.context("missing assembly")?;
            assert_eq!(manifest, original.manifest);
            assert_eq!(std::fs::read(output)?, data);
            j.finish_replay(saved, now())?;
        }
        assert!(j.pending_replay()?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn restart_keeps_one_replay_identity_and_checks_the_command_before_any_send() -> Result<()>
    {
        let root = tempfile::tempdir()?;
        let mut c = setup(root.path())?;
        // Fail producer construction deterministically before it can connect.
        c.producer.insert("forbidden".into(), "true".into());
        std::fs::write(c.exchange.join("doc1.enc"), b"original")?;
        let t = Inputs::default().next_batch(&c)?.remove(0);
        let path = root.path().join("journal");
        let j = Journal::create(&path, "sender")?;
        j.claim(t.clone())?;
        let original = prepare_snapshot(&c, &j, t.clone(), None)?;
        j.published(t.id, original.publication)?;
        let original_plan = j.plan_for(t.id)?;
        let retry = |id, reason: &str| Command::Retry {
            transfer: t.id,
            recipient: c.recipients[0].id.clone(),
            request: [id; 16],
            reason: reason.into(),
        };
        let first = control::apply(&c, &j, retry(1, "test")).await.unwrap_err();
        assert!(first.is::<Pending>(), "{first:#}");
        let saved = j.pending_replay()?.context("expected pending replay")?;
        assert_ne!(saved.publication, original.publication);
        drop(j);
        let j = Journal::open(&path, "sender")?;
        let restored = restore(&c, &j, &saved)?;
        assert_eq!(restored.publication, saved.publication);
        assert_eq!(serde_json::to_vec(&restored.plan)?, saved.plan);
        assert_eq!(j.plan_for(t.id)?, original_plan);
        for id in [1, 2] {
            let error = control::apply(&c, &j, retry(id, "test")).await.unwrap_err();
            assert!(error.is::<Pending>());
            assert_eq!(j.pending_replay()?.as_ref(), Some(&saved));
        }
        let wrong = control::apply(&c, &j, retry(1, "changed"))
            .await
            .unwrap_err();
        assert!(!wrong.is::<Pending>());
        let mut corrupt = saved.clone();
        let mut plan: Plan = serde_json::from_slice(&corrupt.plan)?;
        plan.partition += 1;
        corrupt.plan = serde_json::to_vec(&plan)?;
        assert!(restore(&c, &j, &corrupt).is_err());
        std::fs::write(&t.spool, b"tampered")?;
        assert!(restore(&c, &j, &saved).is_err());
        std::fs::write(&t.spool, b"original")?;
        // Simulate the ACK transaction, then repeat with no Kafka and no file.
        j.finish_replay(saved, now())?;
        std::fs::remove_file(&t.spool)?;
        let result = control::apply(&c, &j, retry(1, "test")).await?;
        assert_eq!(result["published"], true);
        assert!(j.pending_replay()?.is_none());
        assert!(control::apply(&c, &j, retry(1, "changed")).await.is_err());
        Ok(())
    }
}
