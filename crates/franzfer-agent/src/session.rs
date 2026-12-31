//! Owns the consumer lifetime, assignment and shutdown order for one route.
use crate::{
    config::Config, control, fs, history, kafka, memory, receive, send, shutdown, stopping,
    storage::journal_stopped, telemetry,
};
use anyhow::{Context, Result};
use franzfer_state::Journal;
use std::time::{Duration, Instant};

pub(super) async fn serve(c: &Config, j: &Journal, once: bool) -> Result<()> {
    let _observability = telemetry::init(c)?;
    let h = telemetry::start(c.monitor, j.timing(), c.state.clone(), c.reserve_free_bytes).await?;
    let drain = control::watch_drain(c)?;
    let result = sessions(c, j, once, &h).await;
    drain.abort();
    match drain.await {
        Err(e) if e.is_cancelled() => {}
        task => task??,
    }
    telemetry::flush().await;
    result
}

mod retry;

async fn sessions(c: &Config, j: &Journal, once: bool, h: &telemetry::Health) -> Result<()> {
    let mut retry = retry::Schedule::open(c)?;
    #[cfg(windows)]
    crate::windows::ready();
    loop {
        if stopping() {
            return Ok(());
        }
        if let Some(delay) = retry.remaining() {
            tokio::select! {
                _ = shutdown() => return Ok(()),
                result = control::wait_retry(c, j, delay) => result?
            }
            retry.elapsed()?;
            continue;
        }
        let before = retry::completed_files();
        let error = match session(c, j, once, h).await {
            Ok(()) => return Ok(()),
            // The synchronous call has returned and the consumer is closed.
            // SQLite FULL already holds the safe prefix. Leave its ACK unchanged
            // and let the next session verify the broker position before replay.
            Err(e) if stopping() && !once && kafka::can_defer_commit(c, &e) => {
                telemetry::commit_deferred();
                return Ok(());
            }
            Err(e) if once || stopping() || journal_stopped(&e) => return Err(e),
            Err(e) => e,
        };
        h.ready(false);
        telemetry::COUNTERS
            .retries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let wait = retry.pause(retry::completed_files() != before);
        telemetry::paused(&error, wait);
    }
}
// Flush earlier receipts on an ordinary delivery error. A stopped journal
// takes precedence over that error and must never be used for another send.
async fn flush_receipts(
    c: &Config,
    j: &Journal,
    p: Option<&rdkafka::producer::FutureProducer>,
    reader: &kafka::Reader,
    result: Result<()>,
) -> Result<()> {
    if result.as_ref().is_err_and(journal_stopped) {
        return result;
    }
    reader.check_owner()?;
    let sent = receive::receipts(c, j, p, || reader.check_owner()).await;
    if sent.as_ref().is_err_and(journal_stopped) {
        return sent;
    }
    result.and(sent)
}
async fn session(c: &Config, j: &Journal, once: bool, health: &telemetry::Health) -> Result<()> {
    if kafka::producer_only(c) {
        let result = run_publisher(c, j, once, health).await;
        health.ready(false);
        return result;
    }
    let mut reader = kafka::Reader::open(c, j, kafka::Purpose::Run)?;
    while !stopping() {
        if !reader.acquire(c, j, health, once).await? {
            break;
        }
        if stopping() {
            break;
        }
        let result = run_assignment(c, j, once, health, &mut reader).await;
        health.ready(false);
        result?;
        if !reader.changed() {
            break;
        }
    }
    Ok(())
}

// Without a receipt subscription there is no consumer to poll, no assignment
// to acquire and no offset to commit. Scan still owns recovery and ACK batching.
async fn run_publisher(
    c: &Config,
    j: &Journal,
    once: bool,
    health: &telemetry::Health,
) -> Result<()> {
    fs::clear_incomplete(&c.state.join("stage"))?;
    fs::clear_incomplete(&c.state.join("inbox"))?;
    let producer = kafka::producer(c)?;
    if stopping() {
        return Ok(());
    }
    send::durable_replay::recover(c, j, &producer).await?;
    let mut scan = send::Scan::start(j, true)?;
    let mut reclaim = memory::Reclaimer::new(c.memory_idle_release_secs);
    let mut next_scan = None::<Instant>;
    health.ready(true);
    telemetry::connected();
    while !stopping() {
        if control::service(c, j).await? || stopping() {
            break;
        }
        health.tick();
        if let Some(deadline) = next_scan {
            let left = deadline.saturating_duration_since(Instant::now());
            if !left.is_zero() {
                let wait = left.min(Duration::from_millis(c.poll_timeout_ms));
                tokio::select! {
                    _ = shutdown() => break,
                    _ = tokio::time::sleep(wait) => reclaim.tick(j)?,
                }
                continue;
            }
            next_scan = None;
        }
        let active = {
            let _timer = telemetry::SESSION_STEP.start();
            scan.step(c, j, &producer).await?
        };
        if !active {
            if once {
                break;
            }
            next_scan = Some(Instant::now() + Duration::from_millis(c.scan_interval_ms));
        }
        tokio::task::yield_now().await;
    }
    scan.flush(j)
}

// The poll owner joins all preparation workers before polling again. Returning
// on revoke drops this generation's batch, file handles and receipt counters.
async fn run_assignment(
    c: &Config,
    j: &Journal,
    once: bool,
    health: &telemetry::Health,
    reader: &mut kafka::Reader,
) -> Result<()> {
    fs::clear_incomplete(&c.state.join("stage"))?;
    fs::clear_incomplete(&c.state.join("inbox"))?;
    reader.check_owner()?;
    // A publisher without receipts is handled by run_publisher. The only
    // consumer-only case here is a receiver with no reverse channel.
    let producer = c.receipts.then(|| kafka::producer(c)).transpose()?;
    let producer = producer.as_ref();
    let mut assemblies = receive::Assemblies::new();
    let mut paused = kafka::PausedPartitions::default();
    let mut scan = if c.recipient.is_none() {
        Some(send::Scan::start(j, true)?)
    } else {
        None
    };
    let mut last_scan = None;
    let mut idle = Instant::now();
    let mut pending = receive::ReceiptBatch::default();
    let mut records = Vec::new();
    let mut retention = history::Maintenance::default();
    let mut reclaim = memory::Reclaimer::new(c.memory_idle_release_secs);
    let receiver = c.recipient.is_some();
    let poll_limit = kafka::poll_limit(
        receiver,
        c.receive_workers,
        c.max_record_bytes,
        c.receive_batch_bytes,
        c.receive_batch_records,
    );
    if stopping() {
        return Ok(());
    }
    if c.recipient.is_some() {
        reader.check_owner()?;
        let result = receive::recover(c, j, || reader.check_owner());
        flush_receipts(c, j, producer, reader, result).await?;
    } else {
        send::durable_replay::recover(c, j, producer.context("sender requires a producer")?)
            .await?;
    }

    reader.check_owner()?;
    health.ready(true);
    telemetry::connected();
    while !stopping() {
        if control::service(c, j).await? || stopping() {
            break;
        }
        health.tick();
        if !paused.is_empty() {
            paused.resume_due(reader)?;
        }
        if (c.valkey_history_ttl_secs.is_some() || c.offsets_history_files.is_some())
            && records.is_empty()
            && pending.is_empty()
            && reader.history_safe()
        {
            retention.run(c, j)?;
        }
        if let Some(work) = &mut scan
            && last_scan.is_none_or(|t: Instant| {
                !once && t.elapsed() >= Duration::from_millis(c.scan_interval_ms)
            })
        {
            let _timer = telemetry::SESSION_STEP.start();
            let active = work
                .step(c, j, producer.context("sender requires a producer")?)
                .await?;
            last_scan = (!active).then(Instant::now);
            idle = Instant::now();
        }
        let scanning = scan.is_some() && last_scan.is_none();
        let wait_ms = if scanning {
            0
        } else if receiver {
            c.poll_timeout_ms
        } else {
            c.poll_timeout_ms.min(c.scan_interval_ms)
        };
        if records.is_empty()
            && let Some(record) = reader.poll(c, j, wait_ms)?
        {
            records.push(record);
        }
        if reader.changed() {
            return Ok(());
        }
        if stopping() {
            break;
        }
        if let Some(first) = records.first() {
            // A carried tail contains no completed records. Count its wire
            // bytes against this window before polling for its continuation.
            // Finish a streaming assembly without pulling unrelated files
            // into its serial fallback.
            let file_limit = if first.continuation() {
                1
            } else {
                c.receive_workers
            };
            let mut files = usize::from(first.completes_file());
            let mut stop_batch = first.expensive() || first.data.target.is_some();
            let mut used = records.iter().map(|r| r.wire_bytes).sum::<usize>();
            let mut poll_error = None;
            // Small bursts can arrive just behind the first record. Bound
            // extra waiting per wave, even with a continuously trickling topic.
            let deadline = Instant::now() + Duration::from_millis(c.receive_linger_ms);
            while !stopping()
                && records.len() < poll_limit
                && (!receiver
                    || (!stop_batch
                        && files < file_limit
                        && kafka::fits_next(used, c.max_record_bytes, c.receive_batch_bytes)))
            {
                let linger = if receiver {
                    deadline
                        .saturating_duration_since(Instant::now())
                        .as_millis()
                        .min(2) as u64
                } else {
                    0
                };
                match reader.poll(c, j, linger) {
                    Ok(Some(next)) => {
                        used = used.saturating_add(next.wire_bytes);
                        files += usize::from(next.completes_file());
                        stop_batch = next.expensive() || next.data.target.is_some();
                        records.push(next);
                    }
                    Ok(None) => break,
                    Err(err) if journal_stopped(&err) => return Err(err),
                    Err(err) => {
                        poll_error = Some(err);
                        break;
                    }
                }
            }
            if reader.changed() {
                return Ok(());
            }
            if stopping() {
                break;
            }
            reader.check_owner()?;
            let ready = if receiver && poll_error.is_none() && !stop_batch {
                kafka::ready_prefix(&records)
            } else {
                records.len()
            };
            telemetry::COUNTERS
                .received
                .fetch_add(ready as u64, std::sync::atomic::Ordering::Relaxed);
            // On batch rollback use the single-record path to preserve incident
            // reporting and quarantine at the exact failing offset.
            let batched = !receiver && reader.record_receipts(j, &records)?;
            // Only independent complete files can be prepared out of order.
            // Consume the prepared prefix strictly in poll order. Any remaining
            // partial or conflicting publications take the single-record path.
            let mut prepared = if receiver && files > 1 && paused.is_empty() {
                let prep = telemetry::WAVE_PREPARE.start();
                let mut results =
                    receive::receive_batch(c, j, &assemblies, &records[..ready]).await;
                drop(prep);
                let result = {
                    let _timer = telemetry::WAVE_PUBLISH.start();
                    receive::publish_wave(c, j, &mut results, || reader.check_owner())
                };
                if result.is_err() {
                    return flush_receipts(c, j, producer, reader, result).await;
                }
                results.into_iter()
            } else {
                Vec::new().into_iter()
            };
            for record in records.drain(..ready) {
                use receive::Accepted;
                if !paused.is_empty() && paused.waiting(&record) {
                    continue;
                }
                let retry = !paused.is_empty() && paused.retrying(&record)?;
                let accepted = if batched {
                    Accepted::Complete
                } else {
                    let attempt = match prepared.next() {
                        Some(result) => result,
                        None => {
                            receive::receive(c, j, &mut assemblies, &record, &|| {
                                reader.check_owner()
                            })
                            .await
                        }
                    };
                    match attempt {
                        Ok(complete) => complete,
                        Err(error) if journal_stopped(&error) => return Err(error),
                        Err(error) => {
                            // Loss of the assignment is not a corrupt record.
                            reader.check_owner()?;
                            if !once
                                && error.is::<receive::AdmissionBlocked>()
                                && prepared.len() == 0
                                && poll_error.is_none()
                                && c.mode == crate::config::Mode::KafkaOnly
                                && c.journal_backend == crate::config::JournalBackend::Sqlite
                                && !c.process_durability
                            {
                                paused.pause(reader, &record)?;
                                health.ready(false);
                                continue;
                            }
                            if error.downcast_ref::<std::io::Error>().is_none()
                                && !matches!(
                                    record.data.body,
                                    franzfer_core::protocol::Body::Claim { .. }
                                )
                            {
                                let bytes = franzfer_wire::encode(&record.data, &c.limits())?;
                                kafka::quarantine(
                                    c,
                                    j,
                                    &record.key.0,
                                    record.key.1,
                                    record.offset,
                                    &bytes,
                                    "processing",
                                )?;
                            }
                            return Err(error);
                        }
                    }
                };
                reader.check_owner()?;
                let complete = !matches!(accepted, Accepted::Partial);
                // Large transfers still checkpoint before a slow output copy.
                // Small transfers advance only after the combined transaction and handoff.
                let result = if let Accepted::VerifiedOriginal(d) = accepted {
                    j.bind_verified_original(*d)?;
                    reader.finish(j, &record)
                } else if let Accepted::Staged(d) = accepted {
                    receive::publish(c, j, *d, || reader.check_owner())
                        .and_then(|_| reader.finish(j, &record))
                } else if c.volatile() && matches!(accepted, Accepted::Ready) {
                    // Without durable READY the broker must retain the whole file
                    // until the verified output has been installed.
                    receive::recover(c, j, || reader.check_owner())
                        .and_then(|_| reader.finish(j, &record))
                } else {
                    reader.finish(j, &record).and_then(|_| {
                        if matches!(accepted, Accepted::Ready) {
                            receive::recover(c, j, || reader.check_owner())
                        } else {
                            Ok(())
                        }
                    })
                };
                if let Err(err) = result {
                    // A durable outbox survives an unavailable broker. Don't
                    // block shutdown on another send or mask a prior poll error.
                    if !c.volatile() && err.is::<rdkafka::error::KafkaError>() {
                        return Err(poll_error.unwrap_or(err));
                    }
                    if receiver {
                        return flush_receipts(c, j, producer, reader, Err(err)).await;
                    }
                    return Err(err);
                }
                if retry {
                    paused.admitted(&record);
                    health.ready(paused.is_empty());
                }
                telemetry::accepted(&record.data);
                if complete && receiver && c.receipts {
                    pending.add();
                }
            }
            if !paused.is_empty() {
                records.retain(|record| !paused.waiting(record));
            }
            if let Some(err) = poll_error {
                return Err(err);
            }
            if pending.due(c) {
                pending.flush(c, j, producer, reader).await?;
            }
            idle = Instant::now();
        } else {
            pending.flush(c, j, producer, reader).await?;
            if wait_ms != 0 || reader.commit_due() {
                reader.flush(j)?;
            }
            if wait_ms != 0 && !scanning {
                reclaim.tick(j)?;
            }
            if once && idle.elapsed() >= Duration::from_secs(2) {
                break;
            }
        }
        tokio::task::yield_now().await;
    }
    health.ready(false);
    if let Some(work) = &mut scan {
        work.flush(j)?;
    }
    pending.flush(c, j, producer, reader).await?;
    reader.flush(j)
}
