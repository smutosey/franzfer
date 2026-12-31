//! Manual assignments have one synchronous committer per reader. A timeout
//! cannot safely cancel librdkafka's rd_kafka_commit(sync) or prove its fate.
use super::TIMEOUT;
use anyhow::{Context, Result, ensure};
use rdkafka::{
    TopicPartitionList,
    consumer::{BaseConsumer, CommitMode, Consumer},
    error::{KafkaError, KafkaResult, RDKafkaErrorCode},
};
use std::{
    sync::mpsc::{self, Receiver, RecvTimeoutError, Sender},
    thread,
    time::{Duration, Instant},
};

/// A request retried before the group coordinator reconnects may fail
/// in the local queue without consuming a retry. Let discovery run first.
/// This backoff applies to failed protocol requests, not ordinary fetches.
pub(super) fn configure(config: &mut rdkafka::ClientConfig) -> &mut rdkafka::ClientConfig {
    config
        // With manual assignment librdkafka still uses session.timeout.ms
        // for its deferred OffsetCommit queue while the coordinator is down.
        // socket.timeout.ms alone only covers network requests.
        .set("session.timeout.ms", TIMEOUT.as_millis().to_string())
        .set("socket.timeout.ms", TIMEOUT.as_millis().to_string())
        .set("retry.backoff.ms", "1500")
        .set("retry.backoff.max.ms", "3000")
}

fn transient(error: &KafkaError) -> bool {
    use RDKafkaErrorCode::{CoordinatorLoadInProgress, CoordinatorNotAvailable, NotCoordinator};
    match error {
        KafkaError::MetadataFetch(code) | KafkaError::OffsetFetch(code) => {
            matches!(
                code,
                NotCoordinator | CoordinatorNotAvailable | CoordinatorLoadInProgress
            )
        }
        _ => false,
    }
}

// Retry only a read. Never retry a write with an unknown outcome here.
fn fetch(
    requested: &TopicPartitionList,
    mut read: impl FnMut(TopicPartitionList, Duration) -> KafkaResult<TopicPartitionList>,
    elapsed: impl Fn() -> Duration,
    wait: impl Fn(Duration),
) -> Result<TopicPartitionList> {
    let mut backoff = Duration::from_millis(250);
    let mut attempts = 0;
    loop {
        let remaining = TIMEOUT.saturating_sub(elapsed());
        ensure!(
            remaining.as_millis() > 0,
            "Kafka OffsetFetch deadline exceeded after {attempts} attempts"
        );
        attempts += 1;
        let result = read(requested.clone(), remaining).and_then(|offsets| {
            for entry in offsets.elements() {
                entry.error()?;
            }
            Ok(offsets)
        });
        match result {
            Ok(offsets) => {
                ensure!(
                    offsets.count() == requested.count()
                        && requested
                            .elements()
                            .iter()
                            .all(|e| offsets.find_partition(e.topic(), e.partition()).is_some()),
                    "Kafka OffsetFetch returned an incomplete partition list"
                );
                return Ok(offsets);
            }
            Err(error) => {
                let spent = elapsed();
                if !transient(&error) || TIMEOUT.saturating_sub(spent) <= backoff {
                    let message = format!(
                        "Kafka OffsetFetch failed after {attempts} attempts in {spent:?}: {error}"
                    );
                    return Err(error).context(message);
                }
                if attempts == 1 {
                    crate::telemetry::coordinator_wait("offset_fetch", spent, requested.count());
                }
                wait(backoff);
                backoff = (backoff * 2).min(Duration::from_secs(1));
            }
        }
    }
}

pub(super) fn committed<C: rdkafka::consumer::ConsumerContext>(
    consumer: &BaseConsumer<C>,
    requested: &TopicPartitionList,
) -> Result<TopicPartitionList> {
    let start = Instant::now();
    let result = fetch(
        requested,
        |list, timeout| consumer.committed_offsets(list, timeout),
        || start.elapsed(),
        thread::sleep,
    );
    if result.is_ok() {
        crate::telemetry::coordinator_resumed("offset_fetch");
    }
    result
}

struct Pending {
    since: Instant,
    partitions: usize,
    operation: &'static str,
}

// One observer per reader. It owns only diagnostic data, never the consumer
// or offsets. A slow sync commit must finish before the next session can start.
pub(super) struct CommitMonitor {
    tx: Sender<Option<Pending>>,
}

fn observe(rx: Receiver<Option<Pending>>, threshold: Duration, mut warn: impl FnMut(Pending)) {
    while let Ok(event) = rx.recv() {
        if let Some(pending) = event {
            // The caller always sends Start, Done in pairs, with no overlap.
            match rx.recv_timeout(threshold.saturating_sub(pending.since.elapsed())) {
                Ok(None) => {}
                Err(RecvTimeoutError::Timeout) => warn(pending),
                Err(RecvTimeoutError::Disconnected) => return,
                Ok(Some(_)) => unreachable!("concurrent synchronous commits"),
            }
        } else {
            crate::telemetry::coordinator_resumed("offset_commit");
        }
    }
}

impl CommitMonitor {
    pub(super) fn start() -> Result<Self> {
        let (tx, rx) = mpsc::channel();
        thread::Builder::new()
            .name("kafka-commit-monitor".into())
            .spawn(move || {
                observe(rx, TIMEOUT, |p| {
                    crate::telemetry::coordinator_wait(
                        p.operation,
                        p.since.elapsed(),
                        p.partitions,
                    );
                });
            })?;
        Ok(Self { tx })
    }

    pub(super) fn commit<C: rdkafka::consumer::ConsumerContext>(
        &mut self,
        consumer: &BaseConsumer<C>,
        offsets: &TopicPartitionList,
        operation: &'static str,
    ) -> Result<()> {
        let since = Instant::now();
        let _ = self.tx.send(Some(Pending {
            since,
            partitions: offsets.count(),
            operation,
        }));
        let outcome = consumer.commit(offsets, CommitMode::Sync);
        let _ = self.tx.send(None);
        if let Err(error) = outcome {
            let message = format!(
                "Kafka {operation} OffsetCommit failed for {} partition(s) after {:?}, broker position unconfirmed: {error}",
                offsets.count(),
                since.elapsed()
            );
            return Err(error).context(message);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::Offset;
    use std::cell::Cell;

    // Exercise the real synchronous librdkafka client against its local mock
    // broker. Run under an external timeout to catch a blocked native call.
    #[test]
    #[ignore = "uses a local mock Kafka broker; run under timeout"]
    fn not_coordinator_on_commit_and_fetch() -> Result<()> {
        use rdkafka::{
            ClientConfig,
            mocking::MockCluster,
            types::{RDKafkaApiKey, RDKafkaRespErr},
        };
        let cluster = MockCluster::new(1)?;
        cluster.create_topic("data", 1, 1)?;
        struct Trace;
        impl rdkafka::ClientContext for Trace {
            fn log(&self, _: rdkafka::config::RDKafkaLogLevel, facility: &str, line: &str) {
                if matches!(
                    facility,
                    "CGRPSTATE"
                        | "CGRPCOORD"
                        | "COMMIT"
                        | "REQERR"
                        | "OFFSET"
                        | "COORD"
                        | "CGRPQUERY"
                        | "CGRPOP"
                        | "RETRY"
                        | "RECV"
                        | "SEND"
                ) {
                    eprintln!("{facility} {line}");
                }
            }
        }
        impl rdkafka::consumer::ConsumerContext for Trace {}
        let mut config = ClientConfig::new();
        configure(&mut config);
        let trace = std::env::var_os("FRANZFER_TEST_COMMIT_TRACE").is_some();
        if trace {
            config
                .set("debug", "cgrp,broker,protocol")
                .set_log_level(rdkafka::config::RDKafkaLogLevel::Debug);
        }
        let consumer: BaseConsumer<Trace> = config
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "franzfer-recovery")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .create_with_context(Trace)?;
        let mut offsets = TopicPartitionList::new();
        offsets.add_partition_offset("data", 0, Offset::Offset(0))?;
        consumer.assign(&offsets)?;
        let mut monitor = CommitMonitor::start()?;
        monitor.commit(&consumer, &offsets, "init")?;
        let error = RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_COORDINATOR;
        cluster.request_errors(RDKafkaApiKey::OffsetCommit, &[error]);
        offsets.set_partition_offset("data", 0, Offset::Offset(4))?;
        let outcome = if trace {
            thread::scope(|s| {
                let handle = s.spawn(|| monitor.commit(&consumer, &offsets, "fault injection"));
                while !handle.is_finished() {
                    consumer.poll(Duration::from_millis(100));
                }
                handle.join().unwrap()
            })
        } else {
            monitor.commit(&consumer, &offsets, "fault injection")
        };
        eprintln!("single injected OffsetCommit result {outcome:?}");
        outcome?;
        cluster.request_errors(RDKafkaApiKey::OffsetFetch, &[error; 5]);
        let read = committed(&consumer, &offsets)?;
        let position = read.find_partition("data", 0).unwrap().offset();
        eprintln!("position after five injected OffsetFetch errors {position:?}");
        assert_eq!(position, Offset::Offset(4));
        offsets.set_partition_offset("data", 0, Offset::Offset(8))?;
        monitor.commit(&consumer, &offsets, "recovered")?;
        let read = committed(&consumer, &offsets)?;
        assert_eq!(
            read.find_partition("data", 0).unwrap().offset(),
            Offset::Offset(8)
        );
        Ok(())
    }

    fn request() -> TopicPartitionList {
        let mut list = TopicPartitionList::new();
        list.add_partition("data", 0);
        list.add_partition("replay", 0);
        list
    }

    #[test]
    fn coordinator_recovery_reuses_only_remaining_read_budget() -> Result<()> {
        let elapsed = Cell::new(Duration::ZERO);
        let mut budgets = Vec::new();
        let result = fetch(
            &request(),
            |mut list, budget| {
                budgets.push(budget);
                elapsed.set(elapsed.get() + Duration::from_secs(1));
                if budgets.len() == 1 {
                    return Err(KafkaError::MetadataFetch(RDKafkaErrorCode::NotCoordinator));
                }
                list.set_partition_offset("data", 0, Offset::Offset(9))?;
                Ok(list)
            },
            || elapsed.get(),
            |pause| elapsed.set(elapsed.get() + pause),
        )?;
        assert_eq!(budgets, [TIMEOUT, TIMEOUT - Duration::from_millis(1250)]);
        assert_eq!(
            result.find_partition("data", 0).unwrap().offset(),
            Offset::Offset(9)
        );
        Ok(())
    }

    #[test]
    fn outage_does_not_restart_the_budget_or_retry_commits() {
        let elapsed = Cell::new(Duration::ZERO);
        let mut attempts = 0;
        let result = fetch(
            &request(),
            |_, budget| {
                assert!(budget > Duration::ZERO);
                assert_eq!(budget + elapsed.get(), TIMEOUT);
                attempts += 1;
                assert!(attempts <= 12, "unbounded coordinator retries");
                Err(KafkaError::OffsetFetch(
                    RDKafkaErrorCode::CoordinatorLoadInProgress,
                ))
            },
            || elapsed.get(),
            |pause| elapsed.set(elapsed.get() + pause),
        );
        assert!(result.is_err());
        assert!(attempts > 1 && elapsed.get() < TIMEOUT);
        assert!(!transient(&KafkaError::ConsumerCommit(
            RDKafkaErrorCode::NotCoordinator
        )));
    }

    #[test]
    fn permanent_errors_and_incomplete_assignments_fail_closed() {
        for error in [true, false] {
            let result = fetch(
                &request(),
                |_, _| {
                    if error {
                        Err(KafkaError::OffsetFetch(
                            RDKafkaErrorCode::GroupAuthorizationFailed,
                        ))
                    } else {
                        let mut wrong = TopicPartitionList::new();
                        wrong.add_partition("data", 0);
                        wrong.add_partition("data", 1);
                        Ok(wrong)
                    }
                },
                || Duration::ZERO,
                |_| panic!("unexpected retry"),
            );
            assert!(result.is_err());
        }
    }

    #[test]
    fn monitor_warns_once_and_observes_no_completed_commits() {
        let (tx, rx) = mpsc::channel();
        let start = || {
            Some(Pending {
                since: Instant::now(),
                partitions: 2,
                operation: "flush",
            })
        };
        tx.send(start()).unwrap();
        tx.send(None).unwrap();
        tx.send(start()).unwrap();
        let mut pending = Some(tx);
        let warnings = Cell::new(0);
        observe(rx, Duration::ZERO, |p| {
            assert_eq!(p.partitions, 2);
            warnings.set(warnings.get() + 1);
            pending.take().unwrap().send(None).unwrap();
        });
        assert_eq!(warnings.get(), 1);
    }
}
