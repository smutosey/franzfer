//! Eager group assignment for a single owner of a whole route journal.
//! Only the thread calling BaseConsumer::poll runs the rebalance callbacks.
//! Neither a callback nor a background worker writes journal positions.
use super::{BaseConsumer, Config, Consumer, Journal, Reader, Result, TopicPartitionList};
use crate::telemetry;
use anyhow::ensure;
use rdkafka::consumer::{ConsumerContext, Rebalance};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct ReaderContext {
    epoch: AtomicU64,
    assigned: AtomicBool,
}

impl ConsumerContext for ReaderContext {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, event: &Rebalance<'_>) {
        self.assigned
            .store(matches!(event, Rebalance::Assign(_)), Relaxed);
        self.epoch.fetch_add(1, Relaxed);
    }
}

pub(super) struct Subscription {
    group: String,
    expected: TopicPartitionList,
    epoch: u64,
}

impl Subscription {
    pub(super) fn new(group: String, expected: TopicPartitionList) -> Self {
        Self {
            group,
            expected,
            epoch: 0,
        }
    }

    fn complete(&self, assigned: &TopicPartitionList) -> bool {
        assigned.count() == self.expected.count()
            && self
                .expected
                .elements()
                .iter()
                .all(|p| assigned.find_partition(p.topic(), p.partition()).is_some())
    }
}

impl Reader {
    pub fn changed(&self) -> bool {
        self.subscription
            .as_ref()
            .is_some_and(|s| s.epoch != self.consumer.context().epoch.load(Relaxed))
    }

    pub fn check_owner(&self) -> Result<()> {
        if self.subscription.is_some() {
            ensure!(
                !self.changed() && !self.consumer.assignment_lost(),
                "Kafka assignment lost"
            );
        }
        Ok(())
    }

    // A partial assignment cannot safely run recover(), which covers the
    // whole journal. Keep polling the same group without a leave/join loop.
    pub async fn acquire(
        &mut self,
        c: &Config,
        j: &Journal,
        h: &telemetry::Health,
        once: bool,
    ) -> Result<bool> {
        let Some(s) = self.subscription.as_mut() else {
            return Ok(true);
        };
        let started = Instant::now();
        h.ready(false);
        self.positions.clear();
        self.batch = Default::default();
        while !crate::stopping() {
            if crate::control::service(c, j).await? {
                return Ok(false);
            }
            h.tick();
            ensure!(
                !once || started.elapsed() < Duration::from_secs(30),
                "incomplete Kafka group assignment"
            );
            let ctx = self.consumer.context();
            let epoch = ctx.epoch.load(Relaxed);
            if epoch == s.epoch {
                if let Some(result) = self.consumer.poll(Duration::from_millis(100)) {
                    result?;
                }
                continue;
            }
            s.epoch = epoch;
            let assigned = self.consumer.assignment()?;
            let expected = s.expected.count();
            let count = assigned.count();
            if !ctx.assigned.load(Relaxed) || !s.complete(&assigned) {
                if count > 0 {
                    self.consumer.pause(&assigned)?;
                }
                telemetry::assignment(false, epoch, count, expected);
                continue;
            }
            // Never use data prefetched from default group offsets. restore
            // re-reads watermarks and offsets, fences every journal cursor,
            // then seeks within the assignment to explicit validated positions.
            let group = s.group.clone();
            if crate::stopping() {
                return Ok(false);
            }
            self.check_owner()?;
            self.restore(c, j, &group, &assigned, super::Purpose::Run)?;
            self.check_owner()?;
            self.consumer.resume(&assigned)?;
            telemetry::assignment(true, epoch, count, expected);
            return Ok(true);
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_the_entire_route_is_eligible_for_recovery() {
        let mut list = TopicPartitionList::new();
        list.add_partition("data", 0);
        list.add_partition("replay", 0);
        let s = Subscription::new("group".into(), list.clone());
        assert!(s.complete(&list));
        let mut other = TopicPartitionList::new();
        assert!(!s.complete(&other));
        other.add_partition("data", 0);
        assert!(!s.complete(&other));
        other.add_partition("data", 1);
        assert!(!s.complete(&other));
    }
}
