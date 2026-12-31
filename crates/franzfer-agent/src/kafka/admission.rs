//! Assignment-local backpressure. Keep coordinates, never a queue of file bytes.
use super::{Reader, Record};
use anyhow::{Result, ensure};
use rdkafka::{Offset, TopicPartitionList, consumer::Consumer};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

struct Blocked {
    offset: i64,
    wake: Option<Instant>,
}

#[derive(Default)]
pub struct PausedPartitions {
    held: BTreeMap<(String, i32), Blocked>,
}

fn partition(topic: &str, part: i32) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, part);
    list
}

impl PausedPartitions {
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    pub fn pause(&mut self, reader: &Reader, record: &Record) -> Result<()> {
        reader.check_owner()?;
        let (topic, part) = &record.key;
        reader.consumer.pause(&partition(topic, *part))?;
        reader.check_owner()?;
        let previous = self.held.insert(
            record.key.clone(),
            Blocked {
                offset: record.offset,
                wake: Some(Instant::now() + Duration::from_secs(1)),
            },
        );
        if previous.is_none() {
            crate::telemetry::partition_pressure(false, *part, record.offset);
        }
        Ok(())
    }

    pub fn resume_due(&mut self, reader: &Reader) -> Result<()> {
        for ((topic, part), blocked) in &mut self.held {
            if !blocked
                .wake
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                continue;
            }
            reader.check_owner()?;
            reader.consumer.seek(
                topic,
                *part,
                Offset::Offset(blocked.offset),
                Duration::from_secs(2),
            )?;
            reader.check_owner()?;
            reader.consumer.resume(&partition(topic, *part))?;
            blocked.wake = None;
        }
        Ok(())
    }

    // A poll window may already hold more records behind the failed Begin.
    // The seek re-reads that entire suffix. Never finish it from this window.
    pub fn waiting(&self, record: &Record) -> bool {
        self.held.get(&record.key).is_some_and(|b| b.wake.is_some())
    }

    pub fn retrying(&self, record: &Record) -> Result<bool> {
        let Some(blocked) = self.held.get(&record.key) else {
            return Ok(false);
        };
        ensure!(
            blocked.wake.is_none() && blocked.offset == record.offset,
            "unexpected position after partition resume"
        );
        Ok(true)
    }

    pub fn admitted(&mut self, record: &Record) {
        self.held.remove(&record.key);
        crate::telemetry::partition_pressure(true, record.key.1, record.offset);
    }
}
