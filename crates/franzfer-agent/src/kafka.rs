use crate::config::{Config, JournalBackend};
use anyhow::{Context, Result, ensure};
use franzfer_core::protocol::names;
use franzfer_core::protocol::*;
use franzfer_state::{Journal, Partition};
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer},
};
use std::{collections::BTreeMap, time::Duration};
const TIMEOUT: Duration = Duration::from_secs(10);
mod admission;
pub use admission::PausedPartitions;
mod coordinator;
mod options;
mod rebalance;
pub use options::validate_options;
use rebalance::{ReaderContext, Subscription};

pub fn can_defer_commit(c: &Config, error: &anyhow::Error) -> bool {
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};
    c.journal_backend == JournalBackend::Sqlite
        && !c.process_durability
        && matches!(
            error.downcast_ref::<KafkaError>(),
            Some(KafkaError::ConsumerCommit(
                RDKafkaErrorCode::WaitingForCoordinator
            ))
        )
}

pub fn settings(c: &Config) -> Result<ClientConfig> {
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &c.bootstrap)
        .set("security.protocol", "ssl")
        .set("ssl.ca.location", c.ca.to_str().context("CA path")?)
        .set(
            "ssl.key.location",
            c.private_key.to_str().context("key path")?,
        )
        .set(
            "ssl.certificate.location",
            c.certificate.to_str().context("certificate path")?,
        )
        .set("allow.auto.create.topics", "false")
        .set("client.id", "franzfer");
    Ok(client)
}
pub fn consumer_settings(c: &Config) -> Result<ClientConfig> {
    options::consumer(c, settings(c)?)
}
pub fn producer(c: &Config) -> Result<FutureProducer> {
    let producer: FutureProducer = options::producer(c, settings(c)?)?.create()?;
    for topic in publisher_destinations(c) {
        check_topic(producer.client(), c, &topic)?;
    }
    Ok(producer)
}

// A receipt subscription only verifies receipt topics. Validate data and
// replay partitions before recovering a sender or claiming its first input.
fn publisher_destinations(c: &Config) -> Vec<String> {
    if c.recipient.is_none() && c.mode == crate::config::Mode::KafkaOnly {
        output_topics(c)
    } else {
        Vec::new()
    }
}

pub fn producer_only(c: &Config) -> bool {
    c.recipient.is_none() && !c.receipts
}

pub fn verify_route(c: &Config, j: &Journal, purpose: Purpose) -> Result<()> {
    if producer_only(c) {
        drop(producer(c)?);
    } else {
        Reader::open(c, j, purpose)?;
    }
    Ok(())
}

fn output_topics(c: &Config) -> Vec<String> {
    if let Some(id) = &c.recipient {
        return if c.receipts {
            vec![names::receipt(&c.route, id)]
        } else {
            Vec::new()
        };
    }
    let mut topics = vec![names::data(&c.route)];
    for r in &c.recipients {
        topics.push(names::replay(&c.route, &r.id));
    }
    topics
}

// Metadata checks do not publish probes or attest to WRITE permission.
fn check_topic(
    client: &rdkafka::client::Client<impl rdkafka::ClientContext>,
    c: &Config,
    topic: &str,
) -> Result<()> {
    let md = client
        .fetch_metadata(Some(topic), TIMEOUT)
        .map_err(|error| {
            anyhow::anyhow!("Kafka topic metadata unavailable for {topic}: {error}")
        })?;
    let t = md
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .context("missing topic")?;
    ensure!(
        t.error().is_none() && t.partitions().len() == c.partitions as usize,
        "topic {topic}: invalid partition count or ACL"
    );
    Ok(())
}
fn encode_record(c: &Config, e: &Envelope) -> Result<Vec<u8>> {
    let bytes = {
        let _timer = crate::telemetry::WIRE_ENCODE.start();
        franzfer_wire::encode(e, &c.limits())?
    };
    crate::telemetry::WIRE_BYTES
        .fetch_add(bytes.len() as u64, std::sync::atomic::Ordering::Relaxed);
    Ok(bytes)
}

async fn enqueue(
    p: &FutureProducer,
    c: &Config,
    e: &Envelope,
    part: i32,
) -> Result<DeliveryFuture> {
    let bytes = encode_record(c, e)?;
    let topic = e.topic();
    let mut record = FutureRecord::to(&topic)
        .key(&e.transfer_id[..])
        .payload(&bytes)
        .partition(part);
    let _timer = crate::telemetry::PRODUCE.start();
    // Only QueueFull returns a record known not to have entered librdkafka.
    // Retry that exact record in order. Never enqueue again on a lost ACK.
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        match p.send_result(record) {
            Ok(ack) => return Ok(ack),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), unsent))
                if tokio::time::Instant::now() < deadline =>
            {
                record = unsent;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            Err((error, _)) => return Err(error.into()),
        }
    }
}

/// Submit in journal order, within the minimum supported producer queue.
/// On any enqueue or delivery failure the whole unacknowledged page is replayable.
pub async fn send_receipts(p: &FutureProducer, c: &Config, events: &[Envelope]) -> Result<Vec<Id>> {
    let mut confirmed = Vec::with_capacity(events.len());
    let mut pending = Vec::with_capacity(16);
    for window in events.chunks(16) {
        for e in window {
            let Body::Receipt { event_id, .. } = e.body else {
                anyhow::bail!("unexpected outbox event")
            };
            let part = partition(&e.transfer_id, c.partitions).context("partition")? as i32;
            pending.push((event_id, part, enqueue(p, c, e, part).await?));
        }
        let _timer = crate::telemetry::PRODUCE.start();
        for (event_id, part, ack) in pending.drain(..) {
            let sent = ack.await?.map_err(|(err, _)| err)?;
            ensure!(sent.partition == part, "wrong partition");
            confirmed.push(event_id);
        }
    }
    Ok(confirmed)
}

pub async fn send(p: &FutureProducer, c: &Config, e: &Envelope, part: i32) -> Result<()> {
    let bytes = encode_record(c, e)?;
    let topic = e.topic();
    let _timer = crate::telemetry::PRODUCE.start();
    let sent = p
        .send(
            FutureRecord::to(&topic)
                .key(&e.transfer_id[..])
                .payload(&bytes)
                .partition(part),
            TIMEOUT,
        )
        .await
        .map_err(|(err, _)| err)?;
    ensure!(sent.partition == part, "wrong partition");
    Ok(())
}

// Queue in partition order. End may only follow successful delivery of all chunks.
pub struct ChunkWindow {
    queue: std::collections::VecDeque<DeliveryFuture>,
    bound: usize,
    partition: i32,
}
impl ChunkWindow {
    pub fn for_large(c: &Config, partition: i32) -> Self {
        Self {
            bound: ((16 * 1024 * 1024) / c.max_record_bytes.max(1)).clamp(1, 16),
            ..Self::new(c, partition)
        }
    }

    pub fn new(c: &Config, partition: i32) -> Self {
        Self {
            queue: Default::default(),
            bound: ((4 * 1024 * 1024) / c.max_record_bytes.max(1)).clamp(1, 8),
            partition,
        }
    }

    async fn confirm_one(&mut self) -> Result<()> {
        let pending = self.queue.pop_front().context("missing queued chunk")?;
        let _timer = crate::telemetry::PRODUCE.start();
        let _ack = crate::telemetry::CHUNK_ACK.start();
        let sent = pending.await?.map_err(|(err, _)| err)?;
        ensure!(sent.partition == self.partition, "wrong partition");
        Ok(())
    }

    pub async fn push(&mut self, p: &FutureProducer, c: &Config, e: &Envelope) -> Result<()> {
        if self.queue.len() == self.bound {
            self.confirm_one().await?;
        }
        self.queue
            .push_back(enqueue(p, c, e, self.partition).await?);
        Ok(())
    }

    pub async fn finish(mut self) -> Result<()> {
        while !self.queue.is_empty() {
            self.confirm_one().await?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Prefix {
    // Only records accepted by receive reach this cursor. A journal-proven
    // duplicate can interrupt an original, but cannot close its prefix.
    open: Option<Id>,
    interrupted: Option<Id>,
}
impl Prefix {
    fn update(&mut self, publication: Id, offset: i64, body: &Body) -> Result<Option<i64>> {
        match body {
            Body::Begin { .. } => {
                if self.open.is_some_and(|id| id != publication) {
                    ensure!(self.interrupted.is_none(), "nested duplicate Begin");
                    self.interrupted = self.open;
                }
                self.open = Some(publication);
            }
            Body::Chunk { .. } => ensure!(self.open == Some(publication), "unmatched Chunk"),
            Body::End { .. } => {
                ensure!(self.open == Some(publication), "unmatched End");
                self.open = self.interrupted.take();
            }
            _ => ensure!(
                self.interrupted.is_none() && self.open != Some(publication),
                "multipart publication ID reused"
            ),
        }
        if self.open.is_some() {
            return Ok(None);
        }
        Ok(Some(offset.checked_add(1).context("offset overflow")?))
    }
}
struct Cursor {
    key: Partition,
    // On a reopened session a handoff may already exist for a record whose
    // broker commit was lost. Keep it until the initial backlog is consumed.
    initial_high: i64,
    generation: u64,
    safe: i64,
    committed: i64,
    prefix: Prefix,
    pending: Option<i64>,
    // Only a successful receipt transaction for this generation covers
    // a pending prefix. A recovered safe position alone is not a fence.
    receipt_fence: Option<i64>,
}
#[derive(Default)]
struct CommitBatch {
    count: usize,
    first: Option<std::time::Instant>,
}
impl CommitBatch {
    fn due(&mut self, completed: bool) -> bool {
        if completed {
            self.first.get_or_insert_with(std::time::Instant::now);
            self.count += 1;
        }
        self.count >= 64
            || self
                .first
                .is_some_and(|t| t.elapsed() >= Duration::from_secs(1))
    }
}
pub enum Purpose {
    Init,
    Check,
    Run,
}

pub struct Reader {
    consumer: BaseConsumer<ReaderContext>,
    subscription: Option<Subscription>,
    commits: coordinator::CommitMonitor,
    batch: CommitBatch,
    positions: BTreeMap<(String, i32), Cursor>,
}
impl rdkafka::ClientContext for ReaderContext {
    fn stats_raw(&self, raw: &[u8]) {
        let Ok(stats) = serde_json::from_slice::<serde_json::Value>(raw) else {
            return;
        };
        crate::telemetry::kafka_stats(&stats);
        // Benchmark diagnostics only. Do not log addresses or topic names.
        if std::env::var_os("FRANZFER_BENCH_NET").as_deref() != Some("1".as_ref()) {
            return;
        }
        let Some(brokers) = stats["brokers"].as_object() else {
            return;
        };
        let sum = |key: &str| {
            brokers
                .values()
                .filter_map(|b| b.pointer(key)?.as_u64())
                .sum::<u64>()
        };
        eprintln!(
            "FRANZFER_FETCH {} {} {} {} {}",
            stats["rx_bytes"],
            stats["rxmsg_bytes"],
            sum("/req/Fetch"),
            sum("/rxpartial"),
            stats["rxmsgs"]
        );
    }
}
pub struct Record {
    pub wire_bytes: usize,
    pub key: (String, i32),
    pub offset: i64,
    pub data: Envelope,
}
impl Record {
    pub fn continuation(&self) -> bool {
        matches!(self.data.body, Body::Chunk { .. } | Body::End { .. })
    }
    pub fn completes_file(&self) -> bool {
        matches!(
            self.data.body,
            Body::Inline { .. } | Body::End { .. } | Body::Claim { .. }
        )
    }
    pub fn expensive(&self) -> bool {
        match &self.data.body {
            Body::End { part_count, .. } => *part_count >= 32,
            Body::Claim { manifest, .. } => manifest.size >= 16 * 1024 * 1024,
            _ => false,
        }
    }
}
// Don't hold the entire topic in memory. Keep at most one oversized record,
// otherwise bound decoded payloads by configured wire size and a record cap.
pub fn poll_limit(
    receiver: bool,
    workers: usize,
    max_record_bytes: usize,
    budget: u64,
    records: usize,
) -> usize {
    if !receiver {
        return 32;
    }
    if workers == 1 {
        return 1;
    }
    if max_record_bytes as u64 >= budget {
        1
    } else {
        records
    }
}

pub fn fits_next(used: usize, maximum: usize, budget: u64) -> bool {
    used.checked_add(maximum)
        .is_some_and(|sum| sum as u64 <= budget)
}

/// Carry an incomplete suffix to the next poll. When no file ends here,
/// feed the streaming assembler immediately so a large file always progresses.
pub fn ready_prefix(records: &[Record]) -> usize {
    records
        .iter()
        .rposition(Record::completes_file)
        .map_or(records.len(), |i| i + 1)
}

struct Start {
    offset: i64,
    generation: u64,
    safe: i64,
}

fn select_start(
    broker: Offset,
    old: Option<(u64, i64, i64)>,
    (lo, hi): (i64, i64),
    init: bool,
    offsets_only: bool,
) -> Result<Start> {
    let offset = if offsets_only {
        // A fresh process has no local state. Within the same process, retain
        // the safe prefix and advance the fence even after an uncertain ACK.
        match (init, broker) {
            (true, Offset::Invalid) if old.is_none() => lo,
            (true, _) => anyhow::bail!("cannot initialize an existing Kafka position"),
            (false, Offset::Offset(n)) => n,
            (false, _) => anyhow::bail!("missing Kafka position, refusing to reset"),
        }
    } else {
        match broker {
            Offset::Offset(n) => {
                ensure!(old.is_some() || init, "unknown journal");
                n
            }
            Offset::Invalid if init && old.is_none() => lo,
            // fence_initial rejects a vanished offset after an observed ACK.
            Offset::Invalid if old.is_some() => old.context("missing initial position")?.2,
            _ => anyhow::bail!("missing consumer offset, initialize storage explicitly"),
        }
    };
    ensure!(
        offset >= lo && offset <= hi && (!offsets_only || lo >= 0),
        "Kafka retention gap or truncated partition"
    );
    let (generation, safe, committed) = old.unwrap_or((0, offset, offset));
    ensure!(
        offset >= committed && offset <= safe && safe <= hi,
        "offset inconsistent with journal"
    );
    Ok(Start {
        offset,
        generation: generation.checked_add(1).context("generation exhausted")?,
        safe,
    })
}

// Only init in offsets mode. Persist the exact low watermarks before the
// first broker write. A retry can fill missing partitions, but may neither
// adopt an unrelated group nor rewind a position that has since advanced.
pub const INIT_INTENT: &str = "offsets-init.v1";

fn initial_commit(
    path: &std::path::Path,
    binding: [u8; 32],
    desired: &TopicPartitionList,
    observed: &TopicPartitionList,
) -> Result<TopicPartitionList> {
    let mut missing = TopicPartitionList::new();
    let mut plan = Vec::new();
    let resume = path.try_exists()?;
    for entry in desired.elements() {
        let (topic, part) = (entry.topic(), entry.partition());
        let Offset::Offset(start) = entry.offset() else {
            anyhow::bail!("invalid initial position")
        };
        let current = observed
            .find_partition(topic, part)
            .context("missing initial partition")?;
        match current.offset() {
            Offset::Invalid => missing.add_partition_offset(topic, part, entry.offset())?,
            Offset::Offset(n) if resume && n == start => (),
            _ => anyhow::bail!("refusing to initialize an existing or advanced Kafka position"),
        }
        plan.push((topic.to_owned(), part, start));
    }
    plan.sort_unstable();
    let bytes = serde_json::to_vec(&(binding, plan))?;
    if resume {
        let file = crate::fs::regular(path)?;
        ensure!(
            file.metadata()?.len() == bytes.len() as u64
                && std::io::read_to_string(file)?.as_bytes() == bytes,
            "initial offsets or route changed, reconciliation required"
        );
    } else {
        crate::fs::save_new(path, &bytes)?;
    }
    Ok(missing)
}

impl Reader {
    pub fn history_safe(&self) -> bool {
        self.batch.count == 0
            && !self.positions.is_empty()
            && self.positions.values().all(|cur| {
                cur.pending.is_none()
                    && cur.prefix.open.is_none()
                    && cur.committed >= cur.initial_high
                    && cur.safe == cur.committed
            })
    }

    pub fn open(c: &Config, j: &Journal, purpose: Purpose) -> Result<Self> {
        let managed = matches!(purpose, Purpose::Run) && c.kafka_group_assignment;
        let (group, topics) = if let Some(r) = &c.recipient {
            (
                names::group(&c.route, r),
                vec![names::data(&c.route), names::replay(&c.route, r)],
            )
        } else {
            ensure!(c.receipts, "sender has no receipt subscription");
            (
                names::receipt_group(&c.route, &c.sender),
                c.recipients
                    .iter()
                    .map(|r| names::receipt(&c.route, &r.id))
                    .collect(),
            )
        };
        let mut config = consumer_settings(c)?;
        if c.monitor.is_some() {
            config.set("statistics.interval.ms", "5000");
        }
        if c.recipient.is_some()
            && std::env::var_os("FRANZFER_BENCH_NET").as_deref() == Some("1".as_ref())
        {
            config.set("statistics.interval.ms", "200");
        }
        if managed {
            config.set("partition.assignment.strategy", "roundrobin");
        }
        let consumer: BaseConsumer<ReaderContext> = config
            .set("group.id", &group)
            .create_with_context(ReaderContext::default())?;
        let mut list = TopicPartitionList::new();
        if matches!(purpose, Purpose::Check) {
            for topic in output_topics(c) {
                check_topic(consumer.client(), c, &topic)?;
            }
        }
        for topic in &topics {
            check_topic(consumer.client(), c, topic)?;
            for part in 0..c.partitions as i32 {
                list.add_partition(topic, part);
            }
        }
        let mut reader = Self {
            consumer,
            subscription: None,
            commits: coordinator::CommitMonitor::start()?,
            batch: CommitBatch::default(),
            positions: BTreeMap::new(),
        };
        if managed {
            reader
                .consumer
                .subscribe(&topics.iter().map(String::as_str).collect::<Vec<_>>())?;
            reader.subscription = Some(Subscription::new(group, list));
        } else {
            reader.restore(c, j, &group, &list, purpose)?;
        }
        Ok(reader)
    }

    fn restore(
        &mut self,
        c: &Config,
        j: &Journal,
        group: &str,
        list: &TopicPartitionList,
        purpose: Purpose,
    ) -> Result<()> {
        let init = matches!(purpose, Purpose::Init);
        let check = matches!(purpose, Purpose::Check);
        let consumer = &self.consumer;
        let offsets_only = matches!(c.journal_backend, JournalBackend::Offsets);
        let offsets = coordinator::committed(consumer, list)?;
        let mut assignments = TopicPartitionList::new();
        let mut positions = BTreeMap::new();
        for entry in offsets.elements() {
            let topic = entry.topic();
            let partition = entry.partition();
            let key = Partition {
                cluster: c.cluster.clone(),
                group: group.into(),
                topic: topic.into(),
                partition,
            };
            let watermarks = consumer
                .fetch_watermarks(topic, partition, TIMEOUT)
                .map_err(|error| {
                    anyhow::anyhow!("Kafka watermarks unavailable for {topic}/{partition}: {error}")
                })?;
            let Start {
                offset: start,
                generation,
                safe,
            } = select_start(
                // For init compute the intended low watermark first. Compare
                // all observed positions against the saved plan below.
                if offsets_only && init {
                    Offset::Invalid
                } else {
                    entry.offset()
                },
                j.position_for_start(key.clone(), matches!(entry.offset(), Offset::Invalid))?,
                watermarks,
                init,
                offsets_only,
            )?;
            self.check_owner()?;
            if !(check || (offsets_only && init)) {
                if matches!(entry.offset(), Offset::Invalid) {
                    j.fence_initial(key.clone(), generation, start)?;
                } else {
                    j.fence(key.clone(), generation, start)?;
                }
            }
            assignments.add_partition_offset(topic, partition, Offset::Offset(start))?;
            positions.insert(
                (topic.into(), partition),
                Cursor {
                    initial_high: watermarks.1,
                    key,
                    generation,
                    safe,
                    committed: start,
                    prefix: Prefix::default(),
                    pending: None,
                    receipt_fence: None,
                },
            );
        }
        ensure!(
            positions.len() == list.count() && !positions.is_empty(),
            "missing Kafka partitions"
        );
        if check {
            return Ok(());
        }
        // A single, exclusively locked logical recipient owns all configured partitions.
        if self.subscription.is_some() {
            // A second assign clears librdkafka's assignment_lost flag even
            // when a revoke is still queued. Seek only in the current group
            // assignment and require success for every partition.
            self.check_owner()?;
            for entry in consumer
                .seek_partitions(assignments.clone(), TIMEOUT)?
                .elements()
            {
                entry.error()?;
            }
            self.check_owner()?;
        } else {
            consumer.assign(&assignments)?;
        }
        if offsets_only && init {
            // Validate every partition before committing any. Empty topics
            // must also have an explicit broker position for the next process.
            let missing = initial_commit(
                &c.state.join(INIT_INTENT),
                c.digest()?,
                &assignments,
                &offsets,
            )?;
            if missing.count() > 0 {
                self.commits.commit(consumer, &missing, "initialization")?;
            }
            let confirmed = coordinator::committed(consumer, list)?;
            for cur in positions.values() {
                let entry = confirmed
                    .find_partition(&cur.key.topic, cur.key.partition)
                    .context("missing initial Kafka position")?;
                ensure!(
                    entry.offset() == Offset::Offset(cur.committed),
                    "initial Kafka commit not confirmed"
                );
                j.fence(cur.key.clone(), cur.generation, cur.committed)?;
            }
        }
        self.positions = positions;
        self.batch = CommitBatch::default();
        Ok(())
    }
    pub fn poll(&self, c: &Config, j: &Journal, ms: u64) -> Result<Option<Record>> {
        let msg = {
            let _timer = crate::telemetry::POLL.start();
            self.consumer.poll(Duration::from_millis(ms))
        };
        if self.changed() {
            return Ok(None);
        }
        let Some(m) = msg else {
            return Ok(None);
        };
        Self::decode_record(c, j, &m?).map(Some)
    }

    fn decode_record(c: &Config, j: &Journal, m: &impl Message) -> Result<Record> {
        let topic = m.topic();
        let parsed = (|| -> Result<Envelope> {
            let decoding = crate::telemetry::WIRE_DECODE.start();
            let data = franzfer_wire::decode(
                topic,
                m.key().context("missing key")?,
                m.payload().context("missing payload")?,
                &c.limits(),
            )
            .with_context(|| format!("invalid KFTP at {topic}/{}/{}", m.partition(), m.offset()))?;
            drop(decoding);
            ensure!(
                data.route == c.route && data.revision == c.revision && data.sender == c.sender,
                "unexpected route or sender"
            );
            // The route pins the partition count. A valid key alone cannot
            // prevent a producer from explicitly selecting another partition.
            let expected = partition(&data.transfer_id, c.partitions).context("partition")?;
            ensure!(
                u32::try_from(m.partition()).ok() == Some(expected),
                "unexpected Kafka partition for transfer"
            );
            if let Some(target) = &data.target {
                ensure!(
                    c.recipients.iter().any(|r| r.id == *target),
                    "unexpected target"
                );
            }
            Ok(data)
        })();
        let data = match parsed {
            Ok(d) => d,
            Err(error) => {
                quarantine(
                    c,
                    j,
                    topic,
                    m.partition(),
                    m.offset(),
                    m.payload().unwrap_or_default(),
                    "wire",
                )?;
                return Err(error);
            }
        };
        Ok(Record {
            wire_bytes: m.payload().context("missing payload")?.len(),
            key: (topic.into(), m.partition()),
            offset: m.offset(),
            data,
        })
    }
    pub fn commit_due(&mut self) -> bool {
        self.batch.due(false)
    }
    /// The sender only consumes complete receipts. Persist the last consumed
    /// offset per partition with the events, then let finish() batch broker
    /// ACKs exactly as before. An ACK may cover just part of this transaction.
    pub fn record_receipts(&mut self, j: &Journal, records: &[Record]) -> Result<bool> {
        let _timer = crate::telemetry::RECORD_RECEIPTS.start();
        let mut ends = BTreeMap::new();
        for r in records {
            let cur = self
                .positions
                .get(&r.key)
                .context("unassigned receipt partition")?;
            ensure!(cur.prefix.open.is_none(), "incomplete receipt prefix");
            let next = r.offset.checked_add(1).context("receipt offset overflow")?;
            let previous = ends
                .insert(&r.key, next)
                .or(cur.pending)
                .unwrap_or(cur.committed);
            ensure!(next > previous, "out of order receipt offset");
        }
        let positions = ends
            .iter()
            .map(|(key, next)| {
                let cur = &self.positions[*key];
                (
                    cur.key.clone(),
                    cur.generation,
                    cur.safe.max(*next),
                    cur.committed,
                )
            })
            .collect();
        let events: Vec<_> = records.iter().map(|r| r.data.clone()).collect();
        match j.record_receipts_and_advance(&events, positions) {
            Ok(()) => (),
            // Retry contradictions in order for quarantine. Never retry
            // a stale generation, I/O failure or unknown commit outcome.
            Err(franzfer_state::Error::Conflict(_)) => return Ok(false),
            Err(e) => return Err(e.into()),
        }
        for (key, next) in ends {
            let cur = self
                .positions
                .get_mut(key)
                .context("unassigned receipt partition")?;
            cur.safe = cur.safe.max(next);
            cur.receipt_fence = Some(next);
        }
        Ok(true)
    }
    pub fn finish(&mut self, j: &Journal, r: &Record) -> Result<()> {
        let cur = self
            .positions
            .get_mut(&r.key)
            .context("unassigned partition")?;
        let next = cur
            .prefix
            .update(r.data.publication_id, r.offset, &r.data.body)?;
        if let Some(next) = next {
            cur.pending = Some(next);
        }
        // Avoid replaying an entire large file while a slow output disk blocks
        // the next poll. The complete file is already durable in the inbox.
        if self.batch.due(next.is_some()) || (r.expensive() && next.is_some()) {
            self.flush(j)?;
        }
        Ok(())
    }

    // Only complete prefixes enter this batch. A stop before the broker ACK
    // can replay them. Offsets mode has no local deduplication after restart.
    pub fn flush(&mut self, j: &Journal) -> Result<()> {
        self.check_owner()?;
        if self.batch.count == 0 {
            return Ok(());
        }
        let mut list = TopicPartitionList::new();
        let mut prefixes = Vec::new();
        let mut acknowledgments = Vec::new();
        for cur in self.positions.values() {
            if let Some(next) = cur.pending {
                let safe = cur.safe.max(next);
                if cur.receipt_fence.is_none_or(|fence| next > fence) {
                    prefixes.push((cur.key.clone(), cur.generation, safe, cur.committed));
                }
                acknowledgments.push((cur.key.clone(), cur.generation, safe, next));
                list.add_partition_offset(&cur.key.topic, cur.key.partition, Offset::Offset(next))?;
            }
        }
        if !prefixes.is_empty() {
            let _timer = crate::telemetry::POSITION.start();
            j.advance_batch(prefixes)?;
        }
        {
            let _timer = crate::telemetry::COMMIT.start();
            self.check_owner()?;
            self.commits.commit(&self.consumer, &list, "flush")?;
        }
        self.check_owner()?;
        // Never clear pending cursors on a partial failure. On a lost ACK
        // the next assignment reconciles Kafka against the durable prefix.
        {
            let _timer = crate::telemetry::POSITION.start();
            j.advance_batch(acknowledgments)?;
        }
        for cur in self.positions.values_mut() {
            if let Some(next) = cur.pending.take() {
                cur.safe = cur.safe.max(next);
                cur.committed = next;
            }
        }
        self.batch = CommitBatch::default();
        Ok(())
    }
}
pub fn quarantine(
    c: &Config,
    j: &Journal,
    topic: &str,
    part: i32,
    offset: i64,
    bytes: &[u8],
    kind: &str,
) -> Result<()> {
    let expected = franzfer_core::sha256(bytes)?;
    let digest = hex::encode(expected.0);
    j.incident(
        format!("{topic}/{part}/{offset}/{digest}").into_bytes(),
        kind.into(),
        crate::now(),
    )?;
    let dir = c.state.join("quarantine");
    crate::fs::root(&dir)?;
    let path = dir.join(format!("{digest}.bin"));
    if path.try_exists()? {
        ensure!(
            franzfer_core::sha256(crate::fs::regular(&path)?)? == expected,
            "quarantine content mismatch"
        );
    } else {
        crate::fs::reserve(c, bytes.len() as u64)?;
        crate::fs::save_new(&path, bytes)?;
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r4_03_delivery_windows_are_bounded_and_ack_policy_is_pinned() -> Result<()> {
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        let producer = options::producer(&c, ClientConfig::new())?;
        assert_eq!(producer.get("acks"), Some("all"));
        assert_eq!(producer.get("enable.idempotence"), Some("true"));
        const MIB: usize = 1 << 20;
        for (limit, small, large) in [
            (1024, 8, 16),
            (MIB, 4, 16),
            (MIB + 1, 3, 15),
            (4 * MIB, 1, 4),
            (16 * MIB + 1, 1, 1),
        ] {
            c.max_record_bytes = limit;
            assert_eq!(ChunkWindow::new(&c, 0).bound, small);
            assert_eq!(ChunkWindow::for_large(&c, 0).bound, large);
        }
        Ok(())
    }

    #[test]
    fn optional_receipts_keep_data_and_replay_metadata_checks() -> Result<()> {
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        assert!(c.receipts && !producer_only(&c));
        let outputs = output_topics(&c);
        assert_eq!(publisher_destinations(&c), outputs);
        assert_eq!(outputs[0], names::data(&c.route));
        assert_eq!(outputs.len(), 1 + c.recipients.len());
        for r in &c.recipients {
            assert!(outputs.contains(&names::replay(&c.route, &r.id)));
        }
        c.receipts = false;
        assert!(producer_only(&c));
        assert_eq!(publisher_destinations(&c), outputs);
        assert_eq!(output_topics(&c), outputs);
        c.recipient = Some("archive".into());
        assert!(!producer_only(&c));
        assert!(publisher_destinations(&c).is_empty());
        assert!(output_topics(&c).is_empty());
        c.receipts = true;
        assert!(publisher_destinations(&c).is_empty());
        assert_eq!(
            output_topics(&c),
            [format!("franzfer.v1.receipt.{}.archive", c.route)]
        );
        Ok(())
    }

    #[test]
    fn wrong_partition_quarantines_data_and_replay_before_advancing() -> Result<()> {
        use rdkafka::message::{OwnedMessage, Timestamp};

        let tmp = tempfile::tempdir()?;
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        c.state = tmp.path().join("state");
        c.recipient = Some("archive".into());
        c.partitions = 2;
        c.reserve_free_bytes = 0;
        for dir in crate::fs::storage_dirs(&c) {
            std::fs::create_dir_all(c.state.join(dir))?;
        }
        let j = Journal::create(&tmp.path().join("test.db"), "owner")?;
        let mut transfer_id = franzfer_core::new_id();
        transfer_id[..4].copy_from_slice(&1u32.to_be_bytes());
        for target in [None, c.recipient.clone()] {
            let e = Envelope {
                route: c.route.clone(),
                revision: c.revision,
                sender: c.sender.clone(),
                transfer_id,
                publication_id: franzfer_core::new_id(),
                minor: 0,
                target,
                created_ms: 1,
                body: Body::Chunk {
                    index: 0,
                    data: vec![1],
                },
            };
            let p = Partition {
                cluster: c.cluster.clone(),
                group: "receiver".into(),
                topic: e.topic(),
                partition: 0,
            };
            j.fence(p.clone(), 1, 7)?;
            let bytes = franzfer_wire::encode(&e, &c.limits())?;
            let message = |part| {
                OwnedMessage::new(
                    Some(bytes.clone()),
                    Some(transfer_id.to_vec()),
                    e.topic(),
                    Timestamp::NotAvailable,
                    part,
                    7,
                    None,
                )
            };
            let err = Reader::decode_record(&c, &j, &message(0))
                .err()
                .context("accepted wrong partition")?;
            assert!(err.to_string().contains("unexpected Kafka partition"));
            assert_eq!(j.position(p)?, Some((1, 7, 7)));
            assert_eq!(Reader::decode_record(&c, &j, &message(1))?.data, e);
        }
        assert_eq!(c.state.join("quarantine").read_dir()?.count(), 2);
        Ok(())
    }

    #[test]
    fn r4_08_mismatched_key_stays_blocked_after_quota_release() -> Result<()> {
        use rdkafka::message::{OwnedMessage, Timestamp};

        let tmp = tempfile::tempdir()?;
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        c.state = tmp.path().join("state");
        c.recipient = Some("archive".into());
        c.reserve_free_bytes = 0;
        for dir in crate::fs::storage_dirs(&c) {
            std::fs::create_dir_all(c.state.join(dir))?;
        }
        let db = tmp.path().join("test.db");
        let j = Journal::create(&db, "owner")?;
        let e = Envelope {
            route: c.route.clone(),
            revision: c.revision,
            sender: c.sender.clone(),
            transfer_id: franzfer_core::new_id(),
            publication_id: franzfer_core::new_id(),
            minor: 0,
            target: None,
            created_ms: 1,
            body: Body::Chunk {
                index: 0,
                data: vec![1],
            },
        };
        let p = Partition {
            cluster: c.cluster.clone(),
            group: "receiver".into(),
            topic: e.topic(),
            partition: 0,
        };
        j.fence(p.clone(), 1, 7)?;
        drop(j);
        let bytes = franzfer_wire::encode(&e, &c.limits())?;
        let message = |key| {
            OwnedMessage::new(
                Some(bytes.clone()),
                key,
                e.topic(),
                Timestamp::NotAvailable,
                0,
                7,
                None,
            )
        };
        let mut wrong = e.transfer_id;
        wrong[15] ^= 1;
        let bad = message(Some(wrong.to_vec()));
        let dir = c.state.join("quarantine");
        let size = bytes.len() as u64;
        for quota in [size - 1, size, size] {
            let j = Journal::open(&db, "owner")?;
            c.spool_quota = quota;
            let err = Reader::decode_record(&c, &j, &bad)
                .err()
                .context("accepted conflicting key")?;
            if quota < size {
                assert_eq!(
                    err.downcast_ref::<std::io::Error>().unwrap().kind(),
                    std::io::ErrorKind::StorageFull
                );
                assert_eq!(dir.read_dir()?.count(), 0);
            } else {
                assert!(err.to_string().contains("invalid KFTP"));
                assert_eq!(dir.read_dir()?.count(), 1);
                assert_eq!(
                    std::fs::read(dir.read_dir()?.next().unwrap()?.path())?,
                    bytes
                );
            }
            assert_eq!(j.position(p.clone())?, Some((1, 7, 7)));
            assert!(j.outbox()?.is_empty() && j.pending_deliveries()?.is_empty());
        }
        // Isolate the key check from any structural error in the value.
        let j = Journal::open(&db, "owner")?;
        let correct = message(Some(e.transfer_id.to_vec()));
        assert_eq!(Reader::decode_record(&c, &j, &correct)?.data, e);
        Ok(())
    }

    #[test]
    fn quarantine_checks_quota_and_existing_evidence_before_reuse() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut c = Config::parse(
            &include_str!("../../../deploy/examples/franzfer.toml").replace(
                "/srv/franzfer",
                &tmp.path().to_string_lossy().replace('\\', "/"),
            ),
        )?;
        for dir in crate::fs::storage_dirs(&c) {
            std::fs::create_dir_all(c.state.join(dir))?;
        }
        let j = Journal::create(&tmp.path().join("test.db"), "owner")?;
        c.spool_quota = 3;
        let save = |b: &[u8]| quarantine(&c, &j, "t", 0, 3, b, "wire");
        save(b"abc")?;
        save(b"abc")?;
        let full = save(b"def").unwrap_err();
        assert_eq!(
            full.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::StorageFull
        );
        let dir = c.state.join("quarantine");
        assert_eq!(dir.read_dir()?.count(), 1);
        let path = dir.read_dir()?.next().unwrap()?.path();
        std::fs::write(&path, b"bad")?;
        assert!(save(b"abc").is_err());
        assert_eq!(std::fs::read(path)?, b"bad");
        Ok(())
    }

    #[test]
    fn only_durable_coordinator_wait_can_be_deferred_on_stop() -> Result<()> {
        use rdkafka::error::{KafkaError, RDKafkaErrorCode};
        let mut c: Config = toml::from_str(include_str!("../../../deploy/examples/franzfer.toml"))?;
        let wait = RDKafkaErrorCode::WaitingForCoordinator;
        let error = anyhow::Error::from(KafkaError::ConsumerCommit(wait)).context("flush");
        assert!(can_defer_commit(&c, &error));
        assert!(!can_defer_commit(&c, &KafkaError::OffsetFetch(wait).into()));
        assert!(!can_defer_commit(
            &c,
            &KafkaError::ConsumerCommit(RDKafkaErrorCode::GroupAuthorizationFailed).into()
        ));
        c.process_durability = true;
        assert!(!can_defer_commit(&c, &error));
        c.process_durability = false;
        c.journal_backend = JournalBackend::Offsets;
        assert!(!can_defer_commit(&c, &error));
        Ok(())
    }

    #[test]
    fn offsets_init_recovers_only_its_own_incomplete_commit() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join(INIT_INTENT);
        let mut observed = TopicPartitionList::new();
        observed.add_partition("data", 0);
        observed.add_partition("replay", 0);
        let mut target = observed.clone();
        target.set_partition_offset("data", 0, Offset::Offset(9))?;
        target.set_partition_offset("replay", 0, Offset::Offset(0))?;
        assert!(initial_commit(&path, [1; 32], &target, &target).is_err());
        assert!(!path.exists());
        assert_eq!(
            initial_commit(&path, [1; 32], &target, &observed)?.count(),
            2
        );
        // Only one partition reached Kafka before losing the response.
        observed.set_partition_offset("data", 0, Offset::Offset(9))?;
        let pending = initial_commit(&path, [1; 32], &target, &observed)?;
        assert_eq!(pending.count(), 1);
        assert!(pending.find_partition("replay", 0).is_some());
        assert_eq!(initial_commit(&path, [1; 32], &target, &target)?.count(), 0);
        assert!(initial_commit(&path, [2; 32], &target, &observed).is_err());
        observed.set_partition_offset("data", 0, Offset::Offset(10))?;
        assert!(initial_commit(&path, [1; 32], &target, &observed).is_err());
        target.set_partition_offset("data", 0, Offset::Offset(10))?;
        assert!(initial_commit(&path, [1; 32], &target, &observed).is_err());
        std::fs::write(&path, b"torn")?;
        assert!(initial_commit(&path, [1; 32], &target, &observed).is_err());
        Ok(())
    }

    #[test]
    fn offsets_init_requires_new_positions_and_starts_at_low_watermark() -> Result<()> {
        let empty = select_start(Offset::Invalid, None, (0, 0), true, true)?;
        assert_eq!((empty.offset, empty.safe, empty.generation), (0, 0, 1));
        let retained = select_start(Offset::Invalid, None, (17, 40), true, true)?;
        assert_eq!(retained.offset, 17);
        assert!(select_start(Offset::Offset(0), None, (0, 0), true, true).is_err());
        assert!(select_start(Offset::Invalid, Some((1, 0, 0)), (0, 0), true, true).is_err());
        assert!(select_start(Offset::Invalid, None, (-1, -1), true, true).is_err());
        Ok(())
    }

    #[test]
    fn offsets_restart_requires_an_in_range_broker_position() -> Result<()> {
        for n in [12, 16, 20] {
            let start = select_start(Offset::Offset(n), None, (12, 20), false, true)?;
            assert_eq!((start.offset, start.safe, start.generation), (n, n, 1));
        }
        for broker in [
            Offset::Offset(11),
            Offset::Offset(21),
            Offset::Invalid,
            Offset::Beginning,
        ] {
            assert!(select_start(broker, None, (12, 20), false, true).is_err());
        }
        Ok(())
    }

    #[test]
    fn offsets_reopen_preserves_the_local_fence_and_checks_uncertain_commits() -> Result<()> {
        let old = Some((4, 17, 12));
        for n in [12, 17] {
            let start = select_start(Offset::Offset(n), old, (0, 20), false, true)?;
            assert_eq!((start.offset, start.safe, start.generation), (n, 17, 5));
        }
        for broker in [Offset::Invalid, Offset::Offset(11), Offset::Offset(18)] {
            assert!(select_start(broker, old, (0, 20), false, true).is_err());
        }
        assert!(select_start(Offset::Offset(12), old, (0, 16), false, true).is_err());
        Ok(())
    }

    #[test]
    fn persistent_journal_still_requires_known_positions_after_init() -> Result<()> {
        let broker = Offset::Offset(6);
        assert_eq!(select_start(broker, None, (0, 8), true, false)?.offset, 6);
        assert!(select_start(broker, None, (0, 8), false, false).is_err());
        let old = Some((2, 6, 6));
        let start = select_start(Offset::Invalid, old, (0, 8), false, false)?;
        assert_eq!((start.offset, start.generation), (6, 3));
        Ok(())
    }

    #[test]
    fn bounded_poll_for_large_and_tiny_records() {
        let budget = 16 * 1024 * 1024;
        assert_eq!(poll_limit(false, 4, 786432, budget, 64), 32);
        assert_eq!(poll_limit(true, 1, 786432, budget, 64), 1);
        assert_eq!(poll_limit(true, 4, 786432, budget, 64), 64);
        assert!(fits_next(2, 4, 6));
        assert!(!fits_next(2, 4, 5));
        assert!(!fits_next(1, usize::MAX, budget));
        assert_eq!(poll_limit(true, 8, 32 * 1024 * 1024, budget, 256), 1);
        assert_eq!(poll_limit(true, 8, 1024, budget, 256), 256);
    }
    #[test]
    fn commit_batch_is_bounded() {
        let mut batch = CommitBatch::default();
        for _ in 0..63 {
            assert!(!batch.due(true));
        }
        assert!(!batch.due(false));
        assert!(batch.due(true));
        let mut batch = CommitBatch {
            first: Some(std::time::Instant::now() - Duration::from_secs(1)),
            count: 1,
        };
        assert!(batch.due(false));
    }
    #[test]
    fn r4_06_sparse_offsets_never_commit_past_an_open_file() -> Result<()> {
        // Prefix sees only accepted events. The assembly tests independently
        // require full chunk coverage before an End can be accepted.
        let manifest = Manifest {
            name: "sample.bin".into(),
            size: 1,
            sha256: [7; 32],
            business_id: None,
        };
        let complete = Body::Inline {
            manifest: manifest.clone(),
            data: vec![1],
        };
        let end = Body::End {
            part_count: 1,
            sha256: manifest.sha256,
        };
        let begin = Body::Begin {
            manifest,
            chunk_bytes: 1,
            part_count: 1,
        };
        let mut prefix = Prefix::default();
        let mut safe = prefix.update([1; 16], 40, &complete)?;
        assert_eq!(safe, Some(41));
        // No Kafka record at 41. Retain the previous pending prefix at 42.
        safe = prefix.update([2; 16], 42, &begin)?.or(safe);
        assert_eq!(safe, Some(41));
        safe = prefix.update([2; 16], 43, &end)?.or(safe);
        assert_eq!(safe, Some(44));
        Ok(())
    }

    #[test]
    fn no_commit_over_gap() -> Result<()> {
        let mut p = Prefix::default();
        let m = Manifest {
            name: "a".into(),
            size: 1,
            sha256: [0; 32],
            business_id: None,
        };
        let begin = Body::Begin {
            manifest: m.clone(),
            chunk_bytes: 1,
            part_count: 1,
        };
        let end = Body::End {
            part_count: 1,
            sha256: m.sha256,
        };
        let claim = Body::Claim {
            manifest: m,
            profile: "p".into(),
            object_key: "key".into(),
            version_id: "v".into(),
        };
        assert_eq!(p.update([1; 16], 40, &begin)?, None);
        assert!(p.update([1; 16], 41, &claim).is_err());
        assert!(p.update([2; 16], 41, &end).is_err());
        assert_eq!(p.update([2; 16], 42, &claim)?, None);
        // Only a duplicate proven by the receiver can reach this point.
        assert_eq!(p.update([2; 16], 43, &begin)?, None);
        assert!(p.update([1; 16], 44, &end).is_err());
        assert!(p.update([3; 16], 44, &begin).is_err());
        assert_eq!(p.update([2; 16], 44, &begin)?, None);
        assert_eq!(p.update([2; 16], 45, &end)?, None);
        assert_eq!(p.update([1; 16], 46, &begin)?, None);
        assert_eq!(p.update([1; 16], 47, &end)?, Some(48));
        Ok(())
    }
}
