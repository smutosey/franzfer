# Kafka settings in Franzfer

Both roles use both clients. For the sender `[producer]`, data or links to objects are published, and `[consumer]` reads receipts. For the receiver `[consumer]`, data is read, and `[producer]` sends receipts. Command [refetch](../crates/franzfer-agent/src/refetch.rs) creates a separate reading client with its own settings.

## Example

Add sections at the end [configuration file](../deploy/examples/franzfer.toml). Enclose them in quotes and keys with dots, and values. For numbers, use decimal notation without a sign or leading zeros.

```toml
[producer]
"client.id" = "gateway.files"
"linger.ms" = "2"
"compression.type" = "none"

[consumer]
"client.id" = "gateway.receipts"
"fetch.wait.max.ms" = "50"
"fetch.queue.backoff.ms" = "10"
"queued.max.messages.kbytes" = "16384"
```

In the manifest of several routes, for example use `[defaults.producer]` and `[instances.gateway.consumer]`. Environment variables override identical keys. To achieve such overriding, preserve the key writing from TOML, including the chosen alias.

```text
FRANZFER__PRODUCER__LINGER_MS=5
FRANZFER__CONSUMER__FETCH_WAIT_MAX_MS=100
FRANZFER__INSTANCES__GATEWAY__CONSUMER__FETCH_WAIT_MAX_MS=50
```

Run the configuration check with the command `franzfer --config franzfer.toml check-config`. It validates properties through a local library without contacting the broker. After modifying settings, restart the agent. Both sections are excluded from [configuration checksum](../crates/franzfer-agent/src/config.rs), so changing the storage binding due to them is unnecessary.

## Allowed properties

Ranges include boundaries. They are defined by [check Franzfer](../crates/franzfer-agent/src/kafka/options.rs). The meaning of properties is described in the [librdkafka 2.16.0 reference](https://raw.githubusercontent.com/confluentinc/librdkafka/v2.16.0/CONFIGURATION.md). The version is fixed in [Cargo.lock](../Cargo.lock).

| Section | Key | Allowed values |
|---|---|---|
| Both | `client.id` | 1–128 Latin ASCII letters, digits, dots, hyphens, or underscores |
| Both | `socket.keepalive.enable`, `socket.nagle.disable` | `true`, `false` |
| Both | `socket.send.buffer.bytes`, `socket.receive.buffer.bytes` | 0–100000000 bytes, zero leaves OS selection |
| producer | `linger.ms` | 0–1000 ms, default 0 |
| producer | `message.timeout.ms` | 1–900000 ms, greater than `linger.ms`, default 30000 |
| producer | `request.timeout.ms` | 1–900000 ms |
| producer | `max.in.flight.requests.per.connection` | 1–5 requests |
| producer | `batch.num.messages` | 1–1000000 records |
| producer | `batch.size` | 1–67108864 bytes |
| producer | `queue.buffering.max.messages` | 16–2147483647 records |
| producer | `queue.buffering.max.kbytes` | 16384–1048576 KiB, queue should hold `max_record_bytes` |
| producer | `compression.type` | `none` by default, `lz4`, `snappy`, `gzip`, `zstd` when supported in the build |
| consumer | `fetch.message.max.bytes` | 1024–67108864 bytes on partition |
| consumer | `fetch.queue.backoff.ms` | 1–1000 ms pause after queue filling |
| consumer | `queued.max.messages.kbytes` | 1–262144 KiB, by default 16384 |
| consumer | `queued.min.messages` | 1–10000000 records |
| consumer | `fetch.min.bytes` | 1–100000000 bytes, not exceeding the current `fetch.max.bytes` |
| consumer | `fetch.max.bytes` | 1000000–268435456 bytes per request |
| consumer | `fetch.wait.max.ms` | 0–5000 ms waiting on broker |

Increasing `batch.size` does not change the client and broker write limits. The read queue may exceed the specified volume by the size of the received batch. For implicit `fetch.max.bytes` [client](../crates/franzfer-agent/src/kafka/options.rs), the minimum of `message.max.bytes` is considered and `queued.max.messages.kbytes × 1024` is capped above 50 MiB. Explicit `fetch.max.bytes` must accommodate `message.max.bytes`. See [code in librdkafka](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_conf.c).

### Compatibility

Specify each setting only one way. Duplication of the primary name and alias, including through environment variables, is rejected.

| Primary name | Allowed alias | Previous top-level parameter |
|---|---|---|
| `linger.ms` | `queue.buffering.max.ms` | — |
| `message.timeout.ms` | `delivery.timeout.ms` | — |
| `max.in.flight.requests.per.connection` | `max.in.flight` | — |
| `compression.type` | `compression.codec` | — |
| `fetch.wait.max.ms` | `fetch.max.wait.ms` | — |
| `fetch.message.max.bytes` | `max.partition.fetch.bytes` | `kafka_fetch_partition_kib` in KiB, only for receiver |
| `fetch.queue.backoff.ms` | — | `kafka_fetch_backoff_ms` |
| `queued.max.messages.kbytes` | — | `kafka_prefetch_kib` |

In the absence of explicit parameters [standard profile](../crates/franzfer-agent/src/settings.rs), a pause of 10 ms is set and for the receiver 4160 KiB per partition (4160 × 1024 = 4259840 bytes). In the `legacy` profile, the pause is 1000 ms, and the volume per partition is selected by the library.

### Record size

Budget `max_record_bytes` relates to the encoded value of KFTP. Sender, receiver, and `refetch` use `message.max.bytes = max(1 000 000, max_record_bytes + 52)`. Of these 52 bytes, 16 are used for the key and up to 36 are used for record fields in Kafka v2 without additional headers. See [calculation and boundary tests](../crates/franzfer-agent/src/kafka/options.rs), [librdkafka 2.16 record format](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_proto.h#L529-L537). The limit remains unchanged for the standard profile. Broker and topic configurations should be checked separately. The `check-config` command works without connection.

### Protected parameters

Franzfer rejects all properties outside the table. [Connection](../crates/franzfer-agent/src/kafka.rs) uses addresses and certificates from the main configuration file. TLS cannot be overridden, plugins cannot be enabled, group or retry policy cannot be changed, idempotency and `acks=all` cannot be disabled, automatic recovery or position persistence cannot be enabled. [Coordinator failure handling](../crates/franzfer-agent/src/kafka/coordinator.rs) also retains its own timeouts.

## Partition assignment

By default, Franzfer assigns partitions explicitly. For the receiver with `mode = "kafka_only"`, SQLite FULL and one owner of the entire route has `kafka_group_assignment = true` or `FRANZFER__KAFKA_GROUP_ASSIGNMENT=true`. Enable when preparing a new route. The setting is part of the journal identity. Do not remove the journal or reset offsets to switch modes.

Eager roundrobin is used. The full set of data and replay partitions is expected. If assignment is incomplete, check group members, number of partitions, and events `assignment_waiting`, `assignment_ready`, metrics `franzfer_assigned_partitions` and `franzfer_assignment_epoch`. In `--once` mode, assignment waiting is limited to 30 seconds, excluding synchronous calls. Launch the backup process only after stopping the previous one, with its journal and volumes. [Test on broker](validation/kafka-recovery.md).

## Receipt confirmation

For Kafka-only receiver with SQLite, FULL `receipt_batch_files = 32` by default. Environment-based option — `FRANZFER__RECEIPT_BATCH_FILES=32`, manifest-based option — `FRANZFER__INSTANCES__RECEIVE_REPORTS__RECEIPT_BATCH_FILES=32`. Up to 1–128 files are allowed. This is the threshold for boundary group check; a wave ending may exceed it. Early transmission may occur during shutdown and normal stop. After one second of waiting, the next check will initiate transmission and in case of incomplete group.

One ACK fixation packet contains up to twice the number of events. The receipt queue is already in the journal. Retry on connection loss preserves the event ID. Configuration does not alter route identity or event delivery order. [Code](../crates/franzfer-agent/src/receive.rs) · [Measurements](../benchmarks/k48.md).

## Ordering and storage pressure

For one active original at a time, provision one data partition and use one sender, one receiver per destination and the following settings on the relevant routes.

```toml
partitions = 1
capture_batch_files = 1
capture_workers = 1
receive_workers = 1
```

This preserves the sender's claim order. Filesystem enumeration does not guarantee name or creation order. Independent retries use a separate topic. The [interruption exercise](validation/tasks/R3.7.md) checks that the next original waits for a pending multipart publication.

With multiple partitions, a Kafka-only SQLite FULL receiver can pause one partition when a new file does not fit. It retries the blocked offset while continuing to poll other partitions. See [the verified two-partition example](validation/tasks/R4.4.md). The route remains unready during a pause. The logs show `partition_paused` and `partition_resumed` with the affected partition and offset.
