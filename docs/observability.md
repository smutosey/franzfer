# Franzfer · route observability

JVM source references use file names and line numbers from the [separate client archive](legacy-analysis.md).

[Code](../crates/franzfer-agent/src/observe/mod.rs) · [Counters and HTTP](../crates/franzfer-agent/src/telemetry.rs) · [OTLP Export](../crates/franzfer-agent/src/observe/export.rs) · [Grafana Panel](../deploy/monitoring/franzfer.json) · [Prometheus Rules](../deploy/monitoring/franzfer.rules.yml)

## Configuration of one process

[Check with OpenTelemetry Collector, Prometheus and Grafana](validation/sidecar.md#monitoring)

Set `monitor` at the top level of a specific route before the first table. Add an observability section after all other keys. Ports and identifiers for multiple processes in one Pod must differ.

```toml
monitor = "127.0.0.1:9080"

[observability]
instance = "gateway-1"
log_format = "json"
histograms = true
otlp = "127.0.0.1:4318"
sample_per_mille = 100
```

- By default, `instance` is taken from `storage_id`. Use a stable logical identifier from 1 to 63 characters long, starting with a lowercase Latin letter. Digits, hyphen, and underscore are also allowed. Do not include the file name, user name, or other sensitive information.
- `monitor` and `otlp` are disabled until the corresponding address is specified. Both addresses accept only loopback. Specify the address of the local agent. For Kubernetes, query HTTP from the same Pod. Do not expose the port on all interfaces. The `otlp` address is specified without a scheme or path.
- `log_format` accepts `text` (default) and `json`. Publication and delivery messages go to stdout. Session, coordinator, archive, S3, refetch, and error events go to stderr. Native messages from third-party libraries and diagnostic benchmark mode may have their own format.
- `sample_per_mille` from 0 to 1000, default 1000 when OTLP is enabled. For 100 approximately 10% of identifiers are selected. Set a single value at the sender and receiver. Selection depends on the first two bytes of the identifier. A repeat with the same identifier remains in the same sample. A value of 0 disables event transmission.
- `histograms = true` enables histograms in the running monitor. Disabling preserves call counts and time sums. `observability` settings do not alter the route printout.

## Grafana map

Import [franzfer.json](../deploy/monitoring/franzfer.json) and select the Prometheus source. The first [Node Graph](https://grafana.com/docs/grafana/latest/visualizations/panels-visualizations/visualizations/node-graph/) panel returns a table of ready edges with fields `id`, `source`, `target` and an estimated file count over five minutes. Each edge must still appear in the current `franzfer_edge_info` sample. This prevents a retired node's counter from keeping a link visible after a replacement starts at the same address. An idle edge or one with a single sample shows zero. The sender counts publications independently of the number of subscribers. Each subscriber counts its own file installations.

```text
dc1/packages/producer/gateway/gateway-1
     └── dc1/franzfer.v1.data.packages
            ├── dc1/packages/consumer/archive/archive-1
            └── dc1/packages/consumer/crypto/crypto-1
```

The `group` label specifies the receipt reading group for the producer and the data reading group for the consumer. For each role, `topic` denotes the primary data topic. The labels `cluster`, `route`, `sender`, `recipient`, `role`, `node`, `backend`, and `mode` describe logical relationships. The Prometheus `job` and `instance` labels must uniquely identify an endpoint. A collector with a shared sending point must maintain a separate `instance` for each address. We recommend using the job name `franzfer` for rules.

Panel 2 lists subscriptions advertised by a sender through `franzfer_expected_subscription_info` that lack a ready receiver. The sender exports up to 128 recipients and reports the rest in `franzfer_subscriptions_omitted`. If the sender disappears, check target health separately. The [missing recipient alert](../deploy/monitoring/franzfer.rules.yml) waits five minutes.

Panel 3 keeps route and group labels for both ready and unready processes. Give each concurrent instance a distinct `observability.instance` to distinguish nodes. A restart with the same logical identity keeps the same edge ID. Process readiness alone cannot establish Kafka partition ownership. Do not start a second owner of a manually assigned partition to test the map.

Panel 5 shows lag in records by cluster, route, group and node. Check the [statistics timestamp](#kafka-statistics) before interpreting lag. Unknown lag is reported as NaN. Use the [offline handoff test](../deploy/monitoring/README.md#check-a-route-handoff) to reproduce an outage, replacement and recovery.

### On-duty questions

**Which subscribers are ready and what is their five-minute delivery rate?**

```promql
sum by (cluster, route, recipient, node) (
  ((rate(franzfer_edge_files_total{role="consumer"}[5m]) and franzfer_edge_info)
    or 0 * franzfer_edge_info{role="consumer"})
  and on(job, instance) (franzfer_ready == 1)
)
```

**Which processes are waiting for the coordinator?**

```promql
(franzfer_coordinator_waiting == 1)
  * on(job, instance) group_left(cluster, route, role, node) franzfer_route_info
```

**How long does file synchronization on p95 take?**

```promql
histogram_quantile(0.95,
  sum by(job, instance, le) (
    rate(franzfer_phase_duration_seconds_bucket{phase="assembly_sync"}[5m])
  )
)
```

This is the operation time within the process. For end-to-end time, compare independent measurements from sender and receiver. In [panel](../deploy/monitoring/franzfer.json) there are separate graphs for p50, p95, and p99.

## Metrics and JVM correspondence

Source verification for [R6.9](../plan/release.md#r6-9). The table omits prefixes Micrometer JVM (`AppMetricsImpl.kt`) `kafka_client_` and [Prometheus Franzfer](../crates/franzfer-agent/src/telemetry.rs#L102) `franzfer_`. In JVM, common names `coroutines_*` and `files_failed` also have the role prefix `producer_` or `consumer_`. OTLP events and log lines are listed separately.

| JVM metric or JVM log entry | What to check in Franzfer | Coverage and gaps |
|---|---|---|
| `build_info`, `producer_info`, `consumer_info` | [`build_info`, `route_info`, `edge_info`, `expected_subscription_info`](../crates/franzfer-agent/src/observe/mod.rs) | Version, role, instance, and relationships are visible. Paths, mask, and schedule in tags are not included. |
| `producer_files_in_queue`, traversal and readiness of file (`FileSendingServiceImpl.kt#L63`) | [`backlog_files`, `backlog_nonempty_seconds`](../crates/franzfer-agent/src/send.rs), phase `sender_capture` | Only known jobs and non-empty queue time. No age of the oldest file and file-by-file log filtering. |
| `producer_files_sent`, result of sending and removal (`FileSendingServiceImpl.kt#L173`) | [`published_total`, `published_bytes_total`](../crates/franzfer-agent/src/send.rs), log `published` | Publications, including duplicates. There is no separate event for source cleanup. |
| Getting a part, writing to tmp and checking the size (`FileReceivingServiceImpl.kt#L43`) | [OTLP](../crates/franzfer-agent/src/observe/mod.rs#L328) `begin`, `first_chunk`, `end`, phases `assembly_write`, `assembly_sync`, `assembly_hash` | For a composite file, only the first part is visible in the trace. There is no per-segment log. |
| `consumer_files_received`, delivery (`FileReceivingServiceImpl.kt#L127`) and archiving (`FileServiceImpl.kt#L99`) | [`delivered_total`, `delivered_bytes_total`, log events `archive_copy`, `delivered`, `archived`](../crates/franzfer-agent/src/receive.rs#L277) | Copying, delivery and recording the archive are separate events. The receiving application tracks its own processing. |
| `coroutines_active`, `coroutines_duration`, `coroutines_completed` | [`phase_active`, `phase_duration_seconds`, `phase_calls_total`](../crates/franzfer-agent/src/telemetry.rs#L102) | Operations are measured by phase. One file generates multiple calls, including failed ones. |
| `coroutines_failed`, `files_failed`, copy error (`FileReceivingServiceImpl.kt#L140`) | [`file_errors_total`, log event `file_failed`](../crates/franzfer-agent/src/observe/files.rs), [`session_errors_total`, `restarts_total`, log events `paused`, `recovered`](../crates/franzfer-agent/src/observe/mod.rs#L380) | Operation errors belong to a transfer. Pauses and retry delays apply to the entire session. |
| Start of commit (`FileReceivingServiceImpl.kt#L153`) | Phase `kafka_commit`, [logs `coordinator_wait`, `coordinator_wait_ended`](../crates/franzfer-agent/src/kafka/coordinator.rs) | Coordinator expectations are visible. Completion of waiting does not prove success of commit for a specific file. |

### How to distinguish a link, download, delivery, and archive

[Operation counters](../crates/franzfer-agent/src/observe/files.rs) have a fixed label `operation`. For six operations `franzfer_file_operations_total` counts successful completions, `franzfer_file_operation_bytes_total` sums the logical size of successfully processed files, `franzfer_file_operation_seconds_total` sums the duration of all completed attempts, including errors. The sizes of different operations of the same file cannot be added together to calculate network traffic.

| Event and value `operation` | What ended |
|---|---|
| [`s3_upload`](../crates/franzfer-agent/src/send.rs) | The sender received a confirmed version of the object. The call covers multipart and version validation after response loss. Publication of the link to Kafka occurs separately. |
| [`s3_confirm`](../crates/franzfer-agent/src/send.rs) | Sender re-verified the already bound version. A new download was not required. |
| [`s3_download`](../crates/franzfer-agent/src/receive.rs#L616) | The receiver downloaded and verified the content. A retry claim may end in deduplication without downloading. |
| [`sender_archived`](../crates/franzfer-agent/src/send.rs) | A copy in `sender_archive_dir` was created or verified before publication. Reverification during recovery is considered a separate operation. |
| [`archive_copy`](../crates/franzfer-agent/src/receive.rs#L284) | An independent copy of `archive_dir` is prepared or verified before delivery. After that, an installation error in exchange may still occur. |
| [`archived`](../crates/franzfer-agent/src/receive.rs#L330) | After delivery or upon recovery, archive fixation has ended. For the previous mode `archive_local`, this operation [includes copying](../crates/franzfer-agent/src/receive.rs#L63). |

Successful operations write to the log `bytes` and `duration_us`. In OTLP, the total operation duration is transmitted according to the process's monotonic clock. Internal retries of the AWS SDK and individual parts of the object do not receive their own spans.

On error, `franzfer_file_errors_total` increases. Besides the six operations mentioned above, the counter includes `snapshot`, `publish`, `assemble`, `output_prepare`, and `output_install`. The `file_failed` event contains the transfer ID, operation, secure category, and action. In OTLP, the operation receives the status ERROR. Retries are counted separately. Errors before identifier assignment, general group commit failures, and other session errors cannot be attributed to a specific file. In offsets mode, `unmatched_receipt` and `franzfer_unmatched_receipts_total` show receipts for which, after restart, the sender cannot find the local publication.

**On which routes did the number of errors increase over five minutes?**

```promql
sum by (cluster, route, role, node, operation) (
  increase(franzfer_file_errors_total[5m])
    * on(job, instance) group_left(cluster, route, role, node) franzfer_route_info
) > 0
```

For [refetch](../crates/franzfer-agent/src/refetch.rs) a separate process uses the logging and OTLP settings of the selected receiver. The path to the saved file remains in stdout. In stderr look for `refetch` or `file_failed` with `operation=refetch` and the same identifier. When running through S3, a time-ordered operation `s3_download` is visible. The command does not occupy the monitoring port and does not modify the running receiver's counters. Errors from argument validation before entering the command are not included in this trace.

### Kafka statistics

- `franzfer_fetch_queue_records` — messages in librdkafka queues. `franzfer_consumer_lag_records` — sum of [consumer_lag](https://github.com/confluentinc/librdkafka/blob/v2.16.0/STATISTICS.md) per assigned partitions. NaN means absence of a valid value for at least one partition. The reader publishes statistics every 5 s. Verify the freshness of `franzfer_kafka_stats_timestamp_seconds`, especially during long filesystem blocking periods.
- `franzfer_last_progress_timestamp_seconds` — last timestamp of publication, delivery, or receipt. Zero until first event. `franzfer_deduplicated_total` — number of deduplication checks. `franzfer_receipt_records_total` counts processed receipt records across all stages. A record is counted again on re-read.
- `franzfer_claim_records_total` counts claimed S3 links. For actual storage calls use `franzfer_phase_calls_total` with phases `s3_get`, `s3_put`, `s3_head`. Link publication and storage API calls are measured separately.
- `franzfer_coordinator_waiting` and `franzfer_coordinator_waits_total` reflect waits for OffsetFetch and long synchronous OffsetCommit. `franzfer_wire_value_bytes_total` counts encoded values before TLS. [Phases and disk reserve](../deploy/monitoring/README.md).

## Memory and history cleanup

[Memory metrics](../crates/franzfer-agent/src/memory.rs) shows the number of release attempts during a `franzfer_memory_releases_total` stall. Metric `franzfer_sqlite_memory_bytes` is published for SQLite, Fjall, and offsets. In Valkey mode, [metrics collector](../crates/franzfer-agent/src/telemetry.rs) bypasses SQLite access. On Linux, `franzfer_process_anonymous_bytes`, `franzfer_process_resident_bytes`, and `franzfer_process_threads` are additionally available. SQLite memory is included in process memory. The sum of RSS across multiple processes double-counts shared pages. Compare RssAnon after equal series and stalls with [diagnostic run](validation/memory.md).

For [storage policy](state-backends.md) [counter](../crates/franzfer-agent/src/history.rs) `franzfer_retired_transfers_total` shows the number of transfers removed from the active set. It does not measure key expiration on the server. An increase in `franzfer_history_errors_total` requires checking logs, connecting to Valkey, access rights, and available memory.

## Events, logs and traces

Transfers with the same `transfer_id` share a common 32-character `trace_id`. These identifiers do not appear in metrics. [OTLP/HTTP JSON](https://opentelemetry.io/docs/specs/otlp/) is sent to `/v1/traces`. Resources include service, version, logical node, and route. Point events use process observation time. Events from separate processes are linked only by a common identifier. The protocol contains no parent `traceparent`. Network duration cannot be calculated from the difference of node wall-clock times without checking synchronization.

Delivery points — `published`, `inline`, or `begin`, `first_chunk`, `end`, for S3 — `claim`, as well as `delivered`, `receipt` with stage and recipient. There are separate `replay` and `duplicate`. For files of any size, only the first part receives a chunk event. Receipt events may follow delivery due to the order of result commit.

[Exporter](../crates/franzfer-agent/src/observe/export.rs) holds a queue of up to 256 events and sends up to 32 events per request with an overall timeout of 2 seconds. Upon overflow, HTTP error, or partial failure, `franzfer_spans_dropped_total` grows. At the end of a normal startup, including `--once` and `refetch`, the process with OTLP enabled provides queues of up to 2 seconds to complete. In case of losses during operation or timeout, it logs `trace_export_loss` with the number of known losses and a flag `drained`. Retries are not performed. Check `franzfer_spans_exported_total` and the local collector's logs.

Examples of events in JSON. Time and identifiers are synthetic.

```json
{"time_unix_ms":1800000000000,"level":"info","event":"delivered","route":"packages","cluster":"dc1","role":"consumer","node":"archive-1","sender":"gateway","recipient":"archive","trace_id":"aabbccddaabbccddaabbccddaabbccdd","transfer_id":"aabbccddaabbccddaabbccddaabbccdd","fields":{"bytes":1048576}}
{"time_unix_ms":1800000001000,"level":"warn","event":"coordinator_wait","route":"packages","cluster":"dc1","role":"consumer","node":"archive-1","sender":"gateway","recipient":"archive","trace_id":null,"transfer_id":null,"fields":{"operation":"offset_fetch","elapsed_ms":500,"partitions":2,"action":"check_coordinator_and_storage_latency"}}
{"time_unix_ms":1800000005000,"level":"info","event":"coordinator_wait_ended","route":"packages","cluster":"dc1","role":"consumer","node":"archive-1","sender":"gateway","recipient":"archive","trace_id":null,"transfer_id":null,"fields":{"operation":"offset_fetch"}}
```

In Grafana Explore, select Loki and apply a filter similar to `{job="franzfer"} | json | route="packages" | event="delivered"`. To switch to Tempo, configure [Derived fields in Loki](https://grafana.com/docs/grafana/latest/datasources/loki/configure/) with the regular expression `"trace_id":"([0-9a-f]{32})"`, the field TraceID, and an internal reference to the Tempo source. For reverse lookup, specify the obtained trace_id in the Loki filter. Do not create an indexed label from trace_id. Coordinator events pertain to the entire session. Match them by node, route, and timestamp.

### Reaction to notifications

1. If the endpoint stops responding, verify that the process is alive, that the loopback agent is accessible, and that there are no port conflicts. When a target disappears from service discovery, `up == 0` alone is insufficient. Independently monitor the expected list of routes.
2. If no subscriber is present, match the cluster, route, sender, receiver, and group at both ends. Check `/ready`, disk space, ACL, and last progress time.
3. While waiting for commit, check Kafka disk latency and coordinator status. Do not manually adjust group offset before verifying session, journal, and received files. Completion of waiting does not confirm successful commit.
4. When `paused` see the safe category, pause, and recommended action. Duplicate messages from the same category are suppressed and accounted for in `franzfer_logs_suppressed_total`. When `recovered` check the increase in delivery and receipt counters.
5. If the OTLP loss counter grows, check the local address, collector limits, and reduce sample_per_mille. Upon delivery stoppage, first verify the data, disk, and Kafka. Export operates independently of file processing.

[Rules](../deploy/monitoring/franzfer.rules.yml) — example for local configuration. Tune time thresholds according to file sizes and service periods. Import into a specific Grafana, alert verification on the target Prometheus, load costs, and multi-node acceptance should be recorded separately in [R6.9](../plan/release.md#r6-9).

## Stop upon unavailable Kafka coordinator

The event `commit_unconfirmed_on_stop` means that during the stop of a normal `run` with SQLite FULL synchronous commit, the commit returns `WaitingForCoordinator`. The local confirmation marker remains unchanged. On the next run, the agent [syncs its position with the broker](../crates/franzfer-agent/src/kafka.rs) and [sends pending receipts](../crates/franzfer-agent/src/main.rs). The event `coordinator_wait_ended` means the wait has ended. Delivery success is verified by position and receipts. [Tests with connection loss](validation/kafka-recovery.md).
