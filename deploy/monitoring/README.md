# Franzfer performance diagnostics

[API Grafana panel check and Prometheus query execution](../../docs/validation/sidecar.md#monitoring)

To verify alerts, run `promtool test rules deploy/monitoring/alerts.test.yml`. [Two synthetic scenarios](alerts.test.yml) check all seven rules, including detection of a specific unreachable subscriber and alert cancellation after recovery.

## Set the alert windows

The [development rules](franzfer.rules.yml) use the following windows. Before deployment, compare them with the agreed startup, retry, retention and recovery limits in the [D0 profile](../../plan/start.md#d0-2). Include the scrape and evaluation intervals in the notification budget.

| Condition | When to investigate | First check |
|---|---|---|
| Target down or route unready | 2 minutes continuously | Check scrape access, then `/live`, `/ready` and panel 9. |
| Expected recipient absent | 5 minutes without any ready member matching the subscription | Match cluster, route, sender, recipient, topic and group in panel 2. |
| Coordinator wait | 1 minute continuously | Check broker reachability and offset fetch or commit events. |
| Stalled route | Positive lag or backlog with progress older than 300 seconds, sustained for another 5 minutes | Inspect statistics freshness and active phases. Unknown lag alone cannot trigger this alert. |
| Dropped spans or truncated topology | No additional delay. Span drops use a five-minute increase. | Check collector health and the number of omitted subscriptions. |

## Check a route handoff

Run these commands from the repository root in a UTF-8 shell with Python 3.9+ and promtool. The [test generator](../../tests/acceptance/monitoring.py) reads the actual PromQL targets from [dashboard panels 1, 2, 3, 5, 9 and 16](franzfer.json). The generated JSON is also valid YAML. This check runs offline.

```sh
python -B tests/acceptance/monitoring.py --handoff > handoff.test.yml
promtool test rules handoff.test.yml
```

The test uses one-minute samples for two senders, two topics and three subscriptions. It covers both an address reused by a new process and a standby at another address.

| Minute | Expected result for route `p`, recipient `archive` |
|---|---|
| 0–1 | The idle edge starts at zero. Two deliveries change only that edge. |
| 2 | No instance is ready. The edge disappears, the subscription shows as missing and unknown lag must not read as zero. |
| 3 | The new node at the first address replaces the old edge within the five-minute counter window. Its group has seven records of lag. |
| 4–5 | The standby becomes ready. Its lag starts at three records. The test requires an explicit zero for the same ready node at minute five. |

Panel 9 also tracks the sender on route `p`. At minute one it has 8,192 bytes above the disk reserve and zero bytes left in its spool quota. At minute two the quota has 4,096 bytes left. At minute three the sample is unknown and must disappear from a query for zero headroom. Panel 16 checks that only producers configured to consume receipts appear in the receipt count.

The [snapshot check](../../docs/validation/sidecar.md#monitoring) also runs these cases before importing the dashboard through the Grafana API. It checks the three subscriptions in the [sidecar fixture](../../tests/acceptance/sidecar.py) against both producer advertisements and ready receivers. Both producers must report zero omitted subscriptions and panel 2 must return no missing recipients. The report records the number of matches in `verified_subscriptions`. Snapshot replay checks the saved queries. The synthetic time series exercise changes between scrapes. Neither test establishes Kafka partition ownership, verifies visual rendering or sends notifications.

## Diagnostics

[Route observability, logs and OTLP](../../docs/observability.md) · [Grafana panel](franzfer.json) · [Prometheus alerts](franzfer.rules.yml)

Detailed measurements are available in [Kafka comparison](../../benchmarks/trace.md). Use sender_claim, sender_capture, sender_hash, sender_plan, sender_publish, and sender_published to analyze the sender. source_sync and capture_dirs clarify capture cost. capture_dirs also appears during other file operations. chunk_ack and buffer_wait measure chunk acknowledgment and reader buffer wait respectively. session_step covers scanning or sending step. Check separately record_receipts, position, and kafka_commit. On the receiver, wave_prepare and wave_publish measure group processing, receipts_out covers receipt delivery. Streamed large file assembly may occur outside of a group.

For one-time diagnostics on Linux, setting the FRANZFER_BENCH_TRACE=1 variable enables recording intervals into a new phases.trace file in the current working directory. Each role must have its own private directory. A subsequent run with an existing file will return an error. This is a brief measurement mode without rotation. It must not be left enabled in a system service. The buffer is flushed upon status request. For continuous operation, [OTLP event export](../../docs/observability.md) is available. Receipt is described in [R6.9](../../plan/release.md#r6-9).

The top-level parameter `monitor = "127.0.0.1:9080"` enables HTTP on loopback. Each role has its own port. [Handlers](../../crates/franzfer-agent/src/telemetry.rs) perform atomic counter reading; connection to SQLite is not required for each request. Public access and HTTP management commands are not provided.

| Metric | How to read |
|---|---|
| franzfer_ready | 1 with a ready route, recent progress, and positive free space reserve |
| franzfer_disk_headroom_bytes | Free on the state file system exceeds reserve_free_bytes, minimum 0, NaN on measurement error. Polling interval 5 s. Spool quota is checked separately. |
| franzfer_spool_headroom_bytes | Remaining configured quota at the last [capacity check](../../crates/franzfer-agent/src/fs.rs), before the requested allocation. Minimum 0. Unknown (`NaN`) until sampled, on error or after 30 s without a check. Idle routes may have no recent sample. |
| franzfer_spool_sample_timestamp_seconds | Unix time of the last quota check in seconds. Zero before a check or if it failed. Scrapes reuse this sample without rescanning directories. |
| franzfer_consumer_lag_records, franzfer_fetch_queue_records | Consumer lag and queued records. Both are `NaN` without Kafka statistics in the past 15 s. Incomplete partition lag also yields `NaN` for lag. |
| franzfer_kafka_stats_timestamp_seconds | Unix time of the most recent Kafka statistics sample in seconds. Zero until sampled. |
| franzfer_published_total, franzfer_delivered_total | Number of publications, including address duplicates, and successful deliveries respectively |
| franzfer_records_in_total, franzfer_bytes_out_total | Records received, bytes delivered |
| franzfer_restarts_total | How many times did the route cycle resume operation after an error |
| franzfer_phase_calls_total | Number of measured calls for the phase stage |
| franzfer_phase_seconds_total | Accumulated seconds inside calls for the phase |
| franzfer_phase_active | Calls currently executing by phase, when histograms are enabled |
| franzfer_phase_duration_seconds | Histogram of elapsed seconds per call by phase. Bucket series add the upper bound `le`. |

The [phase names](../../crates/franzfer-agent/src/telemetry.rs) are fixed. Compare `ready`, `ready_intent`, `install`, `directory_sync` and `delivered` to locate slow local operations. A phase histogram measures the call itself. Use a correlated transfer trace for elapsed time across stages. journal includes queue, SQL execution, and synchronization. kafka_produce accounts for partition placement in queue and delivery waiting, kafka_commit considers prefix acknowledgment, kafka_poll includes record waiting. object covers storage operations. assembly_sync and assembly_hash reflect synchronization of the assembled Kafka file and its hash verification. output_copy, output_sync, and output_hash are part of output_prepare. Local archiving preparation includes operations on both copies. Do not sum nested intervals.

Example PromQL for the average call duration in milliseconds over five minutes given call presence

```promql
1000 * rate(franzfer_phase_seconds_total[5m])
/ rate(franzfer_phase_calls_total[5m])
```

Monitor changes in franzfer_restarts_total and drops in franzfer_ready. When disk space is zero, check storage space and retention policy. When NaN, verify access to it. These metrics do not indicate time until Kafka retention or S3 lifecycle expiration. Alerts for such conditions require actual storage parameters. The measured time here cannot be substituted with sender-to-receiver delay. An example of external measurement is provided in [study](../../benchmarks/performance.md).
