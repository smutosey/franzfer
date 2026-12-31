# Kafka and S3 with different approaches to state preservation

## Recommendation for Kafka

For durable file transfer in this test environment, use [profile G](../deploy/examples/kafka-g.toml) with SQLite WAL FULL. In [two back-to-back rounds](kafka-bulk.md), the time to sync 1000 × 1 MiB decreased from median 98.504 s to 82.670 s (−16.07%). At the same time, the median CPU of two clients increased from 14.44 to 15.30 s. The median peak RSS of the receiver is 69.46 MiB versus 137.54 MiB for H. The speeds of G and H swapped places between rounds. Selecting G is important due to lower memory consumption and [recovery test](backend-validation.md) results.

On both clients, relative to the standard Kafka with SQLite FULL configuration, only `kafka_fetch_backoff_ms = 10` changes. It is applied at startup and does not alter the route identity. The global default remains 1000 ms. A filled queue may cause an earlier request to increase CPU usage. Two rounds are insufficient to transfer the result to another filesystem. On a separate run, the old client spent 52.694 s with early read errors. Stable superiority over JVM under this load has not been verified.

[Results, CPU, memory, stages](backend-results.md) · [Primary counters](evidence/backends.jsonl) · [Recalculation](runner/backend_report.py) · [Modes and limits](../docs/state-backends.md)

## How were they compared

[matched.py](runner/matched.py) launches clients sequentially on the existing smokec test environment. One partition and one receiver. Each run has a separate route and working volume. Two client containers get 2 CPU and 2048 MiB, swap 0, JVM heap 1024 MiB. Binary versions, configurations, cgroup settings, and metrics are collected in JSONL. Measurements of 1000 files were performed on one Rust build. A separate S3 check on 10 files was done on an earlier build. Remote TLS Valkey is not included in these measurements.

* A — [initial JVM](runner/legacy.md), B — Kafka, C — S3 Claim Check via RustFS. No Franzfer log configuration for JVM. In the basic Kafka round, the order is JVM, SQLite, offsets, Valkey AOF, Fjall, Valkey RAM. The S3 order is offsets, Valkey AOF, Fjall, Valkey RAM, SQLite.
* [Test corpus](runner/scenarios.py) has seed 41. Each measured file occupies 1048576 bytes. For Rust [are checked](runner/matched_worker.py), acknowledgments are made for each transfer, including one warm-up file. The interval from the first submission to the last successful SHA-256 verification is counted by [monitor](runner/legacy_observe.py). Acknowledgments and client completion may occur later. MiB/s = number of files / (elapsed_ns / 10⁹). Change to SQLite = 100 × (time / time SQLite of the same transport − 1).
* Strict success requires the absence of error events. [Monitor](../tests/acceptance/observer.py) re-reads modified files. In the [JVM sample](evidence/backend-jvm-events.json) upon benchf7356cc62d7ff431 run, 26 size or SHA-256 mismatches were observed for 21 unique filenames. Later, all 21 matched the reference. Another 3 changes after successful verification are classified as duplicate. The number of events does not equal the number of lost or reprocessed files. All 1000 passed at least one verification. Reasons for early reading are analyzed [separately](integrity.md).
* [Resource counters](runner/client_usage.py) are taken at observation boundaries after warm-up. CPU — difference of usage_usec / 10⁶, write and network — increments in bytes / 2²⁰, RSS — maximum process size during lifetime in KiB / 1024. CPU and write are summed over two roles. Broker, RustFS, observer, and Valkey are excluded from the sum. The Valkey server has its own limit of 2 CPU and 2048 MiB. Its two snapshots cover observer startup and warm-up. Peak refers to the entire instance lifetime. Sender and receiver share one server with different keys, connected via Unix socket. AOF always and RAM are checked on separate servers.
* The journal timers include nested operations. The sum of the times of parallel sync_all calls may exceed the transmission duration. Average call time = nanoseconds / number of calls / 10⁶. Do not sum nested stages and waiting periods from different threads. For JVM, internal timers in this run are absent. [JVM Profile](legacy-stages.md) was obtained in a different run.
* Comparison of modes is based on one run per combination. From this series, a stable engine ranking cannot be derived. In new modes [SQL projection remains in memory](../crates/franzfer-state/src/backend/mod.rs). In offsets, projection changes are not saved to disk, but file and directory synchronizations remain. In Valkey RAM, state persists until server data loss and survives a normal client restart. Both modes require explicit consent to lose history.

## Where did the multiple speedup in previous experiments come from?

In the Relations column, the JVM time / Kafka time ratio is shown. For repeated series, medians are divided. This differs from the median of pairwise ratios. In rows with one dimension, the output relates only to this run.

| Series and load | JVM, c | Kafka, no | Ratio |
|---|---:|---:|---:|
| [Same limits, 10 × 1 MiB](evidence/matched.md) | 3.270 | 0.636 | 5.14× |
| [Same limits, 1000 × 10 KiB](evidence/matched.md) | 25.079 | 8.332 | 3.01× |
| [The same files, groups 64/32](evidence/matched.jsonl) | 25.079 | 6.422 | 3.91× |
| [Single run, process_durability, 1000 × 10 KiB](grouped.md) | 25.085 | 1.681 | 14.92× |
| [Single run, process_durability, 1000 × 1 MiB](grouped.md) | 119.909 | 79.485 | 1.51× |
| [2 CPU and 2048 MiB, 1000 × 1 MiB, FULL](evidence/scaling.md) | 70.525 | 92.564 | 0.76× |

In [in the first three rounds](matched.md) there was 1 CPU and 640 MiB per role. At 1000 × 1 MiB, Kafka outperformed JVM in both completed pairs, and JVM stopped in the third pair due to memory. The median pairwise change was −8.79%. In [a separate series with resource counters](evidence/client-usage.md) at 1000 × 10 KiB, the result changed — 26.043 s with JVM and 51.055 s with Kafka. The reproducibility of acceleration depends on conditions.

In [rapid startup on small files](evidence/volatile-B-small-1k.json) 897 sender journal and 1297 receiver journal calls were preserved. In [test on 1 MiB](evidence/volatile-B-many.json) — 465 and 2018. Both runs used [SQLite NORMAL](../crates/franzfer-state/src/writer.rs) and [skipped synchronization](../crates/franzfer-agent/src/fs.rs). Receiver counters assembly_sync, output_sync, and directory_sync are zero. This gain cannot be transferred to offsets or deployments that require recovery after a host failure.

## Reproduction

Use [already running test environment](runner/README.md) and release from S3. For Valkey, a named volume matching the container name in the form `franzfer-bench-valkey-<suffix>` is required. The socket at the root of the volume is server.sock. Commands for one combination and series re-counting are saved.

```powershell
.local/lab-venv/Scripts/python.exe -B benchmarks/runner/matched.py --scenario many --load --resources --cpus 2 --memory-mib 2048 --backend sqlite --orders AB
.local/lab-venv/Scripts/python.exe -B benchmarks/runner/matched.py --scenario many --load --resources --cpus 2 --memory-mib 2048 --backend valkey --valkey-volume $aofVolume --orders B
python -X utf8 -B benchmarks/runner/backend_report.py
```

The variable `$aofVolume` must contain the name of an already running instance. For memory mode, specify `--backend valkey_ram` and the second volume. For all other values, `--backend fjall` or `--backend offsets`, the volume is not required. For S3, use `--orders C`. The report script also accepts a list of files results.jsonl. It checks profile completeness, binary versions, limits, volume, acknowledgments, and counters.
