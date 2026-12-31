# R8 · JVM operation and function parity

[Board](board.md) · [Manifest and Mapping Table](../docs/routes.md) · [Telemetry](release.md#r6-9)

Verify on the existing smokec setup. Modify only the test's temporary resources. For release, preserve build identifiers, test parameters, and original measurements. Passing Linux does not close the validation of the Windows service or Kubernetes.

| Task and responsible | Depends on | Delivery criterion |
|---|---|---|
| R8.1 · Profile and archive, archive_v2 | R7.4 | New receiver uses SQLite FULL and move on delivery. Old TOML opens the previous journal. Optional archive is verified before delivery. Check for name conflicts, retry after interruption, archive independence from deletion in exchange, and explicit error on failure to save |
| R8.2 · Group of instances, primary agent | R8.1 | Two sources and three subscribers, including fan-out. Separate directories and ports. Conflicts are rejected before startup. Verify command addressing, SIGTERM, restart on the same state, and failure of one process |
| R8.3 · Settings, network and main agent | R8.2 | Verify manifest, one old file, launch from environment, global and address settings. Foreign secrets from known configurations are not passed to child processes. Verify prohibition of auto commit, weak confirmations, incorrect names, and directory overlaps. |
| R8.4 · Sidecar, archive_v2 and the main agent | R8.1–3 | Independent application and sidecar with normal UID. Only exchange is available to the application. Verify SHA-256, probes, archive, restart, logs, and OTLP failure. Remove RssAnon, memory.current, threads, and FD. Verify Memcheck at init and during operation of all roles, preserve the report |
| R8.5 · Observability, observe_v2 | R8.2 | Compare JVM and Franzfer, measure connections before and during traffic. Link publication with delivery and receipt by ID. Verify path and secret hiding. Remaining checks are listed below |
| R8.6 · Receipt, primary agent | R8.4–5 | Repeat on target Windows SCM, systemd, and Pod with selected CSI. The application sees only exchange. Confirm readiness and shutdown on update, resilience to coordinator loss, unavailable disk, and Pod recovery. |
| R8.7 · Directories and schedules, archive_v2 | R8.3 | Work out archive date templates, sender copy, and retention policy. Independently verify schedules, regular expressions, recursion, filename matching across subdirectories, links, root exit restrictions, and Windows collisions. Provide examples for all options through the environment. |
| R8.8 · Long-term load, primary agent | R8.4 | Compare identical series after warm-up, measure memory growth per process, number of open descriptors and queues. Repeat connection loss and idle cycles, isolate SQLite memory, Kafka client, S3, and exporter memory. Investigate each memory growth and possible loss category. Log results separately from transmission time. |
| R8.9 · External Valkey, network and integration | R8.3 | For the standard profile, separate deduplication period and TTL of completed metadata. Remove disk copy of Valkey. Protect positions of unfinished and disputed transfers. Verify expiration on server with and without AOF, client restart, and offset history disablement |
| R8.10 · Direct access to Valkey, main agent and three executors | R8.9 | Remove SQLite from all Valkey operations. Verify reading of previous data, packet and position atomicity, version conflicts, TTL, mandatory stop on undefined writes, AOF and RAM. Verify peak SQLite memory allocations in a separate process |
| R8.11 · Comparison of five log modes and JVM | R8.10 | Compare the same set of 1,000 files of 1 MiB each on smokec. For Kafka and JVM, three rounds with order shuffling. For S3, one pass per storage. Save time to SHA-256, percentiles, early reads, CPU, RSS, traffic, and external Valkey usage. |
| R8.12 · Readiness of the pair after launch | Builds and data sets from [R8.11](../benchmarks/native-many.md) | In five paired rounds Kafka alternates the startup order of Franzfer and JVM. Measure the time from the signal of a pair's start to the verification of the size and SHA-256 of the first 1 MiB file. Separately measure the transmission of the second file, record early reads, and re-verify both files. |

## Results R8.5–12

* R8.5. [file metrics, archive metrics, refetch, S3, memory, and history](../docs/observability.md) added. In acceptance below remain comparison of expense documents and rejections of real network services.
* R8.7. [Bypassing subdirectories and filters](../docs/scanning.md) verified [on Windows and Linux](../benchmarks/evidence/r89-checks.json). Sender archive [added](../docs/archive.md). [Verified](../benchmarks/evidence/r87-sidecar.json) two write errors, absence of new messages in the Kafka section, and delivery to two receivers after fixing. [Rust checks](../benchmarks/evidence/r87-checks.json). Directories UTC by date of first READY, external storage order, and daily capture window verified. [Tests with name collisions and recovery](../benchmarks/evidence/k48f-checks.json).
* R8.8. [Check points](../docs/validation/memory.md) measure cache, memory usage, RSS, and session re-opening without PID change. A separate check for long-term S3 load and actual network disconnection is needed.
* R8.9. [key expiration](../benchmarks/evidence/r89-ttl.log) and [criteria for exclusion from the working set](../docs/state-backends.md) checks relate to completed Kafka transmissions. Removal of S3 objects and archive files is not included in this task.
* R8.10. [Direct HMGET reading, write with revision check and test environment validation](../docs/validation/valkey.md). Performance under long deduplication window and remote server remains a load testing subject.
* R8.11. [Five storages and JVM](../benchmarks/native-many.md). 23 sets were checked on one test environment, including S3, Valkey counters and early read results.
* R8.12. [Readiness of the pair after launch](../benchmarks/startup.md). Median time until first verified file was 202.02 ms for Franzfer and 5 629.11 ms for JVM. In three rounds JVM first read was incomplete. All 20 final checks passed. [Round data](../benchmarks/evidence/startup.jsonl).

## Reception of observability

1. Expand rules in Prometheus and import the panel into Grafana. Verify the map with two subscribers of the same topic under zero traffic, forced outage, and topic owner change. Compare time series, alerts, and instructions against the real Kafka state.
2. Close [differences with JVM](../docs/observability.md) in queue, archive, file error, refetch, and S3 operation metrics. Verify log-trace correlation on the current collector, queue overflow, shutdown, and partial export failure behavior.
3. Compare profiles with disabled histograms and exports, with metrics and with full traces on the same 1000 × 1 MiB dataset. Record time, CPU, RSS, network, and disk bytes, and number of lost events. Document sampling limits. Verify replay and recovery after coordinator loss according to [R6.9](release.md#r6-9).

## Release status

Actual results and remaining items are reflected on [the board](board.md). Deployment templates, YAML static validation, and local OTLP receiver do not confirm acceptance in the target cluster.
