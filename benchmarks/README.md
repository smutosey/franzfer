# Franzfer • comparison of Kafka, S3 Claim Check and original kafka-client

## Current Kafka comparison

The [release review](review-many.md) compares Franzfer with the JVM client on 1,000 files of 1 MiB. The [scenario definitions](runner/scenarios.py) are shared by both clients. Run these commands from the repository root with Python 3.11 or later. They read saved evidence and require neither Docker nor a Kafka SDK.

```sh
python -B benchmarks/runner/paired.py --report benchmarks/evidence/review-many.jsonl
python -B benchmarks/runner/matched_report.py --resources
python -B benchmarks/runner/compare.py --parallel benchmarks/evidence/serial-small-1k-B.json benchmarks/evidence/parallel-small-1k-B.json
```

The last two commands reproduce the earlier [resource](matched.md) and [concurrency](parallel.md) comparisons. Keep those series separate from release measurements. For a live run use the [lab instructions](runner/README.md#paired-kafka-release-review). Load scenarios require explicit `--load`. Use `smoke` for routine checks and reserve `small` (10,000 files) for occasional extended runs.

## Historical measurements

[K61 · Build verification and multipart experiment](k61.md)

**[Metrics for Franzfer and JVM reports](report-facts.md)** · [CSV with run measurements, CPU, and memory](evidence/report-facts.csv)

[R4.7 · Check speed and resources after Kafka changes](k47-review.md) · [Reestablish connection and SIGTERM](../docs/validation/kafka-recovery.md)

[Time to start JVM and Franzfer until the first verified file](startup.md)

[1 000 × 1 MiB after switching to direct Valkey](native-many.md) · [JVM, Kafka and S3, five log modes and resources](native-many-results.md)

[Kafka · retry 3 × 1 GiB](large-repeat.md) · [JVM, SQLite FULL and offsets by files and resources](large-repeat-results.md)

[Fetch, file acquisition and receipt logging](optimization.md) · [CPU, memory, disk, and traffic measurements](optimization-results.md)

[Repeated Kafka measurements and latency analysis](trace.md) · [JVM, SQLite FULL and offsets per run](trace-results.md)

[Delivery without second copy and large files](disk.md) · [Results by stage](disk-results.md) · [Diagnosis of NotCoordinator](coordinator.md)

[Kafka Profile with SQLite FULL](kafka-bulk.md) · [Fail-stop and retry recovery checks](backend-validation.md)

[Selection of journal and history of accelerations](backends.md) · [Resources and timers by mode](backend-results.md) · [Recovery](../docs/state-backends.md)

[Comparison at 1, 2 and 4 CPU](scaling.md) · [Restart receiver JVM](legacy-restart.md) · [Valkey modes](valkey-modes.md) · [Two stages of delivery in four engines](journal-flow/README.md)

Historical reports and exported evidence use normalized project, topic, path and container labels. These identifiers are illustrative. Unrelated container inventories are omitted. Timings, transfer counts, sizes and original artifact hashes are unchanged. The new synthetic generator uses a different seed prefix, so compare builds on the same corpus and verify its manifest first.

[Project Overview](../README.md) · [KFTP/1](../protocol/README.md) · [Receiver Checks](../tests/README.md)

**[Group commit and comparison with JVM](grouped.md)** · [Costs before changes](costs.md) · **[Analysis of sender and receiver](stages.md)** · [SQLite and Valkey](journal-choice.md) · [History of measurements](performance.md) · [Integrity of the old client](integrity.md) · [Five rounds](evidence/series.md) · [Instructions](runner/README.md). [Parallel processing](parallel.md) was tested on 1000 and 10 000 files of 10 KiB. For regular load we use small-1k. [What do offsets and journal guarantee](offsets.md). Below is the extended methodology for the target infrastructure. The goal is to determine which path is beneficial under different sizes, group counts, and infrastructure constraints. All numerical parameters below are proposed experiment design. Replace ranges with owner-contour load distribution after D0.

## Three mandatory options

| ID | Implementation | Mode |
|---|---|---|
| A | [Original kafka-client in Kotlin/JVM](../docs/legacy-analysis.md) | JSON + Base64. Code unchanged, write settings, JDK and JAR hash |
| B | Franzfer on Rust | `kafka_only`. Record how KFTP/1 transmitted data — as one record `Inline` or in parts |
| C | The same executable file `franzfer` with the same journal settings | `s3_only`. The `Claim` event in Kafka and reading a specific S3 object version by all groups |

For B and C, keep anonymous copies of `franzfer.toml`. Split topics `franzfer.v1.*` by route for each run. Check mode `auto` separately after selecting the threshold.

Comparison of A and B shows the combined change in implementation, format, and guarantees. The language effect without a common protocol and consistency policy cannot be isolated. Comparison of B and C isolates the transport choice under identical agent logic.

**Database readiness.** A compiled benchmark JAR with verified provenance or a reproducible build from an authorized repository is required. ZIP contains no wrapper JAR. Do not substitute the original client with a rewritten copy. Without a reference, results B and C may be published as partial with explicit indication of the absence of A.

## Procedure

1. Isolate the test environmentalone environment. Use the same generator of ready-made files, identical filesystems, node resources, Kafka versions, number of partitions, replication factor, min.insync.replicas, TLS, acks, archive policy, number of receivers, and CPU/memory limits. For S3 separately specify disks, network paths, versioning, storage ratio, cache, and placement. Do not consider S3 resources as free.
2. Fix versions, hashes, configurations without secrets, seed, network limits, and cache states. Each run has separate directories, topics, groups, and prefixes. Before entering the measurement interval, verify readiness of all subscribers. Create originals in advance, publish atomically under unique names, so that A can be matched without IDs.
3. General control series — one section, one process per group, without artificial failures. Then separate series with multiple sections, slow group, and failures. First, standard configuration of each client, then a separate identical profile where possible. Publish cron settings and part sizes A. Record failure A, do not silently exclude results.
4. Sizes for boundary detection — 4 KiB, 256 KiB, 1 MiB, 16 MiB, 128 MiB, 1 GiB, then points around boundaries Inline, multipart and curve intersections. Receivers 1, 3 and 8. Scenarios — single delivery, steady stream, burst and mixed queue. Individually verify zero bytes and extreme sizes for correctness.
5. First, a short pilot to determine duration. In the main series, warm-up until stabilization, minimum 5 independent repetitions per point, change order A/B/C according to saved seed. Record the number of files, duration, and total queue emptying time. For large files and small samples, show individual observations, do not publish unreliable p99. Measure the initial run separately.
6. Repeat Kafka connection loss, process stop, disk full, and receiver unavailability on the same phase. For C, add GET failure and S3 unavailability. Check catch-up read time after recovery. Do not mix failures with normal operation.

## Overall measurement point

Start time t0 — moment of publication of the ready source file. End tᵢ — first observation of a complete file at receiver i with correct length and checksum. Measure by external observer, not built-in receipts, which A does not have. Use a single monotonic timer on one host. Between hosts monitor synchronization error or return events to an external measurer and take into account the cost of the return path. External check time to be considered equally, verify that it is not become a bottleneck. Record separately early visibility of an incomplete file.

- Delay to all = max(tᵢ) − t0. Additional delays by recipient. For undelivered files, record timeout and fraction of incomplete ones, do not hide them behind percentiles of successful deliveries.
- Useful source speed = sum of bytes of unique files delivered to all mandatory recipients, divided by the total series duration or timeout. Delivery speed = sum of correctly delivered unique bytes per recipient, divided by the same time. Duplicates do not contribute to useful volume.
- Calculate files/seconds, p50/p95/p99 with sufficient sample size, CPU seconds per useful GiB, peak RSS or working set, disk and network bytes by role, Kafka and S3 space, S3 requests, errors, duplicates, losses, corruptions, recovery time. For JVM account for total process memory.
- For B and C additionally measure the delay to READY, receipt publication, and confirmation of all groups. For A leave the corresponding fields absent, not zero.

## Threshold selection

First exclude series that violate correctness requirements or SLA, retaining them in the report. For each topology and group count, compare median run durations and spread. Evaluate broker, S3, network, and disk constraints separately. Select the minimum size at which C consistently outperforms on the bounded resource and meets latency requirements. Verify adjacent sizes and mixed traffic in auto. If a stable transition is not achieved, retain the forced mode along the route.

Future artifacts of each run in the local benchmarks/results/{run_id}/ — environment profile, cleaned configurations, delivery events, metrics, comparison results, summary, and exception reasons. In the repository, store only the anonymized final table with a methodology description.
