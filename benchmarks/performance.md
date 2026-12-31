# Franzfer · diagnosis of delays

[Methodology](README.md) · [Scenarios](runner/README.md) · [Observer Code](../tests/acceptance/observer.py)

The following [paired measurements, post-SIGKILL check and load](batching.md) are presented separately.

## Summary of three scenarios

| Scenario | A · original client | B · Franzfer Kafka | C · Franzfer S3 |
|---|---|---|---|
| 10 × 1 MiB, median successful out of [five runs](evidence/series.md) | 3.063 s, elapsed 3/5 | 4.384 s, passed 5/5 | 5.931 s, passed 5/5 |
| 1000 × 1 MiB, one run | [119.909 s, incomplete reading 136 names](integrity.md) | [370.691 s, 1000/1000](evidence/many-B.json) | [436.467 s, 1000/1000](evidence/many-C.json) |
| 3 × 1 GiB, one run | [Timeout, hash matched at 2/3](integrity.md) | [188.549 s, 3/3, reconnection](evidence/large-B.json) | [329.033 s, 3/3](evidence/large-C.json) |

Line-to-line builds differ. For each line B and C, a single binary was used. Hashes are in JSON. In the subsequent pairwise verification on 10 files, group capture speed was improved; the comparison before and after is presented below. In B and C, the agent additionally maintained a journal and issued receipts. In A, local archiving is enabled. CPU and memory limits differed. The external measurement point is the same; isolated language speed comparison is not possible here.

## Why is SQLite needed?

The publisher [journal](../crates/franzfer-state/src/transfers.rs) links the captured original, persistent identifier, publication plan, and specific object version. In case of a break after upload to S3, this same version can be sent via Kafka. The receiver [inbox and outbox](../crates/franzfer-state/src/inbox.rs) links verified data, file delivery, and receipts. The actual file bytes reside in local directories.

For example, a receiver delivered a file and an application retrieved it before a power failure interrupted the journal update. An empty directory does not indicate that the file should be issued again. Based on [the remaining intention to issue](../crates/franzfer-agent/src/receive.rs) the agent sets UNCERTAIN and requires verification. Exactly-once processing requires application-level deduplication or reconciliation. [Tests with shutdown](../docs/validation/tasks/R3.12.md) separately cover publication.

## What is measured

One run on configuration, Linux Docker on WSL2, release build, 10 × 1 MiB, one group, seed 41. External time from first publication to last SHA-256 verification. Internal timers are calculated as the difference between two status snapshots between warm-up completion and final receipts polling. These are **different intervals**. Confirmation occurs after an additional pause of 0.5 s and a CLI poll. [Script](runner/run.py) records for each stage a pair of call count and sum of nanoseconds. Below seconds are obtained by dividing by 10⁹ s, rounded to milliseconds.

| Experience | Delivery, s | Sender journal, calls / s | Subscriber journal, calls / s | Commit Kafka sender / receiver, calls |
|---|---:|---:|---:|---:|
| [Kafka until](evidence/baseline-B.json) | 4.374 | 127 / 2.790 | 104 / 1.835 | 20 / 10 |
| [Kafka after](evidence/batch-B.json) | 1.978 | 90 / 0.978 | 82 / 0.649 | 3 / 4 |
| [S3 to](evidence/baseline-C.json) | 4.098 | 156 / 3.125 | 114 / 1.393 | 20 / 10 |
| [S3 after](evidence/batch-C.json) | 5.754 | 106 / 2.092 | 96 / 1.850 | 2 / 6 |

[Journal timer](../crates/franzfer-state/src/writer.rs) includes queue and stream waiting, reading, transactions, and disk synchronization. It does not separately measure the cost of SQL or fsync. Processes run concurrently. Their times cannot be summed or directly divided by delivery time. The number of calls includes diagnostic queries and depends on the number of polls. For S3, the total storage operation time at the sender increased from 0.819 to 1.787 s, and file preparation time at the receiver increased from 0.373 to 0.712 s. These measurements indicate multiple sources of delay, but do not identify a single cause.

In the experiment after changes, the snapshot and plan [are combined](../crates/franzfer-state/tests/captured_plan.rs), confirmation of sent receipts and [secure Kafka offsets](../crates/franzfer-agent/src/kafka.rs) are retained. WAL, synchronous=FULL, acks=all, and hash control are preserved. Producer backlog delay is removed, input directory check interval is reduced, and the S3 client is reused. Changes were jointly verified. The clean effect of SQLite for this pair is undefined.

A safe offset is preserved until the commit is sent. A receipt is recorded after the broker responds. Retransmission of messages after an outage is possible before accumulated positions are flushed. Position transfer across an incomplete publication is prohibited. The threshold in this series was 16 completions or 250 ms. In [the next build](batching.md) the timer is increased to one second. Checks occur between records, and accumulated positions are also flushed during idle and normal shutdowns. This is not a strict timeout for external operation hang.


## Load 3 × 1 GiB

[Report B](evidence/large-B.json) and [messages about two connection retries](evidence/large-B-retries.txt). AllBrokersDown and NotCoordinator were recorded. The cause of the disconnection could not be determined. This series is treated separately from normal operation. The time required to prepare input data does not fall within the external interval.

All 3 × 1 073 741 824 = 3 221 225 472 bytes were verified. Final receipts were received for three files and warm-up. Delivery time was 188.549 s. At the receiver, 70.259 s were spent on [output preparation](../crates/franzfer-agent/src/fs.rs), including copying, synchronization, and verification, 2.021 s on journal calls. At the sender, 61.452 s were spent on producer calls and waiting for acknowledgments and 22.480 s on journal access. Kafka polling includes polling wait time. These numbers do not add up to the total time.

The tested build used a limited Kafka message queue with confirmation of all parts until End. After this experience, separate timers for writing, synchronization, and re-reading the output file were added and nested in output_prepare. For expensive retries (End at 32 parts or Claim at 16 MiB), a safe offset is now sent to the broker immediately after inbox readiness in the absence of a prefix gap.



[Report C](evidence/large-C.json). The same Rust build and same volume. Verification `python -B benchmarks/runner/compare.py benchmarks/evidence/large-B.json benchmarks/evidence/large-C.json` passed. All three files in S3 were checked, four confirmations with warm-up were obtained. External time: 329.033 s. S3 sender operations took 274.529 s, journal calls 2.621 s. The object timer includes creation, part upload, multipart metadata file writing, and version check. Network time is not separated. Receiver spent 67.529 s on GET with write and verification, 69.724 s on preparation for delivery, 2.080 s on journal.

During the load on the host, Windows was being built. Conditions and unplanned failure B exclude direct ranking between these two runs. In the next build, S3 read and write buffers of 256 KiB were added and repeated sampling of unfinished tasks was excluded during each empty scan.



## Retest series and pairwise verification

[Five A/B/C tests](evidence/series.md) completed before group capture. Two JVM launches were excluded from the median due to repeated observations of names with correct hash. Medians for successful launches were 3.063 s for A, 4.384 s for B, and 5.931 s for C. [JSON detailing](evidence/series.json) contains each launch. For each role except timers, CPU costs in ticks and ticks per second are recorded, counters read_bytes and write_bytes from /proc, and peak process memory consumption VmHWM in KiB since launch.

Then the [file capture](../crates/franzfer-agent/src/send.rs) is modified. Before moving, one transaction is recorded with intentions for a group of up to eight files totaling up to 16 MiB. One file exceeding this limit is processed separately. After synchronization and verification, the group plans are saved in a single transaction. Metadata remains in memory. If the operation is interrupted, after opening the journal, processing continues separately for each intention. [Rollback tests](../crates/franzfer-state/tests/captured_plan.rs).

In [pairwise testing](evidence/paired.json) previous and new release builds were used on the same platforms. Three pairs per transport with alternating order. All 12 runs completed. The comparison relates to two Rust builds. At this stage, no conclusions about speed improvement relative to JVM can be drawn.

| Metric, median | Kafka from → after | S3 before → after |
|---|---:|---:|
| Full output, with | 5.152 → 3.908 | 5.546 → 3.768 |
| Sender journal calls | 92 → 66 | 104 → 80 |
| Sender journal time, s | 3.039 → 1.579 | 2.569 → 1.436 |
| The smallest delay of one file in a group, with | 0.559 → 0.732 | 0.347 → 0.733 |

[Primary data](evidence/paired.json). The reference field points to an older build, null means new. For each variant, the median elapsed_ns is taken. Time reduction equals 100 × (1 − after / before). For B this is 100 × (1 − 3907703857 / 5152280802) = 24.2%, for C — 100 × (1 − 3767517216 / 5545819774) = 32.1%. In both modes, the new time is better in two out of three pairs. The minimum latency_ns in each run increased in all six pairs. The performance gain is accompanied by increased latency of the first files. Sample size and spread do not allow us to guarantee such results in the production environment.

The historical comparison used archived builds. Recalculate the original series from the saved evidence.

```powershell
python -B benchmarks/runner/report.py benchmarks/evidence/series.json
```



## Load 1000 × 1 MiB

1000 × 1 048 576 = 1 048 576 000 bytes were transmitted per transport mode. According to [B](evidence/many-B.json) and [C](evidence/many-C.json), the parameters, seed, and SHA-256 binary hash matched. No skipped or duplicated files were found. 1000 + 1 receipts with warm-up were received. Grouped intention and plan preservation is enabled.

| Indicator | Kafka B | S3 C |
|---|---:|---:|
| To the last checked file, s | 370.691 | 436.467 |
| Until all confirmations are observed, s | 371.397 | 451.852 |
| Useful MiB/s (1000 / delivery time) | 2.70 | 2.29 |
| Sender journal calls, with | 167.741 | 147.563 |
| Receiver journal calls, s | 152.762 | 155.188 |
| Synchronization of output copies, s | 40.071 | 53.695 |
| Preparation of output copies, including synchronization, with | 41.498 | 55.769 |
| Receiver CPU, in (ticks / 100) | 9.94 | 9.24 |
| Receiver memory peak during the entire process, KiB | 54 596 | 28 060 |

In B, file synchronization still took 40.678 s right after build. In C, sender storage operations took 163.357 s, GET with recording at receiver — 54.185 s. CPU enables both processor modes for a specific agent without broker, S3, and observer. On this setup, measured copying time and hashing output are much lower than expected synchronization and journal times. This single load test does not establish performance limits.

```powershell
python -B benchmarks/runner/compare.py benchmarks/evidence/many-B.json benchmarks/evidence/many-C.json
```



## How much does the journal cost separately from Kafka

[Calibration](../crates/franzfer-state/examples/journal_cost.rs) on the same volume /build in Linux, without network data transfer. A separate temporary directory is created for each measurement. Five rounds with cyclic permutation of order. Time for preparation and re-opening is excluded. All intentions are confirmed to be preserved after opening. [Original values](evidence/journal.csv) in nanoseconds. For each pair of mode and batch, the third value from the sorted series of five measurements is taken and divided by 1,000,000.

| 64 operations | Median, ms | Minimum … maximum, ms |
|---|---:|---:|
| Search stage through journal | 4.315 | 4.118 … 4.361 |
| 64 intentions, one transaction per intention | 1 299.040 | 345.185 … 2 678.263 |
| The same goals for 8 in the transaction | 89.290 | 73.016 … 593.376 |
| Normal file, sync_all after each write of 4 KiB | 484.147 | 319.626 … 1 787.868 |
| A regular file, sync_all every 8 records | 65.063 | 37.746 … 723.883 |

In both experiments with SQLite logging using the same journal in WAL mode and synchronous=FULL, the ratio of medians is 1299.040 / 89.290 ≈ 14.55. For a regular file it is 484.147 / 65.063 ≈ 7.44. This difference in short batch execution time under these conditions is not carried over to the entire pipeline. The volume and physical structure of SQLite records differ from those of a regular file. Subtracting one time from another to infer SQL cost is invalid.

The results confirm sensitivity to the number of synchronous writes and significant variability in disk latencies. Reading status on the same node is considerably cheaper. The next check for the target infrastructure—repeat calibration on the intended deployment. Removing the journal will deprive the receiver of proof of already delivered content and the publisher of the ability to resume an incomplete task.

```powershell
./tools/check/linux.ps1 -Command 'cargo run --release --locked -p franzfer-state --example journal_cost -- /build'
```
