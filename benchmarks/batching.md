# Franzfer · operation grouping and recovery

## Pair runs on 10 × 1 MiB

[12 runs](evidence/paired-next.json) on Linux with Docker Desktop on WSL2. In each pair, one test environment, separate routes, identical load with seed 41 and one receiver. Control binaries are selected by SHA-256 from [B](evidence/archive-B.json) and [C](evidence/archive-C.json). Local archiving is disabled in both arms. The order of arms is changed. For each build and transport, the median of three measurements is taken.

| Transport | Build | The first file¹, with | All files², with | Receipts³, s | Sender/receiver journal calls |
|---|---|---:|---:|---:|---:|
| Kafka | control check | 1.009 | 3.358 | 3.979 | 64 / 84 |
| Kafka | new | 0.472 | 2.322 | 2.958 | 27 / 62 |
| S3 | control check | 0.518 | 2.244 | 2.933 | 76 / 92 |
| S3 | new | 0.365 | 1.990 | 2.627 | 45 / 72 |

1. Minimum file delay per run by latency_ns.
2. From the first publication to the last SHA-256 verification by the observer, elapsed_ns / 10⁹.
3. Until all confirmations are observed taking into account the status check interval, observed_confirmation_ns / 10⁹. The journal call counters cover this longer interval, including reading.

For each pair, 100 × (new build time / control time − 1) is computed. For Kafka, the median is **−8.92%**, a gain in two out of three pairs. For S3, the median is **+30.49%**, a gain in one out of three pairs. The medians of individual columns lose association with the pair. The range of new build time for Kafka is from 0.631 to 4.199 s. For three pairs, one cannot claim a stable gain or superiority over the [historical JVM series](evidence/series.md).

## What changed

* [Capture](../crates/franzfer-agent/src/fs.rs) synchronizes up to eight files in parallel. Before moves, intentions are recorded. Both directories are synchronized before the plan is written. On partial failure, already moved files are verified during recovery. On Linux, installation of a ready-made file uses renameat2 with RENAME_NOREPLACE. On Windows, output is preserved via a hard link.
* [Receiver](../crates/franzfer-agent/src/main.rs) leaves receipts in the durable outbox until eight completions, a second elapse, idle state, or normal stop. The timer is checked between operations, so a separate long-running operation may delay sending. Confirmation in the outbox is preserved after Kafka confirmation. The window for possible receipt retransmission has become wider.
* [Sender](../crates/franzfer-state/src/receipts.rs) captures up to 32 already available receipts in a transaction. On error, the transaction is rolled back, and prior individual processing is applied up to the problematic record. [Tests](../crates/franzfer-state/tests/replay.rs) check rollback in case of conflict and on failure of the second record.
* [Kafka offsets](../crates/franzfer-agent/src/kafka.rs) is recorded upon 16 consecutive prefix advances, based on second-level timer checking instead of 250 ms, during idle and stop states. For large files, available prefix is immediately recorded. After a failure, reading of a larger number of records is possible. Both position records are preserved in the journal on both sides of synchronous commit.

## Load and failure

| Transport | 1000 × 1 MiB, historical launch | After grouping | Change of time | Warm-up acknowledgments |
|---|---:|---:|---:|---:|
| Kafka | [370.691 KiB](evidence/many-B.json) | [213.189 KiB](evidence/many-next-B.json) | −42.49% | 1001 |
| S3 | [436.467 KiB](evidence/many-C.json) | [313.370 KiB](evidence/many-next-C.json) | −28.20% | 1001 |

The change is equal to 100 × (new time / historical − 1). For both transports, 1000 × 1 048 576 = 1 048 576 000 bytes were checked, with no observation errors. This is one run at different times. Disk delays also changed. Based on these data, the effect of each code change cannot be separated.

In [B](evidence/crash-B.json) and [C](evidence/crash-C.json) two receivers with local archive. During warm-up, [monitor](runner/run.py) picked up a file, waited for DELIVERED or ARCHIVED, and terminated the archive process via SIGKILL. After shutdown, two unconfirmed outbox records were found. This verifies the absence of a local ACK mark. The moment of event reception by the broker is unknown. A new process with the same directory is launched. After 10 files, 20 deliveries and 22 confirmations and archived copies with warm-up were checked. After external extraction and repeated launch, deliveries did not recur. Power-off is not simulated by this test.

## Reproduction

The original paired runs are preserved in [paired-next.json](evidence/paired-next.json). The following trials require existing test environments and an S3-enabled build.

```powershell
python -B benchmarks/runner/trial.py smokeb B --release --groups 2 --archive-local --crash-outbox --restart
python -B benchmarks/runner/trial.py smokec C --release --groups 2 --archive-local --crash-outbox --restart
python -B benchmarks/runner/trial.py smokeb B --release --scenario many --load --timeout 1500
python -B benchmarks/runner/trial.py smokec C --release --scenario many --load --timeout 1500
```
