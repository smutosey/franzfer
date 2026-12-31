# Franzfer · parallel preparation and loading

## Small files

The path from the first file publication in the publisher directory to the last successful read with SHA-256 verification by one receiver is measured. One run per cell. Relative reduction time equals 100 × (1 − new build time / control time). For comparison, unrounded elapsed_ns are used.

| Transport | Files of 10 KiB | Control, s | New build, with | Shortening | On receipt groups |
|---|---:|---:|---:|---:|---:|
| Kafka | 1000 | [99.280](evidence/serial-small-1k-B.json) | [77.615](evidence/parallel-small-1k-B.json) | 21.82% | 999 out of 1000 |
| S3 Claim Check | 1000 | [103.690](evidence/serial-small-1k-C.json) | [90.477](evidence/parallel-small-1k-C.json) | 12.74% | 809 out of 1000 |
| Kafka | 10 000 | [1006.878](evidence/serial-small-B.json) | [742.388](evidence/parallel-small-B.json) | 26.27% | 9999 out of 10 000 |
| S3 Claim Check | 10 000 | [1365.691](evidence/serial-small-C.json) | [922.855](evidence/parallel-small-C.json) | 32.43% | 8588 out of 10 000 |

In all eight Franzfer runs, all files and acknowledgments were verified, with zero session restart counters. A total of 1000 × 10240 = 10240000 bytes or 10000 × 10240 = 102400000 bytes were checked per run. A separate warm-up transmission is performed for each group of files outside the timer. Changes in duration on the host system cannot be entirely attributed to the code. The check does not simulate power loss.

**Original JVM client.** On [1000 files](evidence/jvm-small-1k.json) all final hashes matched after 25.085 s. Formal verification failed. In [output directory](evidence/jvm-small-1k-anomaly.json) synthetic-000620.enc was first read as 0 bytes, then as 10 240. Between the start of two reads (8 219 421 588 150 − 8 219 395 028 939) / 10⁶ = 26.559 ms. This is the observation interval; the exact duration of empty file visibility is unknown. [Other events](evidence/jvm-small-1k-events.json). In the old client parts are collected in tmp and length is checked, then copying is performed under final name. This observation does not prove loss of part during collection in tmp. [Analysis](offsets.md). On 10 000 files the JVM was not launched additionally.

## Short series of 10 × 1 MiB

In [three pairs per transport](evidence/paired-parallel.json) Kafka won 2 out of 3, S3 only 1 out of 3. The median change in time within each pair was −2.41% for Kafka and **+26.59% for S3**. [Calculation](runner/paired.py) uses 100 × (median ratio of new elapsed_ns to control − 1). The medians of the durations themselves were 2.163 → 2.040 s and 1.315 → 1.814 s respectively.

In two lost pairs S3, the object stage time at the gateway decreased from 491 to 402 ms and from 605 to 557 ms (timings.gateway.object[1] / 10⁶). This timer does not explain the overall slowdown. To investigate the cause, the number of workers for loading and receiving on a single binary must be varied separately. Three pairs do not confirm a stable gain on short runs.

## What limits the speed

* **Kafka.** After changes in the standard profile, the last publication was detected after 42.09 s. At that moment, 403 files were checked. The entire path took 77.61 s. For 10 000 files, the sender even finished later, at 374.53 s instead of 343.42 s. At the end of publications, 3977 files were checked instead of 2492. The preparation time was reduced in part due to one check of available capacity per group. The total receiver_space timer for 10 000 changed from 69.00 to 19.56 s. Individual name checks are not eliminated.
* **S3.** On sender, all uploads in standard profile landed in 250 groups, in extended profile in 2500 groups of four. By timer object on 1000 files it was 36.88 s, became 12.60 s. On 10 000 files it was 481.74 s, became 128.44 s. New measurement includes reading version bindings and waiting for all group requests. In sender_upload the sum of overlapping durations is recorded, on 10 000 files it equals 502.17 s. It cannot be summed with object. On 1000 files at publication end receiver had already verified 996 files.
* **Journal.** On 1000 Kafka files, the total receiver time for SQLite increased from 31.73 to 33.27 s. For S3, it increased from 29.73 to 36.21 s. The entire path performance improved while log commits were preserved. [Valkey](journal-choice.md) remains a candidate. Insertion comparisons do not verify deduplication, message delivery order, inbox/outbox transactions, or replica switching. These measurements do not include storage replacement.

## Why is the group size limited?

Sender [continues traversal](../crates/franzfer-agent/src/send.rs) from the remaining position. In a group up to 8 snapshots and up to 16 MiB total, either one larger file. Sequential S3 uploads occur simultaneously, successful object versions are recorded even in case of failure of a neighboring request. The group is not published upon error until recovery. File system traversal does not guarantee file creation order.

The receiver [fetches available records](../crates/franzfer-agent/src/main.rs) with zero waiting. At max_record_bytes 786432, the limit equals ⌊16777216 / 786432⌋ = 21 record. The set also stops when a specified number of completions, address repeats, or expensive completions is reached. [Parallel preparation](../crates/franzfer-agent/src/receive.rs) is applied to full independent publications at the start of the set when sufficient disk space is available. The order is preserved for parts of one file. Messages that are too large or conflicting are processed sequentially. Employees do not distribute files externally and do not manage positions. The owner sequentially records the permission, publishes a ready copy, logs the result, and promotes only the continuously verified portion of the section. Large files allow separate acknowledgment after long-term READY. [Recovery boundaries](offsets.md).

Dumping the entire directory into memory or waiting for all parts from a topic during a continuous incoming stream does not provide a predictable memory limit. The limits [receive_workers and upload_workers](../docs/cli.md) allow explicitly selecting between 1 and 8. Counters account for group assignment, not the instantaneous number of occupied processors.

## Reproduction

Existing smokeb and smokec used, Linux on Docker Desktop WSL2, seed 41, one partition, local Franzfer archive disabled. SHA-256 checksum of the binary file `aee174fcdbc11bdb977e5cea5479d8312f0af1607fe7ac08607919e6779e9af8`, new `d7f967aaf2252cb38072de1270a4a970c6f2f4cbc9a19ac5fc9f0034119905af`. Different builds are compared; control already supports parallel capture and batch receipts. The saved binaries were selected via --reference from previous [B](evidence/ready-crash-B.json) and [C](evidence/ready-crash-C.json). In this series, the default limits are four. [Next series with new limits](grouped.md). In [Kafka series of failures](evidence/parallel-crash-B.json) and [S3](evidence/parallel-crash-C.json) two receivers were tested, one was terminated via SIGKILL with two pending receipts, archive and restart after file removal. In both cases 2 × (10 + 1 warm up) = 22 confirmations.

Regular profile — small-1k. Extended small left for rare checks. The last two commands analyze only saved results.

```powershell
python -B benchmarks/runner/series.py --variants ABC --rounds 1 --scenario small-1k --load
python -B benchmarks/runner/compare.py --parallel benchmarks/evidence/serial-small-1k-B.json benchmarks/evidence/parallel-small-1k-B.json
python -B benchmarks/runner/compare.py --parallel benchmarks/evidence/serial-small-1k-C.json benchmarks/evidence/parallel-small-1k-C.json
```
