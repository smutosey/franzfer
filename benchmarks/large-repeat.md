# Kafka · three files of 1 GiB each after compression VHDX

JVM source references use file names and line numbers from the [separate client archive](../docs/legacy-analysis.md).

[File measurements, resources, and stages](large-repeat-results.md) · [JSONL Summary](evidence/large-repeat.jsonl) · [Events, manifests, and traces](evidence/large-repeat) · [Recomputation](runner/large_report.py)

**Best time in this series with SQLite FULL with move on delivery and Fetch 4160 KiB.** Three files passed verification in 58.798 s, or 52.25 MiB/s. In the first JVM run, the same hashes matched in 156.781 s. The ratio 156.781 / 58.798 ≈ 2.67. In the second JVM run, only two hashes matched by the end of observation. Speed comparison refers to the first JVM run. Both JVM runs failed strict output verification.

## Conclusions

For this test environment, I recommend SQLite FULL with move on delivery and `kafka_fetch_partition_kib = 4160` on the receiver. In four runs, Franzfer verified 12 out of 12 output files from the first observation and all receipts. One measurement per fetch pair. The comparison does not prove a stable time advantage between modes.

| Receiver | Fetch, KiB | 3 SHA verified, s | CPU of two clients, core- | Incoming TCP, MiB | Change of time to previous transfer |
|---|---:|---:|---:|---:|---:|
| SQLite FULL with move | 1024 | 59.319 | 25.79 | 6163.32 | −36.2% |
| SQLite FULL with move | 4160 | 58.798 | 17.41 | 3130.26 | −36.7% |
| offsets with move on delivery | 1024 | 59.990 | 25.17 | 6161.81 | −50.9% |
| offsets with move on delivery | 4160 | 68.266 | 22.68 | 3130.19 | −44.1% |

In [the previous series](disk-results.md) build 9628b198 with move on delivery showed 92.954 s on SQLite FULL and 122.143 s on offsets. With local SQLite FULL copy, it took 203.909 s. The relative change in the table is 100 × (new time / previous with transfer − 1). Builds, tracing, and disk state were changed. [After VHDX compression](evidence/compact-space.json) runs proceeded in order A1, S1024, O4160, O1024, S4160, A2. The original JVM was started at the beginning and end of the series to check the order's impact. [Raw data](evidence/large-repeat.jsonl) includes exact durations and counters. CPU is the sum of two values before rounding.

### Which operations affect the result

- **Disk.** At S4160 writing parts took 15.067 s and build synchronization 25.820 s. Together this 40.89 from 58.798 s. Sender spent time publishing to Kafka 6.827 s. Client time intervals overlap. On the receiver side, the process counter record amounted to 3072.92 MiB against 9209.04 MiB in A1. Output copies composition differs.
- **Journal.** With the same Fetch 1024 KiB, the difference between modes was 59.990 − 59.319 = 0.671 s. In S1024, the recording of capture intent and publication confirmation took 10.439 + 14.501 = 24.940 s. Of this, 21.825 s overlapped with recording and synchronization on the receiver. This explains why arithmetic subtraction of the total journal time overestimates the potential gain. [Check after SIGKILL](optimization.md) showed two repeats at offsets after external parsing until commit. Deduplication of offsets or tolerance for repeats is required.
- **Network.** Increasing Fetch to 4160 KiB reduced inbound TCP traffic by 49.2% in both modes. The SQLite calculation is 100 × (1 − 3130.26 / 6163.32). In all four runs librdkafka recorded 6151 messages including warm-up, or 3 × (2048 chunks + Begin + End) + 1. The `rxmsg_bytes` count was identical at 3 221 877 426 bytes. Between S1024 and S4160, Fetch requests dropped from 6172 to 839 and rxpartial from 6137 to 755. This agrees with the [explanation of partial Fetch responses](optimization.md). TCP traffic includes TLS and control messages. The JVM run lacked this counter, so the report uses network interface bytes for that comparison.
- **Time and CPU.** SQLite fetch change reduced time by 0.520 s based on unrounded data, receiver CPU time decreased from 17.04 to 10.61 core-seconds. Traffic offsets also reduced, but total time increased from 59.990 to 68.266 s. Both pairs support traffic savings. Stable time acceleration due to fetch is not established.

## Conditions

The same smokec test environment in Docker Desktop on WSL2. One Kafka partition, one receiver. Sender and receiver processes are separated across containers with identical limits of 2 CPU and 2048 MiB without swap per container. The JVM heap is limited to 1024 MiB. [Runner](runner/matched.py) checks cgroup and reserves 40 GiB on C:. Runs are sequential. A separate route is created for each run. Kafka and S3 services are not restarted between runs.

Three [source files](evidence/large-A-manifest.jsonl) are repeatedly taken from the cache `v1-large-41`. [Preparation](runner/scenarios.py) checks SHA-256 copies. [Recomputation](runner/large_report.py) verifies hashes across all manifests and independently reconstructs the timestamp from events. Measurement start is publication of the first input file after warm-up. End is the last of three successful initial SHA-256 checks in exchange. Time for cache preparation and client startup is not included. 3 × 1024 = 3072 MiB. Speed equals 3072 / time in seconds.

[The watcher](../tests/acceptance/observer.py) re-reads the modified output file. A strict result requires correct content on the first observation and the absence of subsequent changes. [The waiting stage](runner/legacy_observe.py) after the first match of all hashes extends the resource measurement window. For Franzfer, [additional checks](runner/matched_worker.py) are performed on receipts of all three files and warm-up, as well as the absence of session re-opening after warm-up.

The [JVM](runner/legacy.py) original JAR e860795b, Base64, fragment 666 531 bytes, read limit per partition 50 MiB. There is a separate copy on delivery and receiver archive. The [Franzfer](../deploy/examples/franzfer.toml) binary protocol, fragment 524 288 bytes, file transfer to exchange without preserving a second local copy on the receiver. Sender retains its instance. Increasing the capture budget from 16 to 32 MiB does not merge two 1 GiB files, so the budget remains unchanged. Both modes have backoff 10 ms. The comparison reflects these delivery options, including differences in disk handling and observer re-read cost.

## What did the JVM receiver see?

A1 [screenshot of sizes](evidence/large-repeat-visibility.json) showed two temporary files of 1 073 741 824 bytes. In exchange, the corresponding files contained 848 723 968 and 885 153 792 bytes. JVM code (`FileReceivingServiceImpl.kt#L126`) copies tmp under a final name. In this run, 22 + 18 + 16 = 56 reads returned incomplete files. With full length, all hashes matched. Two duplicate entries indicate that the observer re-verified the modified file after SHA match. This does not provide evidence of redelivery via Kafka.

Previously on [the same test environment](trace.md) the JVM managed to deliver 2/3 of the correct files within 265.566 s. The measurement stopped at 303.178 s due to disk space reserve. In [an earlier series](integrity.md) all files reached full length by 368.399 s, with 2/3 SHA matching. Both experiments show incomplete delivery by the end of observation. The delivery speed of the complete dataset cannot be calculated.

### Coordinator in the second JVM run

[Broker log excerpt](evidence/large-repeat-broker.log) contains heartbeat timeouts at different minutes throughout the series. In A2 at 16:19:10.948 UTC Kafka exported metadata `__consumer_offsets-0`, and re-imported it again at 16:20:51.295. The interval between records was 100.347 s. At group A2 during import there were 0 members. [Position queries](evidence/large-repeat-positions.jsonl) during this interval returned NOT_COORDINATOR. After recovery position 1105 was visible at the upper bound of 4834. The difference of 3729 records indicates lag in acknowledgment, but the number of missing files cannot be determined from this.

[Group composition check](evidence/large-repeat-group.jsonl) after load returned EMPTY. Both JVM processes remained running at observation completion. Original client (`FileReceivingServiceImpl.kt#L77`) performs poll on schedule and uses commitAsync. [Benchmark](runner/legacy.py) disables JVM logging. I cannot confirm the exact reason why the client did not rejoin the group. Initiating rebalancing, restarting the broker, or manually changing offsets during measurement were not performed.

In A2, two files passed verification after 120.332 and 123.331 s. After 420.125 s of observation, the third file still did not appear in exchange. The last [16 snapshots](evidence/large-repeat-progress.jsonl) taken over 225 s show a single temporary file length — 653 200 380 bytes, exactly 980 × 666 531 bytes. This observation does not confirm the integrity of the first 980 parts on disk.

[Audit of Kafka](evidence/large-repeat-audit.json) after client shutdown checked 3 × 1611 = 4833 partitions and one warm-up record. For each file, all 1611 unique partitions with correct length and SHA-256 were found. In the first-named file, at positions 4055 and 4056, two adjacent partitions arrived in reversed offset order. JVM Receiver (`FileServiceImpl.kt`) writes by offset. Evidence that the reordering caused the shutdown is absent. [Verification script](runner/trace_audit.py) did not perform a commit; the group offset remained 1105. The incomplete A2 data topic is left for diagnostics.

## Reproduction

Saved results are recomputed without Docker using the command `python -B benchmarks/runner/large_report.py`. For a new series, a ready smokec test environment, JAR, and Linux build are required. In PowerShell from the project root, the first command starts the JVM, the second — SQLite FULL. For the other combinations, replace sqlite with offsets and specify 1024 or 4160 KiB. The temporary volume is deleted after stopping clients, and the synthetic data topic is deleted only after complete delivery with matching of the last checked versions.

```powershell
$python = ".local/lab-venv/Scripts/python.exe"
$common = @("-B", "benchmarks/runner/matched.py", "--scenario", "large", "--load", "--resources", "--cpus", "2", "--memory-mib", "2048", "--wide", "--ephemeral-data")
& $python @common --orders A
& $python @common --orders G --backend sqlite --move --trace --net --fetch-kib 4160
```
