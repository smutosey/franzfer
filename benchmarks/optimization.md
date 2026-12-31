# Kafka · capture, receipts, synchronization and Fetch

[Tables by run](optimization-results.md) · [Counters and settings](evidence/optimization.jsonl) · [Calculation](runner/opt_report.py) · [Previously on 1000 files](trace.md)

## Results for 500 × 1 MiB

* With offsets and a capture size of 32 MiB, the transition from 1024 to 4160 KiB reduced TCP RX by 45.3% in the first pair (1 − 509.34 / 931.67) and by 47.5% in the second pair (1 − 509.22 / 970.77). The second pair ran in reverse order. The receiver's processor time decreased from 3.40 to 2.78 and from 3.53 to 2.85 core-seconds. Total time changed from 11.155 to 23.407 s and from 25.053 to 22.811 s. Stable transmission acceleration over time has not been verified.
* In `o1024b` and `o4160b` 2001 messages and 524,542,168 bytes in `rxmsg_bytes` coincide. The library's `rx_bytes` difference was (1,014,140,822 − 531,948,125) / 2²⁰ = 459.85 MiB. The TCP counter shows a difference of 970.77 − 509.22 = 461.55 MiB. These are independent observations at different levels with different interval boundaries.
* In SQLite FULL during Fetch 4160 KiB, increasing the capture size from 16 to 32 MiB reduced the number of groups from 32 to 16. The time to check all files decreased from 24.961 to 17.822 s and from 29.284 to 22.985 s. The average reduction across two pairs is 1 − (17.822 + 22.985) / (24.961 + 29.284) = 24.8%. In the original build, the fastest attempt `base1` took only 9.905 s. Based on this series, it cannot be asserted that the new build is always faster than the original.
* At capture of 32 MiB and Fetch 1024 KiB until changes (`wide1`, `wide2`), the sender performed 36 separate operations with positions, after changes (`s1024`) — 18. The new build time of 28.557 s remains within the original range of 24.757–30.195 s. It is impossible to isolate the contribution of only transactions or only builds within inbox based on this comparison.
* File synchronization remains significant even without a constant journal. For `o4160b` at least one file sync was active for 18.355 out of 22.811 s. For `s322` the sender spent 9.316 s processing receipts and 1.772 s on positions, while the receiver spent 8.959 and 8.600 s on file and directory syncs. These intervals overlap. Their sum cannot be used to assess the gain.

For routes with traffic limits and chunks of 512 KiB, check Fetch 4160 KiB. If disk and memory reserves are available for 32 files of 1 MiB, check `capture_batch_bytes = 33554432`. Default values are retained. Tests on the target filesystem, including large files, are required before profile changes.

## How were they verified

Smokec test environment, Kafka 4.1.1, one partition, one consumer. 2 CPU and 2048 MiB per role without swap. Kafka mode with move on delivery, backoff 10 ms. In the `half` set, the first 500 files of 1 MiB each from the cache `many` with seed 41. All 14 runs completed with matching SHA-256 for all 500 files. Comparison is limited to this set. Splitting JVM results into half for 1000 files comparison is not possible.

[Watcher](runner/legacy_observe.py) counts time from the first file publication to the verification of all SHA-256. [Executor](runner/matched_worker.py) additionally waits for 501 confirmations, including warm-up, and checks for absence of session re-opening within the measured interval. In `off1`, NotCoordinator was present during warm-up, and the startup overlapped with the build. We keep it for diagnostics and exclude it from time comparisons. Between series, Docker Desktop was restarted in an attempt to compress VHDX.

* `b7f9c088` — original Franzfer build prior to these patches. The `--before` parameter verifies the SHA-256 of the saved file.
* `718a2607` — optimizations and counters. In the first build, the diagnostic output read the wrong field name `rx_bytes`, which was null in the data. For traffic comparison, we use an independent TCP counter.
* `2bc42461` — the name of the statistics field has been corrected. Network counters from librdkafka are collected only in diagnostic mode `FRANZFER_BENCH_NET=1` on the receiver. The last available sample throughout the process includes warm-up and may lag behind the end of measurement. The number of requests depends on idle periods.

## Changes

1. [The journal](../crates/franzfer-state/src/receipts.rs) stores receipts and safe offsets in a single transaction. [Client](../crates/franzfer-agent/src/kafka.rs) still records the committed position after receiving Kafka's response. If the old generation or write error occurs, execution is terminated. Rollback and replay checks are present in [replay.rs](../crates/franzfer-state/tests/replay.rs).
2. During [parallel preparation with transfer](../crates/franzfer-agent/src/receive.rs) temporary parts are created inside the private inbox. Renaming to .bin does not change the directory, so synchronization of stage is no longer required at this stage. Synchronization of the file, inbox up to intent, directories after delivery, and hash verification are preserved. This path is not used for sequential assembly of large files.
3. [Configuration](../docs/cli.md) allows setting the initial fetch size on partition through `kafka_fetch_partition_kib`. [Library version](../Cargo.lock) uses [1024 KiB by default](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_conf.c#L1430-L1440). Two parts of 512 KiB with service fields exceed this size. 4160 KiB provides 8 × 512 KiB and 64 KiB margin.

[Kafka](https://github.com/apache/kafka/blob/4.1.1/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L397-L421) limits the slice by bytes. [librdkafka](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_msgset_reader.c#L1508-L1565) may accept an incomplete response and advance the position based on parsed data. Receiving the tail portion again explains the observations well. Counter [rxpartial](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_msgset_reader.c#L947-L950) also includes parsing errors, so the exact fraction of retries cannot be determined from it.

[Network probe](runner/net_probe.py) reads TCP_INFO on client connections to port 9094 at the beginning and end of the interval. TLS, control messages, and both client-to-Kafka directions are enabled. In the TCP RX table, only received stream bytes are shown, without counting TCP retransmissions. If socket changes or diagnostics are unavailable, the value is skipped.

## Recovery

On build `2bc42461` with Fetch 4160 KiB and transfer [scenario SIGKILL](runner/offset_restart.py) the following results were obtained.

| Stop moment | SQLite FULL | offsets |
|---|---|---|
| After 512 KiB out of 1 MiB | [Restored](evidence/opt-restart-sqlite.json) | [Restored](evidence/opt-restart-offsets.json) |
| Two files have already been taken out before commit | [No repeats](evidence/opt-restart-sqlite-pickup.json) | [Two repeats](evidence/opt-restart-offsets-pickup.json) |

In all four cases refetch returned the expected SHA-256 and did not advance the working position. Receiver process completion was verified. Host power loss and sender emergency termination during the transaction on the real broker in this series were not included. [Linux results and skip list](evidence/opt-checks.json).

## Disk

[Previous cleanup](evidence/trace-cleanup.json) freed (142455975936 − 44106149888) / 2³⁰ = 91.6 GiB inside Docker. [Controlled measurement](evidence/opt-space.json) after tests showed 42.26 GiB of free space on C: and a VHDX file size of 167.66 GiB. For 3 × 1 GiB [runner](runner/matched.py) it requires 40 + 3 × 3 = 49 GiB with migration or 40 + 7 × 3 = 61 GiB for JVM. Therefore, large series were not launched. Attempting compression, Windows canceled DiskPart execution. Seven containers were restarted.

## Reproduction

To start, a existing smokec setup, a built image, and access to benchmark volumes are required. [Disk limiter](runner/matched.py) checks available space before load creation. During resource measurement, [monitor](runner/client_usage.py) stops the run if free space drops below 40 GiB. The `--ephemeral-data` parameter removes the synthetic data topic of this run after all files have been successfully verified.

```sh
python benchmarks/runner/matched.py --scenario half --load --resources --net --trace --move --cpus 2 --memory-mib 2048 --backend sqlite --wide --orders G --ephemeral-data --capture-mib 32 --fetch-kib 4160
python benchmarks/runner/offset_restart.py --fetch-kib 4160 --move --profile-g --pickup
python benchmarks/runner/opt_report.py
```

The last command outputs tables from saved data without launching Docker. For offsets, replace `--backend sqlite` with `--backend offsets`, and when checking restart, remove `--profile-g`. To stop at half the file, remove `--pickup`.
