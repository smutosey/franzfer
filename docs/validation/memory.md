# R8.8 · Memory measurement Franzfer

## Main profile with two senders and three receivers

[The default cache](../../benchmarks/evidence/k48-long.json) and [512 KiB with release every 5 s](../../benchmarks/evidence/k48-cache.json) were tested on one build dfb3b689 with external archive, SQLite FULL journal, and local collector. In each run, after warm-up, 60 series were executed. In this table, six processes including the control process are measured. With previously provided data, only five worker processes can be directly compared.

| Slice | RssAnon standard, KiB | RssAnon 512 KiB, KiB |
|---|---:|---:|
| Warm up | 28 140 | 27 540 |
| Series 10 | 29 544 | 28 732 |
| Series 30 | 30 344 | 29 512 |
| Series 60 | 31 404 | 30 488 |
| Simple 3 s | 31 404 | 30 488 |
| After restart | 25 260 | 23 056 |

Over the last 50 series, the increase equals (31404 − 29544) / 1024 = 1.82 MiB and (30488 − 28732) / 1024 = 1.71 MiB. On each of 61 slices, both experiments open 161 descriptors. On each run, there are altogether 621 publications, 932 responses including additional checks, and no retries after restart. A total of 5,520 received spans are recorded until the HTTP 503 test error. Experiment durations are 144.3 and 142.2 s from finished − started. These are short observations, and a stable plateau has not been achieved.

The slice after 3 s was made until the threshold of 5 s. In [a separate experiment](../../benchmarks/evidence/k48g-idle.json) on ef008422, after eight rain series, the `franzfer_memory_releases_total` metric reached one for each of the five worker processes from zero. The total anonymous memory dropped from 26 436 to 24 496 KiB, a reduction of (26 436 − 24 496) / 1 024 = 1.89 MiB. [Implementation](../../crates/franzfer-agent/src/memory.rs) releases SQLite pages and calls malloc_trim on Linux GNU. This experiment does not separate the contributions of the two actions and does not exclude leakage under prolonged load. The main memory settings remain unchanged.

Reproduction on smokec with [test sidecar](../../tests/acceptance/sidecar.py)

```sh
python -B tests/acceptance/sidecar.py --image franzfer:k48-current --rounds 8 --sender-archive --otel --crash-worker --small-cache --check-release --output .local/idle.json
```


In [a long series of Kafka](../../benchmarks/evidence/memory6.json) we managed to separately measure SQLite memory and pages that glibc may return to the OS. The SQLite cache explains a significant portion of the increase. The remainder after freeing requires observation. To check the impact of settings, below is a separate pair of runs on the same binary file.

## Checkpoints of five working processes

[The scenario](../../tests/acceptance/memory/study.py) warms up two routes with 10 files of 1 MiB each, then transmits 1,000 files of 10 KiB per round. Senders receive an equal share in each batch. Each round consists of four batches of 250. The first route has two subscribers, the second has one. The container has 2 CPU cores and 1 GiB. The table summarizes only five processes with constant PID. The control process is excluded. Columns show original units [metric](../../tests/acceptance/memory/agent.rs) and [SQLite counters](../../tests/acceptance/memory/journal.rs).

| Point in `study` | RssAnon, KiB | Page cache, B | SQLite, none | Occupied by glibc, B | Descriptors |
|---|---:|---:|---:|---:|---:|
| warm | 22 548 | 919 688 | 1 741 856 | 11 462 400 | 146 |
| batch-3 | 38 072 | 7 425 928 | 8 282 256 | 19 734 592 | 146 |
| batch-6 | 42 116 | 10 559 368 | 11 427 216 | 23 230 176 | 146 |
| idle, 15 seconds | 42 116 | 10 559 368 | 11 427 216 | 23 232 768 | 146 |
| release-pages | 42 116 | 71 048 | 1 337 136 | 13 106 688 | 146 |
| return-free | 29 248 | 92 808 | 1 337 136 | 13 107 024 | 146 |
| after-trim, after 6 session openings | 29 608 | 92 808 | 1 337 136 | 13 070 256 | 146 |

* After `PRAGMA shrink_memory` glibc usage decreased by (23 232 768 − 13 106 688) / 1 048 576 = 9.66 MiB. Free space inside the allocator increased. RssAnon remained unchanged.
* After `malloc_trim(0)` RssAnon decreased by (42116 − 29248) / 1024 = 12.57 MiB. Relative to warm-up, remaining amount is (29248 − 22548) / 1024 = 6.54 MiB. At this moment the number of threads increased from 70 to 75. It is impossible to allocate each component's share in the remainder based on these measurements.
* After six repeated Kafka openings and the same glibc cleanup, the memory usage shows 36 768 B less, RssAnon is 360 KiB higher. The number of descriptors remains stable, with the counter including the opening of its own /proc/self/fd. Repeated opening was initiated by a test without broker crashes.
* At idle point `cgroup.file` equals 78 704 640 B versus 7 196 672 B after warm-up. The counter applies to the entire container. It cannot be added to RSS as independent costs. SQLite page cache also falls within process memory counters.
* [A separate test](thread-memory.md) reproduces one 64-byte block `possibly lost` in the standard Rust library. This is a separate observation from [the fix for the held reference to the librdkafka queue](../../crates/vendor/rdkafka/PATCH.md).

## Settings comparison

One diagnostic binary file, identical Kafka settings and container limits. The `binary_sha256` field is the same in both JSONs. RSS anonymous sums are given in KiB.

| Point | [Built-in parameters](../../benchmarks/evidence/memory3base.json) | [512 KiB and release after 5 seconds](../../benchmarks/evidence/memory3.json) |
|---|---:|---:|
| Warm up | 24 088 | 24 276 |
| 1 010 files | 33 520 | 30 620 |
| 2 010 files | 36 444 | 31 036 |
| 3 010 files | 39 092 | 31 836 |
| After 15 seconds of downtime, until manual cleaning | 39 092 | 27 728 |
| After diagnostic release in both runs | 29 620 | 27 432 |

With 3 010 files, the difference is (39 092 − 31 836) / 39 092 = 18.6%. After idle time, (39 092 − 27 728) / 39 092 = 29.1%. At idle, SQLite uses 8 282 256 and 1 326 896 bytes respectively. Two parameters changed together. In this pair, their influence cannot be separated.

From warm-up to the third round, 107.453 − 3.078 = 104.375 s and 181.203 − 3.812 = 177.391 s respectively elapsed, including pauses and diagnostics. During the series with reduced cache on the same machine, other checks were performed. The difference in cache cannot be attributed to a single run under different conditions. Speed comparison requires a separate test under equal background load. Standard settings were left unchanged.

Settings for testing in your environment can be set individually. For a container with multiple processes, the first parameter applies to each process SQLite.

```sh
export FRANZFER__SQLITE_CACHE_KIB=512
export FRANZFER__MEMORY_IDLE_RELEASE_SECS=5
```

[Cache](../../crates/franzfer-state/src/memory.rs) is set as the target budget, full synchronization is preserved. [Release](../../crates/franzfer-agent/src/memory.rs) is executed once during idle time and is retried after journal operation. Page return via glibc is enabled only on Linux GNU. For tables in memory, this is not a history deletion mechanism. Both settings are optional. Cache reduction may affect the number of disk accesses. Default value selection requires comparing time and I/O.

## Reproduction

[Test environment preparation procedure](sidecar.md). Diagnostic build adds measurement commands to a temporary copy of the source code. Run `./tools/check/linux.ps1 -Command 'bash tests/acceptance/memory/build.sh'`, place file `/build/qa-memory` into the test Linux image named `/usr/bin/franzfer`. This image cannot be used for production load. In [build script](../../tests/acceptance/memory/build.sh) it is visible how test commands are isolated.

```sh
python tests/acceptance/sidecar.py --image franzfer:mem-qa --study --rounds 3 --output .local/memory3base.json
python tests/acceptance/sidecar.py --image franzfer:mem-qa --study --rounds 3 --small-cache --output .local/memory3.json
```

In [test](../../tests/acceptance/sidecar.py) after measurements, two additional batches of 10 files were sent, with a client restart in between. Over a long series, 10 + 6 × 1000 + 10 + 10 = 6030 files were sent. For three subscribers this is 3 × 3015 = 9045 deliveries. SHA-256s were verified in receiver directories and 3015 archived copies.

## Repeated Kafka disconnects on a single Linux receiver

The [K60 runner](../../benchmarks/runner/health_recovery.py) uses the existing smokec lab. To reproduce, run `.local/lab-venv/Scripts/python.exe -B benchmarks/runner/health_recovery.py --reconnect` with the release binary in the build volume. The receiver uses SQLite FULL, move on delivery, one receive worker and no receipts. Only its client-side TCP proxy drops connections. The broker and other clients remain online.

Round 0 warms the process. Each subsequent round cuts the active links, waits for HTTP 503 on `/ready` and a rejected reconnect, restores the proxy, then waits for HTTP 200 on `/ready`. Each batch contains two fresh transfer IDs with the same two 1 MiB payloads. After verifying both sizes and SHA-256 digests, the runner removes the outputs and waits six seconds before the idle measurement. A repeated delivery during this interval fails the check.

The [process metrics](../../crates/franzfer-agent/src/memory.rs) report RSS, anonymous memory, threads, SQLite allocations and idle cache releases. The runner counts descriptors separately in `/proc/<pid>/fd` and compares the full series names and labels against the initial sample. RSS includes anonymous memory. SQLite allocations can occupy these same pages and cannot be added to either figure.

The [K60 report](../../benchmarks/evidence/k60-reconnect.json) records the release executable SHA-256 from the running process, one sample on startup, samples at each outage and recovery, then samples on delivery and after idle. The `offsets` array contains producer acknowledgments. Consumer lag is unknown when `lag` is null, even when the local fetch queue is empty.

Run the same command with `--idle-release` added to reproduce the `release_3s` arm. Each arm uses a fresh route and a single receiver process throughout. The only tuning change is `memory_idle_release_secs = 3`. Both runs recorded 11 batches × 2 files = 22 verified deliveries each, with no repeat output during idle. All ten outages per run had HTTP 200 on `/live` and 503 on `/ready`. Each recovery returned 200 on both. The 593 series identities stayed constant. All 22 idle samples across the pair reported 25 open descriptors, 10 threads, an empty fetch queue and unknown consumer lag.

| Idle after round | Default RSS, KiB | Default anonymous, KiB | Release RSS, KiB | Release anonymous, KiB |
|---|---:|---:|---:|---:|
| 0 (warm-up) | 19,916 | 5,236 | 18,832 | 3,956 |
| 2 | 23,984 | 9,240 | 20,832 | 5,916 |
| 4 | 23,708 | 8,964 | 22,796 | 7,880 |
| 6 | 24,376 | 9,632 | 21,448 | 6,532 |
| 8 | 24,020 | 9,276 | 19,980 | 5,064 |
| 10 | 24,736 | 9,992 | 20,128 | 5,212 |

On build `66121616`, the default run lasted 82.141 s including warm-up and all idle intervals. Anonymous RSS after idle increased by 9,992 − 5,236 = 4,756 KiB. Of this, 9,240 − 5,236 = 4,004 KiB appeared during the first two recoveries. The next eight added 752 KiB net, with decreases at rounds 4 and 7. SQLite reported an increase of 357,112 − 348,376 = 8,736 bytes. Its reported allocation change alone cannot explain the change in resident memory.

The second run lasted 82.691 s and recorded 11 cache releases. Idle SQLite allocations stayed at 178,024 bytes. Anonymous RSS rose by 5,212 − 3,956 = 1,256 KiB from warm-up. At round 10 it was 9,992 − 5,212 = 4,780 KiB lower than in the default run. The two processes started at different baselines and both fluctuated. A single pair cannot establish a typical saving or justify a new default.

The [retry policy](../../crates/franzfer-agent/src/session.rs) resets after confirmed delivery. Compute recovery time from the receiver log as `recovered_ms[i] - pauses[i].unix_ms`. This includes the configured pause and session establishment. The default run recorded ten one-second delays and recovery intervals of 1,239–1,302 ms, median (1,243 + 1,245) / 2 = 1,244 ms. Each round made progress before the next outage. Continuous failures without progress need a separate backoff test.

With idle release, all ten delays were again one second. Recovery intervals ranged from 1,240 to 1,747 ms, median (1,242 + 1,243) / 2 = 1,242.5 ms. The two runs total 164.832 s. This short Linux test exercises the receiver on tmpfs with the exporter disabled. It cannot rule out slow leaks, attribute retained allocations to the Kafka library, separate SQLite page release from allocator trimming or predict resource use under sustained traffic in the target cluster.
