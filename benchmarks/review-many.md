# Kafka load test · 1,000 × 1 MiB

[Review findings and fixes](../docs/validation/rust-review.md#final-kafka-review) · [Run evidence](evidence/review-many.jsonl) · [Metric calculation](runner/paired.py) · [Runner](runner/paired.py)

## Result

Each of the nine runs eventually returned a matching SHA-256 for all 1,000 files. Only the six Franzfer runs passed the strict observer. On this host the final build used 43.3% less median elapsed time and 78.7% less combined client CPU time than JVM. The final block followed the paired runs. Timing variation and the different archive policies limit what these results can establish.

| Build | SHA-256 prefix | Median s | Range s | MiB/s | File p95 s | Strict pass |
|---|---|---:|---:|---:|---:|---:|
| JVM | `e860795bd3a3` | 35.422 | 30.079–41.139 | 28.23 | 35.343 | 0/3 |
| Franzfer before review | `1fabdfd46706` | 20.203 | 17.687–22.897 | 49.50 | 19.837 | 3/3 |
| Franzfer after review | `67df68326a08` | 20.074 | 19.696–24.074 | 49.82 | 19.474 | 3/3 |

| Build | CPU s | Send CPU s | Receive CPU s | Send peak RSS MiB | Receive peak RSS MiB | Send TX MiB | Receive RX MiB | Client writes MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| JVM | 46.47 | 34.76 | 11.71 | 512.4 | 734.9 | 1351.2 | 1355.5 | 4001.7 |
| Franzfer before review | 10.20 | 4.77 | 5.39 | 21.9 | 54.7 | 1006.3 | 1012.5 | 1031.2 |
| Franzfer after review | 9.92 | 4.65 | 5.27 | 21.9 | 56.6 | 1006.2 | 1012.1 | 1027.4 |

The [JVM configuration](runner/legacy.py) archives on both ends. Franzfer retains its private sender spool and moves the verified receiver file into the destination, without a second archive or receipt topics. The comparison covers these two deployments. It cannot isolate the effect of implementation language or encoding. The single partition does not measure the multi-partition checkpoint improvement.

## Integrity and run order

| Run | Build | Elapsed s | CPU s | Send peak RSS MiB | Receive peak RSS MiB | Names with mismatch | Verified short reads | Reobservations |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | JVM | 30.079 | 47.49 | 512.4 | 610.6 | 56 | 107 | 11 |
| 2 | Franzfer before review | 17.687 | 10.36 | 21.9 | 52.7 | 0 | 0 | 0 |
| 3 | Franzfer before review | 20.203 | 10.20 | 21.9 | 54.7 | 0 | 0 | 0 |
| 4 | JVM | 35.422 | 46.47 | 506.2 | 734.9 | 42 | 46 | 8 |
| 5 | JVM | 41.139 | 45.95 | 570.9 | 777.6 | 34 | 37 | 5 |
| 6 | Franzfer before review | 22.897 | 10.09 | 21.9 | 56.7 | 0 | 0 | 0 |
| 7 | Franzfer after review | 24.074 | 9.90 | 22.3 | 53.7 | 0 | 0 | 0 |
| 8 | Franzfer after review | 19.696 | 10.18 | 21.9 | 58.6 | 0 | 0 | 0 |
| 9 | Franzfer after review | 20.074 | 9.92 | 21.8 | 56.6 | 0 | 0 | 0 |

The [observer](../tests/acceptance/observer.py) reads the destination only. It samples visible files, including changes to previously read names. For JVM, 56 + 42 + 34 = 132 file occurrences across 3,000 attempts had an early mismatch. All 107 + 46 + 37 = 190 short reads matched SHA-256 of the corresponding reference prefix, as checked by [read_trial](runner/native_many.py). Each affected name later passed. Repeat observations of an already valid name do not establish another delivery. The observer retains the last digest per name. It does not provide a separate inventory after consumer pickup.

## Franzfer timers

Median seconds per run, from the client's phase counters. Some phases overlap. Sender publication includes Kafka waits. Publication recording is the grouped journal acknowledgment. The receiver prepares files concurrently. The values in a row must not be added together to estimate elapsed time.

| Build | Claim | Capture | Save plan | Publish | Record publication | Check space | Prepare wave | Publish wave | Positions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Franzfer before review | 1.764 | 5.337 | 1.336 | 7.838 | 2.141 | 0.002 | 9.721 | 8.449 | 0.391 |
| Franzfer after review | 3.521 | 3.686 | 1.869 | 5.926 | 3.562 | 0.002 | 11.815 | 6.208 | 0.504 |

## Reproduction and limits

- Existing Docker Linux lab, one shared local Kafka broker with mTLS, isolated topic and group per run, one sender and one receiver. The [matched runner](runner/matched.py) verifies the cgroup limits of 2 CPUs and 2,048 MiB per client with swap disabled. JVM uses a 1,024 MiB maximum heap. The observer and broker are outside those quotas.
- [Inputs](runner/scenarios.py) use seed 41. The same 1,048,576,000-byte corpus was synchronized before warm-up in each trial. The manifest SHA-256 was `196c717aef37f6696bc6cc5cd5c1d3d1a1fded7fc45176b9acfe3f68ffa63217`. The [worker](runner/matched_worker.py) synchronizes both variants before measurement. Start and warm-up are excluded.
- Franzfer is the locked Linux Kafka release with the valkey-tls client feature. The standard configuration uses SQLite FULL, up to 32 files and 16 MiB per capture group, 16 receiver workers and move on delivery. Trace instrumentation is disabled during timing. The current [JVM JAR](runner/legacy.md) was hash-checked before each trial.
- First block ran JVM and the pinned pre-review build in AB, BA, AB order while agents reviewed source files. A separate three-run block used the rebuilt Franzfer binary after the changes passed tests. No compilation or other client pair ran during a measured interval. These are small local samples. Keep the two binary hashes separate.
- Elapsed time spans the first input publication through the first correct read of every delivered file. It excludes the 0.5 s settle period, later status checks and final Kafka acknowledgment waits. Strict failures remain in elapsed-time comparisons. File p95 is the 950th sorted per-file interval. Rate equals 1,000 MiB divided by median elapsed seconds. Percentage reduction equals 100 × (1 − final median / JVM median).
- [Resource counters](runner/client_usage.py) bracket the measurement including settlement and sampling overhead. CPU is the sum of both cgroup usage deltas per trial before taking medians. RSS is each process's lifetime high-water mark, including startup. Network counters are non-loopback container deltas. Writes are process I/O counters, not physical drive traffic. Medians are taken independently by column.
- Follow the [runner instructions](runner/README.md#paired-kafka-release-review). Recalculate with `python -B benchmarks/runner/paired.py --report benchmarks/evidence/review-many.jsonl`. Historical [direct journal measurements](native-many.md) used different builds and settings.
