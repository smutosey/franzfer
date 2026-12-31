# Kafka · Move delivery and the send pipeline

[Conditions](disk.md) · [Counters](evidence/disk.jsonl) · [Calculation](runner/disk_report.py)

One run per line. Each role is allocated 2 CPU and 2048 MiB. CPU is summed over two clients, RSS reflects the process maximum. Record entry is an increment of the receiver container's record counter. The first 8 characters of SHA-256 denote the build.

| Test corpus | Build | Status | Delivery | Time, s | MiB/s | CPU, s | RSS sent/received, MiB | Record received, MiB |
|---|---|---|---|---:|---:|---:|---:|---:|
| 1000 × 1 MiB | 030d2acc | SQLite FULL | copy | 88.775 | 11.26 | 14.22 | 22.08 / 69.83 | 2015.57 |
| 1000 × 1 MiB | 030d2acc | SQLite FULL | move | 54.101 | 18.48 | 11.15 | 22.71 / 68.09 | 1016.30 |
| 1000 × 1 MiB | 030d2acc | offsets | move | 55.720 | 17.95 | 12.78 | 23.09 / 70.25 | 1000.00 |
| 3 × 1 GiB | fba589b5 | SQLite FULL | copy | 210.945 | 14.56 | 25.92 | 23.29 / 66.30 | 6144.42 |
| 3 × 1 GiB | 030d2acc | SQLite FULL | move | 108.187 | 28.40 | 26.06 | 30.24 / 65.96 | 3072.37 |
| 3 × 1 GiB | 9628b198 | SQLite FULL | copy | 203.909 | 15.07 | 28.44 | 29.53 / 63.64 | 6144.40 |
| 3 × 1 GiB | 9628b198 | SQLite FULL | move | 92.954 | 33.05 | 23.79 | 31.07 / 67.14 | 3072.41 |
| 3 × 1 GiB | 9628b198 | offsets | move | 122.143 | 25.15 | 25.43 | 29.91 / 66.18 | 3072.00 |

## Stages, seconds

Timers overlap. This is especially noticeable during parallel synchronization of small files. The sum of waiting times for several threads may exceed the total experiment duration.

| Test corpus | Build | Status | Delivery | Hashing the source | Kafka sending | Sender journal | Poll received. | Synchronous build | Copying | Synchronized copies | SHA of distribution | Receiver journal |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 × 1 MiB | 030d2acc | SQLite FULL | copy | 0.612 | 7.190 | 54.836 | 1.371 | 340.860 | 0.773 | 342.013 | 1.237 | 25.244 |
| 1000 × 1 MiB | 030d2acc | SQLite FULL | move | 0.767 | 5.404 | 33.937 | 1.946 | 289.151 | 0.000 | 0.000 | 0.603 | 13.167 |
| 1000 × 1 MiB | 030d2acc | offsets | move | 0.782 | 9.204 | 0.265 | 1.850 | 472.414 | 0.000 | 0.000 | 0.618 | 0.403 |
| 3 × 1 GiB | fba589b5 | SQLite FULL | copy | 35.765 | 20.024 | 42.699 | 59.056 | 19.172 | 45.794 | 16.997 | 4.503 | 10.731 |
| 3 × 1 GiB | 030d2acc | SQLite FULL | move | 10.174 | 11.404 | 33.600 | 53.516 | 8.777 | 0.000 | 0.000 | 3.206 | 2.444 |
| 3 × 1 GiB | 9628b198 | SQLite FULL | copy | 33.922 | 8.911 | 17.079 | 42.099 | 18.151 | 52.068 | 30.072 | 5.137 | 1.154 |
| 3 × 1 GiB | 9628b198 | SQLite FULL | move | 8.025 | 13.824 | 32.097 | 36.154 | 8.111 | 0.000 | 0.000 | 16.463 | 1.627 |
| 3 × 1 GiB | 9628b198 | offsets | move | 13.244 | 20.651 | 0.005 | 29.290 | 37.386 | 0.000 | 0.000 | 8.983 | 0.006 |

## Time change with move on delivery and SQLite FULL

* many — 100 × (move / copy − 1) = -39.06% on one build.
* large — 100 × (move / copy − 1) = -54.41% on one build.

All lines have been verified for outputs, confirmations including warm-up, absence of session repeats within the measured interval after warm-up, build synchronization and SHA-256 checks prior to delivery of each file. For move delivery, zero copies and second-copy synchronizations have been verified.
