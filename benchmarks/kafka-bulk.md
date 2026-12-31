# Kafka, checking expanded groups with SQLite FULL

[Conditions](backends.md) · [First B](evidence/backends.jsonl) · [Other runs](evidence/kafka-bulk.jsonl) · [Calculation](runner/kafka_bulk_report.py)

Two dimensions B and one F. The first control is taken from the series of journal logs. Then came other modes and separately F, B. The second F is excluded due to coordinator failure and manual client restart. One partition, 1000 × 1 MiB, 2 CPU and 2048 MiB per role. In B, capture limits are 32 files and 16 MiB, reception is 16 workers, 64 records, 16 MiB. In F respectively 64 files and 64 MiB, 32 workers, 128 records, 40 MiB.

| Profile | Seconds | MiB/s | CPU, s | RSS sent/received, MiB | Average capture group | Average receipt group | COMMIT SQL sender/receiver | Log of send/receive, s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| B | 85.412 | 11.71 | 13.63 | 23.12 / 71.61 | 15.87 | 14.38 | 286 / 224 | 50.27 / 13.77 |
| F | 105.899 | 9.44 | 13.81 | 21.85 / 70.77 | 62.50 | 15.83 | 172 / 197 | 69.86 / 20.30 |
| B | 103.906 | 9.62 | 14.54 | 22.55 / 70.52 | 15.87 | 14.97 | 293 / 223 | 63.50 / 27.32 |

Median of two values B — 94.659 s, F — 105.899 s. Time change 100 × (F / B − 1) = +11.87%. Receipt is averaged only across parallel groups. In each run, 1000 files, 1001 confirmations with warm-up, 1000 build synchronizations, and 1000 delivery synchronizations are checked, without session repetitions. Preliminary comparison. For F, only one standard run is provided.

## Read pause and queue size

[Initial measurements](evidence/kafka-fetch.jsonl). A separate series on build `fba589b56ab2`. B — standard groups, queue 16 MiB, pause 1000 ms. G changes pause only to 10 ms. H — groups F, queue 40 MiB, pause 10 ms. Pause applies when queue is filled, see [librdkafka settings](https://raw.githubusercontent.com/confluentinc/librdkafka/master/CONFIGURATION.md). Client and broker limits are the same as above.

| Profile | Seconds | MiB/s | CPU, s | RSS sent/received, MiB | Average receipt group | Waiting for poll receipt, s | Log of send/receive, s | Build sync, ms/call | Sync delivery, ms/call |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| G | 80.065 | 12.49 | 16.05 | 21.45 / 68.61 | 14.91 | 1.68 | 44.54 / 27.46 | 306.84 | 268.07 |
| H | 86.842 | 11.52 | 14.76 | 22.14 / 137.13 | 31.22 | 1.60 | 63.72 / 23.59 | 796.38 | 739.84 |
| B | 101.822 | 9.82 | 14.46 | 21.78 / 70.31 | 14.35 | 2.06 | 57.73 / 28.53 | 416.98 | 325.75 |
| B | 95.185 | 10.51 | 14.42 | 22.62 / 70.52 | 14.63 | 1.48 | 51.25 / 23.38 | 462.65 | 357.05 |
| H | 83.560 | 11.97 | 14.25 | 22.33 / 137.94 | 31.22 | 4.22 | 64.27 / 14.26 | 1204.79 | 704.87 |
| G | 85.276 | 11.73 | 14.56 | 22.84 / 70.32 | 14.91 | 1.97 | 49.96 / 17.58 | 423.33 | 364.02 |

Synchronization occurs on average every 1000 calls of each type. Parallel waits overlap. The same integrity and acknowledgment conditions checked as in the first series.

Medians of two rounds GHB and BHG. Time change = 100 × (median profile / median B − 1). RSS — median of peaks by role. CPU — median of sum of times of two client containers.

| Profile | Seconds | KB | CPU, s | RSS sent, MiB | RSS received, MiB |
|---|---:|---:|---:|---:|---:|
| B | 98.504 | +0.00% | 14.44 | 22.20 | 70.42 |
| G | 82.670 | -16.07% | 15.30 | 22.15 | 69.46 |
| H | 85.201 | -13.50% | 14.51 | 22.23 | 137.54 |

Both configured profiles are faster than B in each round. G and H have swapped places, and a stable advantage of one over the other is not established. The poll time differs less than the total transfer time. The entire effect cannot be attributed to reduced Kafka waiting time. The cost of file and journal synchronizations has noticeably changed.
