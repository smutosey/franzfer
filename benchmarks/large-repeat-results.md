# Kafka · retry 3 × 1 GiB

[Conditions and Conclusions](large-repeat.md) · [Summary Data](evidence/large-repeat.jsonl) · [Calculation](runner/large_report.py) · [Previous Measurements](disk-results.md)

A — JVM, S — SQLite FULL, O — offsets. The number in the name of S and O denotes fetch in KiB. Both Franzfer modes move files on delivery. Time in seconds from first publication. A dash indicates absence of measurement. Throughput equals 3072 MiB divided by time to verify all SHA-256.

| Run | Build | Full size of all | All SHA | MiB/s | Last valid SHA | Correct at the end | Strictly | Observation |
|---|---|---:|---:|---:|---:|---:|---|---:|
| [A1](evidence/large-repeat/A1.json.gz) | e860795b | 156.781 | 156.781 | 19.59 | 156.781 | 3/3 | no | 163.115 |
| [A2](evidence/large-repeat/A2.json.gz) | e860795b | — | — | — | 123.331 | 2/3 | no | 420.125 |
| [S1024](evidence/large-repeat/S1024.json.gz) | 2bc42461 | 59.319 | 59.319 | 51.79 | 59.319 | 3/3 | yes | 60.134 |
| [S4160](evidence/large-repeat/S4160.json.gz) | 2bc42461 | 58.798 | 58.798 | 52.25 | 58.798 | 3/3 | yes | 59.515 |
| [O1024](evidence/large-repeat/O1024.json.gz) | 2bc42461 | 59.990 | 59.990 | 51.21 | 59.990 | 3/3 | yes | 60.777 |
| [O4160](evidence/large-repeat/O4160.json.gz) | 2bc42461 | 68.266 | 68.266 | 45.00 | 68.266 | 3/3 | yes | 69.107 |

## Check each file

Early read numbers and incorrect SHA values pertain to observations. A repeated check of the same file may generate multiple events.

| Run | Name | Full size, with | First correct SHA, with | Well, 1 GiB | Wrong SHA at full length |
|---|---|---:|---:|---:|---:|
| A1 | synthetic-000000.enc | 156.781 | 156.781 | 22 | 0 |
| A1 | synthetic-000001.enc | 87.965 | 87.965 | 18 | 0 |
| A1 | synthetic-000002.enc | 88.961 | 88.961 | 16 | 0 |
| A2 | synthetic-000000.enc | — | — | 0 | 0 |
| A2 | synthetic-000001.enc | 123.331 | 123.331 | 17 | 0 |
| A2 | synthetic-000002.enc | 120.332 | 120.332 | 39 | 0 |
| S1024 | synthetic-000000.enc | 59.319 | 59.319 | 0 | 0 |
| S1024 | synthetic-000001.enc | 30.596 | 30.596 | 0 | 0 |
| S1024 | synthetic-000002.enc | 46.519 | 46.519 | 0 | 0 |
| S4160 | synthetic-000000.enc | 58.798 | 58.798 | 0 | 0 |
| S4160 | synthetic-000001.enc | 24.161 | 24.161 | 0 | 0 |
| S4160 | synthetic-000002.enc | 48.649 | 48.649 | 0 | 0 |
| O1024 | synthetic-000000.enc | 59.990 | 59.990 | 0 | 0 |
| O1024 | synthetic-000001.enc | 15.953 | 15.953 | 0 | 0 |
| O1024 | synthetic-000002.enc | 46.956 | 46.956 | 0 | 0 |
| O4160 | synthetic-000000.enc | 68.266 | 68.266 | 0 | 0 |
| O4160 | synthetic-000001.enc | 30.946 | 30.946 | 0 | 0 |
| O4160 | synthetic-000002.enc | 52.043 | 52.043 | 0 | 0 |

## Franzfer receiver move checks

Call counters after warm-up.

| Run | move_on_delivery | sync build | SHA of distribution | Copying | sync second copy |
|---|---|---:|---:|---:|---:|
| S1024 | true | 3 | 3 | 0 | 0 |
| S4160 | true | 3 | 3 | 0 | 0 |
| O1024 | true | 3 | 3 | 0 | 0 |
| O4160 | true | 3 | 3 | 0 | 0 |

## Sender and receiver resources

Sender first, then receiver. CPU measured in core-seconds by cgroup, RSS — peak process size from startup. Reading and writing via /proc process, traffic over interfaces excluding loopback. Resource window includes waiting for changes after the last SHA.

| Run | Window, s | CPU, s | CPU, % of one core | RSS, MiB | Reading, MiB | Entry, MiB | TX / RX¹, MiB | CPU limitation, s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A1 | 163.12 / 163.14 | 32.13 / 56.24 | 19.70 / 34.47 | 587.32 / 1222.39 | 18.81 / 6317.08 | 3072.38 / 9209.04 | 4121.90 / 4451.49 | 21.97 / 2.35 |
| A2 | 420.12 / 420.13 | 36.60 / 37.50 | 8.71 / 8.93 | 484.74 / 1220.20 | 23.47 / 4245.83 | 3072.45 / 6731.48 | 4400.17 / 3649.03 | 16.00 / 1.45 |
| S1024 | 60.09 / 60.09 | 8.75 / 17.04 | 14.56 / 28.36 | 31.09 / 69.49 | 0.00 / 2237.05 | 1.77 / 3073.02 | 3085.45 / 6201.55 | 0.00 / 0.00 |
| S4160 | 59.50 / 59.51 | 6.81 / 10.61 | 11.44 / 17.82 | 30.86 / 56.43 | 0.00 / 2016.56 | 1.81 / 3072.92 | 3082.83 / 3150.17 | 0.00 / 0.00 |
| O1024 | 60.74 / 60.74 | 8.64 / 16.53 | 14.22 / 27.22 | 30.53 / 68.40 | 0.09 / 2047.50 | 1.50 / 3072.66 | 3091.03 / 6200.08 | 0.00 / 0.00 |
| O4160 | 69.04 / 69.03 | 11.29 / 11.39 | 16.35 / 16.50 | 31.22 / 55.24 | 0.09 / 3034.52 | 1.51 / 3072.52 | 3101.61 / 3149.88 | 0.00 / 0.00 |

Outgoing traffic from sender and incoming traffic to receiver, including operational exchange.

## Franzfer · intervals until checking all SHA, with

Within one column intersection, the count is performed once. Different columns may intersect. TCP RX is measured on Kafka sockets with fixed sockets, including TLS.

| Run | Capture | SHA of the source | Publication | Poll reception | Recording parts | sync file | SHA of distribution | TCP RX, MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| S1024 | 5.048 | 2.153 | 8.745 | 16.830 | 23.834 | 12.330 | 1.785 | 6163.32 |
| S4160 | 2.480 | 1.941 | 6.827 | 6.942 | 15.067 | 25.820 | 1.808 | 3130.26 |
| O1024 | 15.042 | 1.882 | 11.191 | 22.239 | 13.723 | 18.123 | 1.704 | 6161.81 |
| O4160 | 10.168 | 1.959 | 19.243 | 10.554 | 29.863 | 16.756 | 1.928 | 3130.19 |

## Sender status record, s

The intersection includes the time when, in parallel with logging or publication fixation, the receiver was writing or synchronizing content.

| Run | Log capture | Publication fixation | Receipts | Intersection |
|---|---:|---:|---:|---:|
| S1024 | 10.439 | 14.501 | 0.708 | 21.825 |
| S4160 | 10.393 | 10.238 | 2.942 | 16.075 |
| O1024 | 0.000 | 0.001 | 0.001 | 0.000 |
| O4160 | 0.000 | 0.001 | 0.001 | 0.001 |

## Stage counters until receipt acquisition

Sum of call durations in seconds, including time after checking the last file. Stages may overlap. In each pair, sender first, then receiver. Previously — build 9628b198 with move on delivery.

| Run | Kafka sending | Journal | Poll reception | sync file | SHA of distribution | Fetch requests | rxpartial |
|---|---:|---:|---:|---:|---:|---:|---:|
| Previously S | 13.824 | 32.097 / 1.627 | 36.154 | 8.111 | 16.463 | — | — |
| Previously O | 20.651 | 0.005 / 0.006 | 29.290 | 37.386 | 8.983 | — | — |
| S1024 | 8.160 | 25.914 / 0.425 | 18.321 | 12.330 | 1.785 | 6172 | 6137 |
| S4160 | 6.709 | 27.242 / 5.087 | 8.299 | 25.820 | 1.808 | 839 | 755 |
| O1024 | 11.069 | 0.004 / 0.004 | 23.784 | 18.123 | 1.704 | 6170 | 6134 |
| O4160 | 18.906 | 0.005 / 0.005 | 12.181 | 16.756 | 1.928 | 839 | 754 |

Fetch and rxpartial are taken from the latest available sample of librdkafka and include warm-up.

## Historical comparison with move on delivery

One run per combination. Time change equals 100 × (new / old − 1). Negative value means time reduction. Changed build, trace, and disk state.

| Run | Previously, 9628b198, s | Now, with | Change |
|---|---:|---:|---:|
| S1024 | 92.954 | 59.319 | -36.2% |
| S4160 | 92.954 | 58.798 | -36.7% |
| O1024 | 122.143 | 59.990 | -50.9% |
| O4160 | 122.143 | 68.266 | -44.1% |
