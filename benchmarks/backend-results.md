# Comparison of Franzfer state modes

[Conditions and limitations](backends.md) · [JSONL Results](evidence/backends.jsonl) · [Recalculation](runner/backend_report.py)

One run per combination. Comparison based on time until last sync. Change in time relative to SQLite for one transport. CPU and logging are aggregated across two clients. The Valkey server is separated.

## Kafka, 1000 × 1 MiB

| Client / journal | Seconds | MiB/s | To SQLite | CPU, s | Sender RSS, MiB | Receiver RSS, MiB | Entry, MiB | Strictly |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| JVM | 52.694 | 18.977 | -38.31% | 48.206 | 445.29 | 946.05 | 4000.18 | no |
| SQLite | 85.412 | 11.708 | +0.00% | 13.631 | 23.12 | 71.61 | 2033.56 | yes |
| Fjall | 91.125 | 10.974 | +6.69% | 14.080 | 26.14 | 73.92 | 2005.70 | yes |
| Valkey AOF | 99.012 | 10.100 | +15.92% | 13.928 | 23.32 | 70.96 | 2000.00 | yes |
| Valkey RAM | 86.579 | 11.550 | +1.37% | 14.187 | 22.89 | 71.84 | 2000.00 | yes |
| Offsets | 77.726 | 12.866 | -9.00% | 14.167 | 22.60 | 71.67 | 2000.00 | yes |

## S3 Claim Check, 1000 × 1 MiB

| Client / journal | Seconds | MiB/s | To SQLite | CPU, s | Sender RSS, MiB | Receiver RSS, MiB | Entry, MiB | Strictly |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| SQLite | 153.055 | 6.534 | +0.00% | 14.274 | 56.90 | 43.54 | 2039.23 | yes |
| Fjall | 147.147 | 6.796 | -3.86% | 14.461 | 63.52 | 46.07 | 2007.23 | yes |
| Valkey AOF | 144.276 | 6.931 | -5.74% | 14.263 | 59.14 | 42.22 | 2000.01 | yes |
| Valkey RAM | 133.039 | 7.517 | -13.08% | 14.120 | 55.76 | 44.32 | 2000.02 | yes |
| Offsets | 128.352 | 7.791 | -16.14% | 14.132 | 59.88 | 42.58 | 2000.00 | yes |

## S3 Claim Check, 10 × 1 MiB

| Client / journal | Seconds | MiB/s | To SQLite | CPU, s | Sender RSS, MiB | Receiver RSS, MiB | Entry, MiB | Strictly |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| SQLite | 0.454 | 22.039 | +0.00% | 0.217 | 37.05 | 33.40 | 20.21 | yes |
| Fjall | 1.620 | 6.174 | +256.95% | 0.220 | 36.34 | 34.83 | 20.09 | yes |
| Valkey AOF | 2.375 | 4.211 | +423.43% | 0.213 | 38.07 | 33.21 | 20.00 | yes |
| Valkey RAM | 0.526 | 19.021 | +15.86% | 0.215 | 34.76 | 31.80 | 20.00 | yes |
| Offsets | 1.670 | 5.988 | +268.05% | 0.216 | 38.21 | 33.30 | 20.00 | yes |

JVM, observer events during the transfer of 1000 files — corrupt = 26, late_fix = 21, duplicate = 3. By the end of the test, all filenames had passed verification.

## Valkey server

| Profile | Mode | Transport | Window, s | CPU, s | Memory at the end, MiB | Peak at startup, MiB |
|---|---|---|---:|---:|---:|---:|
| smoke | Valkey AOF | C | 6.72 | 0.044 | 34.17 | 34.51 |
| smoke | Valkey RAM | C | 3.19 | 0.039 | 9.92 | 9.96 |
| many | Valkey AOF | B | 107.59 | 0.306 | 38.88 | 39.13 |
| many | Valkey RAM | B | 92.79 | 0.341 | 11.22 | 11.22 |
| many | Valkey AOF | C | 151.73 | 0.444 | 26.46 | 39.13 |
| many | Valkey RAM | C | 141.10 | 0.283 | 14.25 | 14.26 |

## Stages, 1000 × 1 MiB

Timer sums in seconds. Network exchange in MiB. Parallel operation events overlap.

| Mode | Transport | Role | Journal | COMMIT SQL | KV change preservation | Synchronize directories | CPU, s | RX | TX |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| JVM | A | gateway | — | — | — | — | 35.212 | 15.15 | 1351.32 |
| JVM | A | archive | — | — | — | — | 12.994 | 1356.43 | 4.02 |
| SQLite | B | gateway | 50.267 | 37.467 | 0.000 | 10.436 | 4.998 | 4.56 | 1006.60 |
| SQLite | B | archive | 13.774 | 9.518 | 0.000 | 11.043 | 8.633 | 1987.65 | 9.58 |
| Offsets | B | gateway | 0.382 | 0.004 | 0.000 | 18.467 | 5.387 | 4.64 | 1006.79 |
| Offsets | B | archive | 0.362 | 0.001 | 0.000 | 14.011 | 8.780 | 2002.74 | 9.43 |
| Valkey AOF | B | gateway | 68.443 | 0.001 | 68.248 | 8.217 | 5.147 | 4.64 | 1006.74 |
| Valkey AOF | B | archive | 23.027 | 0.001 | 22.533 | 15.350 | 8.781 | 1987.64 | 9.53 |
| Fjall | B | gateway | 39.492 | 0.001 | 39.294 | 16.705 | 5.184 | 4.65 | 1006.72 |
| Fjall | B | archive | 16.139 | 0.001 | 15.693 | 14.165 | 8.897 | 1987.67 | 9.52 |
| Valkey RAM | B | gateway | 0.650 | 0.003 | 0.341 | 16.667 | 5.354 | 4.59 | 1006.66 |
| Valkey RAM | B | archive | 0.468 | 0.001 | 0.101 | 21.711 | 8.833 | 2002.78 | 9.55 |
| Offsets | C | gateway | 0.270 | 0.001 | 0.000 | 5.394 | 4.558 | 3.20 | 1007.62 |
| Offsets | C | archive | 0.714 | 0.002 | 0.000 | 37.217 | 9.574 | 1008.90 | 3.90 |
| Valkey AOF | C | gateway | 37.955 | 0.001 | 37.651 | 9.295 | 4.708 | 3.22 | 1007.98 |
| Valkey AOF | C | archive | 34.900 | 0.001 | 34.260 | 25.962 | 9.556 | 1008.91 | 3.93 |
| Fjall | C | gateway | 31.959 | 0.001 | 31.648 | 6.303 | 4.814 | 3.21 | 1008.13 |
| Fjall | C | archive | 28.926 | 0.001 | 28.278 | 24.349 | 9.647 | 1008.64 | 3.90 |
| Valkey RAM | C | gateway | 0.431 | 0.001 | 0.136 | 5.505 | 4.712 | 3.25 | 1007.95 |
| Valkey RAM | C | archive | 0.803 | 0.002 | 0.143 | 39.113 | 9.408 | 1008.92 | 3.90 |
| SQLite | C | gateway | 34.056 | 27.040 | 0.000 | 5.541 | 4.752 | 3.39 | 1007.77 |
| SQLite | C | archive | 34.658 | 24.276 | 0.000 | 27.299 | 9.522 | 1009.07 | 3.98 |

## Transfer and delivery, 1000 × 1 MiB

Timer sums, ms per call. Synchronize files as well, compare rows by column, without summing parallel expectations.

| Mode | Transport | Capture | Kafka message sending | S3 PUT | S3 GET | Build sync | ms/call | Sync delivery | ms/call | Copying | Delivery check |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| SQLite | B | 15.450 | 5.736 | — | — | 374.999 | 375.00 | 449.984 | 449.98 | 1.140 | 1.096 |
| Offsets | B | 27.891 | 5.800 | — | — | 319.494 | 319.49 | 468.329 | 468.33 | 1.349 | 0.975 |
| Valkey AOF | B | 13.258 | 5.923 | — | — | 398.530 | 398.53 | 446.203 | 446.20 | 3.089 | 1.592 |
| Fjall | B | 23.890 | 4.044 | — | — | 334.963 | 334.96 | 509.554 | 509.55 | 0.914 | 1.286 |
| Valkey RAM | B | 36.287 | 5.521 | — | — | 380.349 | 380.35 | 356.560 | 356.56 | 1.617 | 1.262 |
| Offsets | C | 12.185 | 0.443 | 1582.556 | 31.689 | — | — | 354.575 | 354.58 | 1.125 | 1.303 |
| Valkey AOF | C | 13.981 | 0.473 | 1270.450 | 39.366 | — | — | 472.476 | 472.48 | 0.898 | 2.041 |
| Fjall | C | 10.111 | 0.550 | 1452.612 | 37.969 | — | — | 454.541 | 454.54 | 0.747 | 1.349 |
| Valkey RAM | C | 11.824 | 0.480 | 1648.158 | 32.919 | — | — | 386.711 | 386.71 | 0.843 | 1.601 |
| SQLite | C | 9.566 | 0.417 | 1509.205 | 34.419 | — | — | 432.139 | 432.14 | 0.830 | 1.345 |
