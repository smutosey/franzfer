# Kafka · optimization check

[Data](evidence/optimization.jsonl) · [Calculation](runner/opt_report.py)

One partition and one receiver. 2 CPUs and 2048 MiB allocated per role without swap. Time from first publication to verification of all SHA-256. A dash indicates absence of measurement.

| Run | A set | SHA binary | Mode | Capture, MiB | Fetch, KiB | Time, s | Strictly | Correct at the end | TCP RX, MiB | Fetch / partial |
|---|---|---|---|---:|---:|---:|---|---:|---:|---:|
| base1 | half | b7f9c088 | SQLite | 16 | standard | 9.905 | yes | 500/500 | 530.19 | — |
| wide1 | half | b7f9c088 | SQLite | 32 | standard | 24.757 | yes | 500/500 | 985.30 | — |
| off1 | half | b7f9c088 | offsets | 32 | standard | 16.817 | yes | 500/500 | 986.30 | — |
| o1024 | half | 718a2607 | offsets | 32 | 1024 | 11.155 | yes | 500/500 | 931.67 | 1069 / 856 |
| o1088 | half | 718a2607 | offsets | 32 | 1088 | 29.122 | yes | 500/500 | 532.18 | 550 / 481 |
| o4160 | half | 718a2607 | offsets | 32 | 4160 | 23.407 | yes | 500/500 | 509.34 | 191 / 118 |
| s321 | half | 718a2607 | SQLite | 32 | 4160 | 17.822 | yes | 500/500 | 507.46 | 540 / 85 |
| s161 | half | 718a2607 | SQLite | 16 | 4160 | 24.961 | yes | 500/500 | 504.13 | 1027 / 27 |
| s162 | half | 2bc42461 | SQLite | 16 | 4160 | 29.284 | yes | 500/500 | 504.36 | 1103 / 22 |
| s322 | half | 2bc42461 | SQLite | 32 | 4160 | 22.985 | yes | 500/500 | 508.82 | 273 / 109 |
| o4160b | half | 2bc42461 | offsets | 32 | 4160 | 22.811 | yes | 500/500 | 509.22 | 197 / 116 |
| o1024b | half | 2bc42461 | offsets | 32 | 1024 | 25.053 | yes | 500/500 | 970.77 | 1040 / 934 |
| s1024 | half | 2bc42461 | SQLite | 32 | 1024 | 28.557 | yes | 500/500 | 985.30 | 1037 / 963 |
| wide2 | half | b7f9c088 | SQLite | 32 | standard | 30.195 | yes | 500/500 | 985.30 | — |

## Resource consumption

Sender, then receiver. CPU in kernel seconds, RSS and block I/O in MiB. Snapshots cover measurement and observation of delivery up to individual receipt acknowledgments. Peak RSS since process start.

| Run | CPU | RSS peak | Reading | Entry | CPU limitation, s |
|---|---:|---:|---:|---:|---:|
| base1 | 2.63 / 3.13 | 21.66 / 54.01 | 0.00 / 0.00 | 8.09 / 507.60 | 0.00 / 0.00 |
| wide1 | 2.50 / 3.56 | 22.69 / 70.13 | 0.00 / 0.00 | 5.67 / 506.05 | 0.00 / 0.00 |
| off1 | 2.55 / 3.48 | 22.27 / 71.14 | 0.00 / 0.00 | 0.44 / 500.32 | 0.00 / 0.00 |
| o1024 | 2.40 / 3.40 | 22.52 / 71.17 | 0.00 / 0.00 | 0.44 / 500.31 | 0.00 / 0.00 |
| o1088 | 2.50 / 2.96 | 22.51 / 59.32 | 0.00 / 0.00 | 0.44 / 500.31 | 0.00 / 0.00 |
| o4160 | 2.51 / 2.78 | 22.32 / 61.33 | 0.00 / 0.00 | 0.44 / 500.31 | 0.00 / 0.00 |
| s321 | 2.45 / 2.83 | 22.52 / 67.77 | 0.00 / 0.00 | 5.78 / 506.12 | 0.00 / 0.00 |
| s161 | 2.59 / 2.99 | 22.76 / 60.77 | 0.00 / 0.00 | 7.25 / 506.63 | 0.00 / 0.00 |
| s162 | 2.58 / 2.98 | 22.50 / 72.24 | 0.00 / 0.00 | 7.27 / 506.63 | 0.00 / 0.00 |
| s322 | 2.45 / 2.85 | 22.73 / 65.65 | 0.00 / 0.00 | 6.27 / 506.05 | 0.00 / 0.00 |
| o4160b | 2.50 / 2.85 | 22.51 / 68.45 | 0.00 / 0.00 | 0.44 / 500.31 | 0.00 / 0.00 |
| o1024b | 2.50 / 3.53 | 22.38 / 71.63 | 0.00 / 0.00 | 0.44 / 500.31 | 0.00 / 0.00 |
| s1024 | 2.44 / 3.62 | 22.39 / 72.14 | 0.00 / 0.00 | 5.85 / 506.16 | 0.00 / 0.00 |
| wide2 | 2.45 / 3.60 | 22.39 / 69.94 | 0.00 / 0.00 | 5.79 / 506.11 | 0.00 / 0.00 |

## Franzfer intervals

Seconds by monotonic time. Overlaps within a stage are counted once. Stages may overlap with each other. The number of calls includes waiting for receipts after delivery.

| Run | Groups / position records | Capture | Publication | Receipts | Position | Receiving preparation | sync files | sync directories |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| base1 | 32 / 34 | 2.001 | 3.242 | 1.336 | 0.586 | 5.050 | 4.091 | 2.095 |
| wide1 | 16 / 36 | 2.163 | 3.209 | 3.732 | 8.250 | 17.223 | 15.141 | 3.813 |
| off1 | 16 / 36 | 5.746 | 4.327 | 0.142 | 0.004 | 13.918 | 12.062 | 3.356 |
| o1024 | 16 / 17 | 2.253 | 4.450 | 0.092 | 0.002 | 9.161 | 7.992 | 2.352 |
| o1088 | 16 / 18 | 5.575 | 4.953 | 0.107 | 0.002 | 16.265 | 13.888 | 14.059 |
| o4160 | 16 / 18 | 3.050 | 5.116 | 0.090 | 0.002 | 20.379 | 18.873 | 3.553 |
| s321 | 16 / 18 | 1.602 | 3.925 | 6.148 | 1.790 | 12.202 | 10.594 | 2.909 |
| s161 | 32 / 18 | 3.166 | 3.957 | 3.789 | 1.553 | 10.750 | 9.514 | 3.613 |
| s162 | 32 / 19 | 6.505 | 2.805 | 3.816 | 3.633 | 18.314 | 16.079 | 5.147 |
| s322 | 16 / 18 | 3.030 | 3.315 | 9.316 | 1.772 | 15.796 | 8.959 | 8.600 |
| o4160b | 16 / 18 | 2.793 | 3.984 | 0.095 | 0.002 | 19.639 | 18.355 | 3.426 |
| o1024b | 16 / 18 | 4.772 | 4.319 | 0.107 | 0.002 | 15.213 | 12.698 | 11.334 |
| s1024 | 16 / 18 | 4.575 | 3.003 | 4.533 | 1.012 | 18.326 | 16.492 | 4.568 |
| wide2 | 16 / 36 | 2.861 | 3.765 | 5.934 | 2.051 | 20.720 | 18.355 | 4.865 |
