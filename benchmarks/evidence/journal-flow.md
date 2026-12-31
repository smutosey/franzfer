# Output 128 files, only journal work

[Conditions and limitations](../journal-flow/README.md) · [Measurement protocol](journal-flow.csv) · [Recalculation](../journal-flow/report.py)

Time in milliseconds for the entire set. Medians per stage are calculated separately. Changes relative to SQLite are computed based on round-time ratios. For SQLite, client code time is measured. Other engines implement only part of its checks.

| Group | Engine | Round 1 | Round 2 | Round 3 | Round 4 | Median | Intentions | Delivery | Change | Faster than SQLite |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16 | sqlite | 281.274 | 225.838 | 557.870 | 86.633 | 253.556 | 140.426 | 113.131 | — | — |
| 16 | redb | 275.553 | 286.225 | 445.299 | 82.695 | 280.889 | 148.927 | 131.962 | -3.29% | 3/4 |
| 16 | fjall | 85.878 | 317.424 | 329.561 | 86.156 | 201.790 | 92.389 | 105.455 | -20.74% | 3/4 |
| 16 | valkey | 106.720 | 222.412 | 227.926 | 95.120 | 164.566 | 81.963 | 79.037 | -30.33% | 3/4 |
| 32 | sqlite | 57.006 | 74.887 | 105.401 | 94.516 | 84.701 | 48.550 | 33.166 | — | — |
| 32 | redb | 64.296 | 53.897 | 90.314 | 112.445 | 77.305 | 21.949 | 53.767 | -0.76% | 2/4 |
| 32 | fjall | 45.196 | 55.304 | 95.897 | 41.854 | 50.250 | 28.272 | 21.979 | -23.43% | 4/4 |
| 32 | valkey | 45.216 | 48.612 | 67.002 | 158.293 | 57.807 | 31.154 | 26.653 | -27.88% | 3/4 |
