# Franzfer · identical CPU and memory limits

[Comparison conditions](../matched.md) · [Input data](matched.jsonl). Median is calculated only for completed batches, including batches with early-read errors. Median of paired changes equals 100 × (median of round-time ratios minus 1). For stages, medians of timer sums are provided; for group width, medians of per-launch averages are given. Receipt considers only groups with two or more files. Zero indicates the absence of such groups.

## smoke

| Client | 1, s | 2, s | 3, c | Median, sir | Strict success | Observer events |
|---|---:|---:|---:|---:|---:|---|
| JVM | 3.122 | 3.308 | 3.270 | 3.270 | 0/3 | corrupt × 1, late_fix × 1, duplicate × 2 |
| Kafka | 1.227 | 0.636 | 0.210 | 0.636 | 3/3 | — |
| S3 | 1.173 | 1.475 | 0.474 | 1.173 | 3/3 | — |

* Kafka relative to JVM · -80.79% per pair, faster in 3 out of 3.
* S3 relative to JVM · -62.41% per pair, faster in 3 out of 3.

| Client | Sender journal, s | Receiver journal, s | S3 upload, with | Files in the capture group | Files in the receipt group |
|---|---:|---:|---:|---:|---:|
| Kafka | 0.182 | 0.143 | 0.000 | 10.00 | 9.00 |
| S3 | 0.172 | 0.120 | 0.611 | 10.00 | 10.00 |

## small-1k

| Client | 1, s | 2, s | 3, c | Median, sir | Strict success | Observer events |
|---|---:|---:|---:|---:|---:|---|
| JVM | 25.079 | 25.061 | 25.368 | 25.079 | 2/3 | duplicate × 1 |
| Kafka | 9.756 | 8.332 | 8.067 | 8.332 | 3/3 | — |
| S3 | 13.702 | 13.271 | 14.327 | 13.702 | 3/3 | — |
| Kafka 64/32 | 6.511 | 6.422 | 5.389 | 6.422 | 3/3 | — |
| S3 64/32 | 14.809 | 10.356 | 9.011 | 10.356 | 3/3 | — |

* Kafka relative to JVM · -66.75% per pair, faster in 3 out of 3.
* S3 relative to JVM · -45.36% per pair, faster in 3 out of 3.
* Kafka 64/32 relative to Kafka · -33.20% per pair, faster in 3 out of 3.
* S3 64/32 relative to S3 · -21.96% by pairs, faster in 2 out of 3.

| Client | Sender journal, s | Receiver journal, s | S3 upload, with | Files in the capture group | Files in the receipt group |
|---|---:|---:|---:|---:|---:|
| Kafka | 4.085 | 3.418 | 0.000 | 31.25 | 15.86 |
| S3 | 4.681 | 4.659 | 6.640 | 31.25 | 11.82 |
| Kafka 64/32 | 3.575 | 2.960 | 0.000 | 62.50 | 31.22 |
| S3 64/32 | 2.844 | 3.318 | 5.834 | 62.50 | 27.77 |

## many

| Client | 1, s | 2, s | 3, c | Median, sir | Strict success | Observer events |
|---|---:|---:|---:|---:|---:|---|
| JVM | 91.882 | OOM | 115.523 | 103.703 | 0/3 | corrupt × 1003, late_fix × 350, duplicate × 45 |
| Kafka | 79.919 | 84.753 | 110.246 | 84.753 | 3/3 | — |
| S3 | 109.473 | 122.822 | 153.180 | 122.822 | 3/3 | — |

* Kafka relative to JVM · -8.79% per pair, faster in 2 out of 2.
* S3 regarding JVM · +25.87% in pairs, faster in 0 out of 2.

| Client | Sender journal, s | Receiver journal, s | S3 upload, with | Files in the capture group | Files in the receipt group |
|---|---:|---:|---:|---:|---:|
| Kafka | 48.442 | 19.152 | 0.000 | 15.87 | 14.58 |
| S3 | 25.276 | 38.402 | 85.470 | 15.87 | 13.08 |
