# Recurring series Franzfer

Profile smoke, 10 × 1048576 bytes, group count 1, seed 41. [Primary reports](series.json) · [Scenario](../runner/series.py) · [Calculation](../runner/report.py)

External time from first publication to last SHA-256 verification. Median is calculated over successful runs without recorded session repeats. Unit of measurement — second, values rounded to thousandths.

| Variant | All measurements, with | Strictly passed | In the median | Median, sir |
|---|---|---:|---:|---:|
| A | 3.040 · 3.080 · 3.121† · 3.063 · 3.208† | 3/5 | 3 | 3.063 |
| B | 4.384 · 3.220 · 11.976 · 3.700 · 5.497 | 5/5 | 5 | 4.384 |
| C | 5.990 · 4.095 · 5.368 · 7.761 · 5.931 | 5/5 | 5 | 5.931 |

legacya-d402a0334e9d — observer errors 2, error types duplicate, drops 0, no recorded session repeat.

legacya-258e5da499dd — observer error 1, error types: duplicate, drops: 0, no recorded session repetition.

## Medians of internal timers, s

The time per column is aggregated separately over the same successful runs. The interval includes receipt waiting. Sender and receiver flows operate simultaneously. Timers cannot be summed to obtain total time.

| Role | Journal | Kafka publication | Commit Kafka | S3 | Copying output | Output synchronization | Hash of the output |
|---|---:|---:|---:|---:|---:|---:|---:|
| B gateway | 2.164 | 0.072 | 0.053 | 0.000 | 0.000 | 0.000 | 0.000 |
| B archive | 1.714 | 0.018 | 0.045 | 0.000 | 0.007 | 0.504 | 0.006 |
| C gateway | 2.870 | 0.011 | 0.039 | 1.867 | 0.000 | 0.000 | 0.000 |
| C archive | 1.947 | 0.026 | 0.044 | 0.652 | 0.007 | 0.702 | 0.007 |

For JVM, separate containers with CPU and memory limits were used. Rust was run within a shared observer container. Windows build occurred on the same host. These data characterize the setup and do not provide an assessment of the language's advantages. Repeated observation of a name by itself does not prove repeated import into the receiving application.
