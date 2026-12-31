# Franzfer and JVM · metrics for reports

[Export 16 runs for the table](evidence/report-facts.csv) · [Start clients](startup.md) · [Load test](native-many.md) · [All resource measurements](native-many-results.md)

## Report formulations

On the Kafka bench, the median time from sender and receiver startup to the first validated 1 MiB file was **202 ms with Franzfer and 5.629 s with JVM**. The Franzfer pair completed the first transfer **27.9 times faster**. The comparison is based on five runs of each pair.

When transferring 1,000 files of 1 MiB each, Franzfer with SQLite FULL consumed **77% less CPU time** than two clients. The median peak RSS of the sender decreased from **521.3 to 24.9 MiB**, and that of the receiver from **678.6 to 58.5 MiB**. Three load runs were performed for each client.

## Calculation

| Indicator | JVM | Franzfer | Comparison based on published values |
|---|---:|---:|---|
| Until the first successful SHA-256 check, ms | 5 629.11 | 202.02 | 5 629.11 / 202.02 ≈ 27.9 times |
| Processor time pair, s | 47.11 | 10.82 | 100 × (1 − 10.82 / 47.11) ≈ 77% savings |
| Peak sender RSS, MiB | 521.3 | 24.9 | 521.3 / 24.9 ≈ 20.9 times |
| Peak RSS receiver, MiB | 678.6 | 58.5 | 678.6 / 58.5 ≈ 11.6 times |

In the original comparison, memory coefficients were calculated from values rounded to the nearest tenth MiB. Based on the original medians, the ratio for the sender is 521.3125 / 24.8828125 ≈ 20.9507. Rounding only the final result yields **21.0 times**. For presentation, it is convenient to write **"approximately 21 times"**.

## Comparison boundaries

* Both tests were run on Linux in Docker on the smokec test environment. One sender and one receiver, each allocated 2 CPU and 2 GiB without swap. JVM Xmx 1 GiB. In both series, the SHA-256 of each of the two builds matches. Hashes and run identifiers are saved in CSV.
* The [startup test](runner/startup.py) starts when two processes in preconfigured containers receive the start signal. Elapsed time includes Kafka connection, polling delay, transfer and verification. Containers, certificates and an empty journal are prepared in advance. The JVM schedule runs once per second. Franzfer scans every 100 ms. These measurements cannot isolate JVM startup time.
* [Load series](runner/matched.py) was conducted after warm-up. Archives are configured on both sides of the JVM. Franzfer uses transfer without a separate archived copy on the receiver. In three runs, JVM all final hashes matched, but early reads of incomplete files were observed. Franzfer with SQLite FULL passed three strict checks.
* [CPU and memory](runner/client_usage.py) relate to clients. In each run, the processor time of two containers is summed, then the median of the sums is taken. The peak RSS is measured separately for the two processes, including warm-up. This is not a container memory limit.

## How to verify numbers in CSV

The `source_line` field indicates the line number from [startup.jsonl](evidence/startup.jsonl) or [native-many.jsonl](evidence/native-many.jsonl) at the time of dump. When the order of lines changes, verify the `run` field. For load testing, only JVM and Kafka with SQLite FULL are selected.

Group rows by `series` and `client`. For startup, divide the median of `first_verified_ns` by 1 000 000 to get milliseconds. For CPU, divide the median of row-wise sums `sender_cpu_us + receiver_cpu_us` by 1 000 000 to get seconds. For RSS, divide the median of each column `*_peak_rss_kib` by 1 024 to get MiB.
