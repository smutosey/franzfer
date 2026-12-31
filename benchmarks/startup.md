# Kafka · time from pair startup to first validated file

[Results of ten runs](evidence/startup.jsonl) · [Scenario](runner/startup.py)

The median to the first file with Franzfer was 202.02 ms, with JVM 5629.11 ms. The difference is 5427.09 ms, the median ratio is 5629.11 / 202.02 ≈ 27.9. Measured readiness of the pair to transmit a file via Kafka. The metric includes launching two processes, connection, waiting for directory polling, transmission, file delivery, and verification.

| Round | JVM first, ms | Franzfer first, ms | JVM second, ms | Franzfer second, ms |
|---|---:|---:|---:|---:|
| 1 | 6 575.59 | 283.20 | 2 027.21 | 196.68 |
| 2 | 5 898.06 | 196.10 | 2 032.92 | 140.45 |
| 3 | 5 104.99 | 202.02 | 2 014.16 | 111.07 |
| 4 | 5 629.11 | 219.44 | 2 020.85 | 106.70 |
| 5 | 5 091.45 | 189.85 | 2 015.27 | 103.24 |
| **Median** | **5 629.11** | **202.02** | **2 020.85** | **111.07** |

In three JVM runs, the first read of the first file yielded 24 576, 0, and 0 bytes instead of 1 048 576. These are rounds 1, 4, and 5. Franzfer has no records of short reads. All 20 final file checks passed. The maximum time between sending two signals was 40 026 ns, i.e. about 0.040 ms.

## Measurement limits

In [load test](runner/legacy_observe.py) counting starts after the transfer of the warm-up file and verification of Franzfer receipts. The start time cannot be extracted from its total duration.

In the new [scenario](runner/startup.py) clients are in separate containers on Linux. Before measurement, a route to the running Kafka smokec was created, certificates, configuration, working directories, and an empty Franzfer journal were prepared via init. Build, image download, and container startup are excluded. Client processes are new. OS caches were not cleared. Recovery of a large existing journal was not measured.

1. In [prepared containers](runner/matched.py), two identical shells wait for a signal via named pipes. The first file is already at the sender. The observer checks that there are no .enc files in the target directory.
2. The observer reads monotonic time, sends signals to both the receiver and sender. Each layer replaces itself with a client via exec. The gates_ns column in [data](evidence/startup.jsonl) measures the interval between sending both signals. The OS may schedule the processes at different times.
3. The interval end corresponds to the first successful check of size and SHA-256 by the receiver. The observer checks for the presence of the file with a 1 ms pause. Upon early reading, it saves the read size and continues waiting. All times are converted from nanoseconds to milliseconds by division by 1 000 000.
4. After a pause of 1 s, a second file of 1 MiB is sent on the same route. Its timing starts from the beginning of the file transfer to the sender's directory. At the end, the checksums of both files are verified again. The second transmission provides a reference point for an already working pair. Subtracting the second delay from the first does not isolate the cost of the transfer process.

Both roles have 2 CPUs and 2 GiB without swap, JVM Xmx 1 GiB. The same binary files and [set with seed 41](runner/scenarios.py) are used as in [series of 1 000 files](native-many.md). For Franzfer, the standard Kafka profile with SQLite FULL and migration is applied. [Franzfer scanning interval](../crates/franzfer-agent/src/config.rs) is 100 ms. For [JVM](runner/legacy.py), schedules with a one-second interval and a 1-second polling timeout are used. These settings affect the results. The difference cannot be attributed solely to the programming language or virtual machine execution.

## Repetition

From the project root in [within the test environment's environment](runner/README.md) execute `python -B benchmarks/runner/startup.py --rounds 5`. In JSONL, label A means JVM, B means Franzfer. In odd rounds the order is AB, in even rounds BA. In the conducted series, the first B run was stopped before the signal due to directory emptiness check that did not account for a system file. After fixing the check, the series continued with the first B, and the result of the first A was preserved.
