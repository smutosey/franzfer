# R4.7 · Speed and resources after Kafka review

[Raw data from 18 runs](evidence/k47-trials.jsonl) · [Scenarios](runner/scenarios.py) · [Resource comparison](runner/matched.py) · [Recovery verification](../docs/validation/kafka-recovery.md)

Stable speed change on a regular tome cannot be confirmed yet. In the first series, the new build was 26.5% slower, and in the final series, it was 11.6% faster. CPU time and peak RSS are close. Short series do not allow judgment on memory leaks.

## Scenario 1 000 × 10 KiB

Kafka, one partition, SQLite FULL, standard profile with move on delivery, 2 CPU and 1 536 MiB without swap **to each** client. Limits read from cgroup for each run. Same synthetic workload, warm-up before measurement. Medians provided in the table, each run present in JSONL.

| Series and volume | Build | Startup | To check all files, from | CPU pairs, with | RSS sender peak, MiB | RSS receiver peak, MiB |
|---|---|---:|---:|---:|---:|---:|
| First, Docker volume | To | 4 | 7.201 | 2.407 | 19.512 | 25.123 |
| First, Docker volume | After | 4 | 9.112 | 2.397 | 19.643 | 24.955 |
| Control, tmpfs | To | 2 | 1.106 | 2.215 | 19.068 | 21.756 |
| Control, tmpfs | After | 2 | 1.103 | 2.156 | 19.154 | 21.775 |
| Final, Docker volume | To | 2 | 8.713 | 2.495 | 19.301 | 25.346 |
| Final, Docker volume | After | 2 | 7.698 | 2.400 | 19.580 | 25.389 |

* For comparison, a Linux release without additional features was used. The starting SHA-256 of the original build is `d9f2d30`, the intermediate build is `39f4361`, and the final review build is `168d95b`. In the final version, error handling for deferred reading and receipt acknowledgments was refined. Network tests used a build with all features. Full SHA values are preserved in the results of each run.
* In the first series (`pilot`) the order is before/after/after/before and then mirrored. In the control (`diagnostic`) and final (`final`) series, there is one block of before/after/after/before. In the original build, the final series times are 10.020 and 7.406 s. In the new build, they are 5.757 and 9.639 s. For substituting the original binary during test preparation, the file was mounted read-only over `/build/release/franzfer`. The set of input files is reused.
* Time equals `full_ns / 10⁹`. Total processor time is obtained by summing the differences `usage_usec` for two roles and dividing by 10⁶. RSS equals `usage.after.<role>.rss_peak_kib / 1024`. Formulas and measurement boundaries for resources are given in [client_usage.py](runner/client_usage.py). Time change equals 100 × (median after / median before − 1). Values before rounding are used for the calculation.
* In the two slowest runs of the first series, the delay sources differ. For `3-current` from the first block, the time to deliver the group `wave_publish` per run was 6.456 s, and `journal_commit` at the receiver took 5.917 s. For `4-current` from the second block, `wave_prepare` preparation took 5.495 s, and the sum of parallel `assembly_sync` reached 31.606 s. These overlapping intervals. Their sum cannot be used for total time calculation.
* In the test series, only the client's working volume is placed in a tmpfs of 256 MiB. Kafka remains on the original disk. The median difference amounted to −0.24%. This experience helps isolate filesystem delays. It does not confirm data integrity upon power loss. For production, synchronization settings were not relaxed.

Two separate runs of `offsets` at 10 × 1 MiB took 0.281 and 0.337 s respectively. This checks normal initialization and transmission. Comparison with SQLite on another dataset is invalid. In all 18 runs `ok=true`, the number of checked files matched the specified value, receipts including warm-up were verified. Total 16 × 1 000 + 2 × 10 = 16 020 checked transmissions without warm-up.

## What to leave for the next check

1. Compare sync latency tails under identical background load. Do not disable SQLite FULL. Repeat on target disk before reporting regression.
2. [Free name and quota check](../crates/franzfer-agent/src/fs.rs) traverses directories. Measure separately the cost on a filled exchange and long history. Caching should not allow file substitution.
3. [Package preparation](../crates/franzfer-agent/src/receive.rs) creates streams for the current group. [Encoding](../crates/franzfer-wire/src/mapping.rs) copies the buffer. The decision on stream pool or data representation change should be made after separate CPU and RSS profiling.
4. [Delivery plan](../crates/franzfer-agent/src/send.rs) checks `max_parts` after capture. A check is needed before capture for files not deliverable over Kafka taking into account Inline and S3 selection.
