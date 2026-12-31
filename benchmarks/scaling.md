# Franzfer and JVM on 1000 files of 1 MiB

[Comparison table](evidence/scaling.md) · [Readings and results](evidence/scaling.jsonl) · [Recalculation](runner/scaling_report.py) · [Launch parameters](runner/matched.py)

## Conclusions

One run per variant at each quota. Order ABC, BCA, CAB. The first A run at 2 CPU did not pass pre-load file validation before batch delivery, so A is restarted with a new topic. The same binaries are used across all nine dimensions. Series A/B/C at 1 CPU is launched with two commands, A and BC, with validation and Rust build in between. Other workloads may be present on the host. Choose the optimal number of cores based on one observation per point early.

| Quota for each role | JVM, c | Kafka, no | S3, c | Strict success JVM / Kafka / S3 |
|---|---:|---:|---:|---|
| 1 CPU | 85.616 | 92.037 | 143.037 | no / yes / yes |
| 2 CPU | 70.525 | 92.564 | 142.346 | no / yes / yes |
| 4 CPU | 88.301 | 98.021 | 140.652 | no / yes / yes |

* All nine dimensions ended with 1000 SHA-256 matches. On JVMs with 1, 2, and 4 CPUs, 20, 30, and 26 early incomplete file reads were detected, respectively. Then the content of all these files was verified. [Event sample](evidence/scaling-visibility.jsonl) and [separate experience with write error and restart](legacy-restart.md). The absence of OOM in all three new JVM runs with 2 GiB does not guarantee that such a limit is sufficient for other inputs.
* The JVM in this series is faster than Kafka in terms of time to last check in all three profiles. In profile 2 CPU, Kafka spent 14.676 CPU-s compared to 50.195 for the JVM. This is 3.42 times less, relative to 50.195 / 14.676. CPU consumption does not explain all the wait time.
* In Kafka, sender queue time is 0.0122–0.0131 s, explicit transaction body time is 0.1167–0.1182 s, explicit COMMIT time is 38.3434–41.1170 s. Together with tasks with implicit commit, this amounts to 59.3581 out of 59.5146 s per 1 CPU, 50.8783 out of 51.0361 on 2 CPU, and 62.5313 out of 62.6919 on 4 CPU. The full wait time in the client and on disk within SQLite is not separated here. New SQL execution threads will not solve the commit cost issue. The next item to check is the number of commit boundaries per group at the sender, including saving position before and after Kafka commit. Neither boundary can be removed without re-verifying recovery.
* On S3, there are 1000 PUT, HEAD, and GET operations per profile. Average times for one PUT are 1331–1435 ms, for HEAD 1.07–1.53 ms. Based on these figures, version checking for HEAD operations optimization is not justified. It is worth separately measuring write latencies on the RustFS side. Client times do not separate storage latency from network delays and SDK retries.
* The receiver Kafka has higher network traffic than useful volume. To determine the cause, request Fetch and broker data are required. Network counters cannot be interpreted as the number of full file retransmissions.

## Method

* Each attempt has separate sender and receiver. Each role is allocated 2048 MiB without swap and 1, 2, or 4 CPU. For JVM, `-Xmx1024m` is set, half of the limit. Check [cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html) is performed before measurement. 1 CPU means a quota of 100000 ms on a period of 100000 ms. The quota limits container CPU time; no binding to allocated cores.
* Reused brokers smokec, RustFS, one partition, one receiver group, and cache files with seed 41. A separate topic, group, and temporary client volume are created for each attempt. The broker, RustFS, and observer are within limits. Profile A — original JVM client, B — Franzfer via Kafka, C — Franzfer via S3 with Kafka pointer. Transport selection is fixed. S3 still requires Kafka for event exchange.
* Default client settings, WAL FULL, normal file synchronization. Capture group up to 32 files and 16 MiB, up to 16 parallel S3 uploads, up to 16 receive handlers. All B/C runs use one release build with explicit transaction timers, FICLONE attempt, and upload window replenishment. Optional parallelism of parts of a single object was added later. A 1 MiB file is smaller than the 8 MiB part size.
* [The observation methodology](matched.md) is outdated. The timer ends when the size and SHA-256 of the last file are confirmed. A successful verification of final bytes does not negate observation errors that occurred earlier when the file was first opened. `corrupt` — read discrepancy, `late_fix` — correct reading later, `duplicate` — event change after verification. These are event counts. Franzfer receipt validation accounts for warm-up and occurs outside the timer. There should be no runs with session restart on new data in the table.
* Useful volume: 1000 × 1 048 576 bytes. MiB/s = 1000 / time in seconds. Total CPU in seconds = sum of usage_usec changes for two containers / 10⁶. CPU % in the detailed table equals 100 × CPU, s / window, s and may exceed 100 on multi-core profiles. Share of full quota in percent = this number / number of CPUs. For better comparison of usage, look at CPU-seconds per dataset. Peak RSS = VmHWM of the process / 1024 in MiB, peak cgroup includes file cache. Measurements before and after are performed at [separately by role](runner/client_usage.py). Snapshots include an additional 0.5 s of stabilization. Disk is measured by process counters, network by container interfaces except lo. The sum of RX and TX for two roles is not the volume of unique useful bytes.
* The timers in the stages table [SQLite](../crates/franzfer-state/src/writer.rs) are given in seconds. The queue is counted until the executor starts. BEGIN, body, and COMMIT are measured separately. Implicit operations include the entire job, including possible checks after writing. The duration of fsync inside commit cannot be isolated using these metrics. Network timers [S3](../crates/franzfer-agent/src/s3/mod.rs) are shown as average per SDK call (ns / number of calls / 10⁶). PUT includes body preparation, GET includes reading and hashing. The sums of parallel delays may exceed transmission time.
* Previous [640 MiB and 1 CPU](evidence/client-usage.md) — a historical point. There was another Rust build, with JVM `-Xmx320m`. The original JAR is verified by SHA-256. Both the container limit and the Java heap size were changed, so it's impossible to isolate the impact of each individually.

## Reproduction

[Lab preparation](runner/README.md). The `--cpus` and `--memory-mib` parameters can be changed separately. Preparation time, topic creation, and warm-up do not count in the total. Start sequentially, and each new series must be collected from its own JSONL without mixing in previously saved lines.

```powershell
$py = '.local/lab-venv/Scripts/python.exe'
& $py -B benchmarks/runner/matched.py --scenario many --load --resources --memory-mib 2048 --cpus 1 --orders ABC
& $py -B benchmarks/runner/matched.py --scenario many --load --resources --memory-mib 2048 --cpus 2 --orders BCA
& $py -B benchmarks/runner/matched.py --scenario many --load --resources --memory-mib 2048 --cpus 4 --orders CAB
python -X utf8 -B benchmarks/runner/scaling_report.py
```

The last command recalculate saved values. For a new series, pass paths to results.jsonl as positional arguments in the order of dimensions. The program checks the number of A/B/C dimensions per quota, absence of duplicate identifiers, SHA-256, role constraints, and file completeness.
