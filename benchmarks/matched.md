# Franzfer · build comparison under identical limits

[All rounds and timers](evidence/matched.md) · [Original measurements](evidence/matched.jsonl) · [Calculation verification](runner/matched_report.py) · [Launch](runner/README.md)

## What resulted

Medians of time from delivery to verification of the last file in seconds. Labels in the [journal](evidence/matched.md) are normalized. [Calculation script](runner/matched_report.py) checks SHA-256 consistency separately for JVM and Rust.

| Profile | JVM | Kafka | Only S3 | Kafka 64/32 | S3 64/32 |
|---|---:|---:|---:|---:|---:|
| 10 × 1 MiB | 3.270 | 0.636 | 1.173 | — | — |
| 1000 × 10 KiB | 25.079 | 8.332 | 13.702 | 6.422 | 10.356 |
| 1000 × 1 MiB | 103.703¹ | 84.753 | 122.822 | — | — |

Two completed JVM runs out of three. More details about memory shortage and strict validation below. All 24 Rust runs passed strict validation (3 rounds × 2 transports × 3 profiles plus 3 rounds × 2 transports with enlarged groups). JVM had 2 out of 9 passes. This is a result of a specific observer and these input files.

* Small files. Increasing groups gave Kafka a 3-out-of-3 advantage in S3 had 2 wins out of 3. Leave [default settings](../docs/cli.md) until individual parameter verification and group size against recovery volume threshold are checked separately. For the configuration with larger groups on small files, use `capture_batch_files = 64`, `receive_workers = 32`, `upload_workers = 32`.
* On 1000 × 1 MiB paired median deviation of time relative to JVM amounted to −8.79% for Kafka and +25.87% for S3. With a limit of 16 MiB, the average capture for both Rust variants was 15.87 files (median of averages). Increasing the number of files alone will keep the byte limit in effect.
* In S3 on 1000 × 1 MiB at the sender, the median timer for load groups was 85.470 s with total time 122.822 s. In Kafka on the same profile, the journal timer at the sender reached 48.442 s. These values may overlap with other operations. Further experiments are described in the studies [S3](s3-research.md) and [state store](storage-research.md).

## Design

* One broker smokec on Docker Desktop WSL2 for all variants. Separate topics and groups, one topic and one subscriber. RustFS of the same test environment for C and E. Automatic transport selection is disabled. Identical input files with seed 41 for all variants. The timer counts the time from the first appearance of the input file to the last successful read with SHA-256. Container warming and container creation during this time are not included.
* [Client launches](runner/matched.py) are performed one variant at a time. Sender and receiver containers each get 1 CPU according to the quota of 100000/100000, 640 MiB (671088640 bytes) of memory and 0 bytes of swap. The values of cpu.max, memory.max, and memory.swap.max are read from cgroup v2 of each container prior to observation start. JVM continues to operate with the previous -Xmx320m. The overall monitor runs in a third container outside these limits. Kafka and object storage are not included within client limits.
* One [file monitor](runner/legacy_observe.py) and one [data set](runner/scenarios.py) for JVM and Rust. The JVM archives files, Franzfer retains spool and inbox without additional archival copies. Franzfer uses S3 release, WAL FULL, regular synchronization, acks=all, and standard receipts. For each successful Franzfer run, we verify the number of acknowledgments with warm-up and absence of session retries. Receipts are not included in the general path timer. The computational cost of the broker, archiving, formatting, and external S3 service varies. This comparison is performed under the specified conditions.
* A — JVM, B — Franzfer Kafka, C — Franzfer only S3 Claim Check. Increased D and E use respectively B and C with capture_batch_files = 64, receive_workers = 32, upload_workers = 32. B/C variants use 32/16/16. Byte limits remained unchanged. In D upload_workers does not participate. Several parameters were changed together. The effect of a single parameter or establishing a global optimum for this series cannot be isolated.
* On 10 × 1 MiB order BCA, CAB, ABC. Single test run A during build verification excluded. At the start of the third round, one JVM sender failed with integrity error before sending measured files. The run was repeated with a new topic. On 1000 × 10 KiB order ABCDE, DEBCA, CAEBD. On 1000 × 1 MiB order ABC, BCA, CAB. In the second round, JVM receiver reported OOMKilled and exit code 137. 418 files out of 1000 were checked. The state from docker inspect is saved in the inspect field; for unfinished batches, limits are additionally confirmed by container parameters. The third round was launched separately on the same resources. Its duration might have depended on parallel build verification on the host. Series for 10,000 files and 3 × 1 GiB did not start.
* One [JSONL](evidence/matched.jsonl) line corresponds to one transmission attempt. Detailed local events are stored in `.local/matched-*/<number>-<variant>/events.jsonl`. The temporary volume with synthetic files is deleted after each run. The franzfer-build cache is mounted read-only. Data from previous tests and the test environment configuration are not required for recalculation of results from JSONL.
* The tables show the median of three durations, including JVM partitions with incorrect intermediate reads and correct final outcomes. This time to correct content is not evidence of successful strict acceptance. The event corrupt means a size or SHA-256 mismatch during reading. late_fix means subsequent correct reading. duplicate — repeated observation of a previously checked file. It alone does not prove reprocessing in the receiving application. The number of events does not equal the number of files. [Observer logic](../tests/acceptance/observer.py).
* Comparison within a round is calculated as 100 × (median of ratios of times for completed pairs − 1). When two completed measurements are available, the median equals their average. Uncompleted attempts are accounted for in the strict success rate. For win rate, ratios less than one are considered. The influence of host and cache load fluctuations during three repetitions cannot be excluded. Results from previous series with different quotas in medians are not included.

## Resource consumption

[Role-based tables](evidence/client-usage.md) · [Screenshots before and after](evidence/client-usage.jsonl) · [Reading metrics](runner/client_usage.py) · [Calculation](runner/matched_report.py)

These are individual measurements with the `--resources` flag for the same binary and standard group sizes. One run each of A, B, and C per scenario, without adding to the main series median. To protect against project renaming, a preserved copy of the launch scripts with paths to the previous lab and a SHA-256 verified binary is used. Delivery occurs on the same host, where other tasks may compete for resources. During part of the measurements on the host, the build was also verified. First, small-1k and many were measured, then smoke. In the first two scenarios, the JVM failed the warm-up file check, so a second attempt with a new trial (`trial = 1-A-retry`) was measured.

At 1000 × 10 KiB, Kafka achieved a significantly slower result (51.055 s versus 8.332 s in the baseline series). The sender journal timer increased from 4.085 to 23.326 s, and the receiver's from 3.418 to 25.719 s. On the receiver, the total file synchronization timers rose from 15.357 to 80.495 s and directory timers from 2.273 to 14.481 s. Values are compared in [table of resources](evidence/client-usage.md). In this run, the average CPU utilization was only 1.91% at the sender and 4.04% at the receiver. Delays are observed beyond SQLite. The exact cause of the latency increase in the storage subsystem for these timers cannot be determined. The CPU percentages from this run cannot be extrapolated to the median time of another series.

To repeat after [lab setup](runner/README.md), run the commands from the project root in the Python lab environment. Each call saves a separate results.jsonl. For a new build, pass the report script the `--timing` argument along with one JSONL containing all three rounds of the main series and positional arguments specifying paths to the three resource files. The script verifies client hashes. Without arguments, it recomputes the saved result.

```powershell
python -B benchmarks/runner/matched.py --scenario smoke --resources --orders ABC
python -B benchmarks/runner/matched.py --scenario small-1k --load --resources --orders ABC
python -B benchmarks/runner/matched.py --scenario many --load --resources --orders ABC
python -X utf8 -B benchmarks/runner/matched_report.py --resources
# Example for new data
python -X utf8 -B benchmarks/runner/matched_report.py --resources --timing timing.jsonl smoke/results.jsonl small-1k/results.jsonl many/results.jsonl
```

* Snapshots are taken in parallel for two roles before sending the batch after warm-up and after verification with a stabilization interval of 0.5 s. The window is calculated from /proc/uptime in hundredths of a second. Reading counters requires only a small amount of processor time. The final Franzfer confirmation is verified separately after the second snapshot.
* CPU, c = difference of usage_usec in cpu.stat / 10⁶. Average load = 100 × CPU, c / window, s for quota per core. throttled_usec and nr_throttled are given as differences. Time throttling may accumulate across multiple threads, this is not the percentage of time waiting for a file.
* RSS peak — VmHWM of the process over its lifetime in KiB / 1024. cgroup peak — memory.peak in bytes / 2²⁰, including memory kernel assigned to the container, including file cache. These peaks may occur at startup or warm-up. They cannot be summed.
* Reading and writing — differences of read_bytes and write_bytes from /proc/PID/io for the process. They depend on the cache. Network — sum of differences of RX and TX over interfaces except lo from /proc/net/dev for each container, in separate columns. Control traffic is taken into account. MiB = bytes / 2²⁰. External broker, RustFS, and observer are excluded.

Reference definitions of counters are provided in the documentation [cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html), [proc file system](https://docs.kernel.org/filesystems/proc.html) and [proc_pid_io](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html).

### Where else is time lost?

At 1000 × 1 MiB in [measurement with resources](evidence/client-usage.jsonl), the Kafka receiver recorded 2015.66 MiB by process counter with 1000 MiB of useful volume, i.e. approximately 2.02 bytes per byte of data. It has 1000 assembly_sync calls, 1000 output_copy, and 1000 output_sync. [Output preparation](../crates/franzfer-agent/src/fs.rs) creates another copy of the already assembled file, synchronizes it, and verifies SHA-256. This is a separate source of recording from SQLite. Physical recording on storage equality to the process counter was not verified.

Proposal for the next experiment — clone content into a separate file with support for [Linux FICLONE](https://man7.org/linux/man-pages/man2/ioctl_ficlonerange.2.html) or [ReFS block cloning](https://learn.microsoft.com/en-us/windows-server/storage/refs/block-cloning) on the same volume. Leave copying on other volumes. Preserve length verification, synchronization, hash, installation order, and independence of the copy in inbox from subsequent writes to the output file. Mandatory test of file modification by third-party software immediately after installation. Applicability to this Docker volume and acceleration are not established.

During the same window, the receiver Kafka recorded 2002.585 MiB of incoming traffic versus 1006.797 MiB of outgoing traffic from the sender. For S3 this is 1008.036 MiB and 1007.987 MiB respectively. All interfaces were measured. Without correlation with Fetch request and broker byte counters, the network discrepancy cannot be linked to retransmission of specific data. There were no session restarts correlated with the [client counter](../crates/franzfer-agent/src/telemetry.rs) in Kafka.

Receiver Kafka container showed memory.peak of 640.68 MiB with a quota of 640 MiB and process RSS peak of 70.16 MiB. [Kernel documentation](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory-interface-files) allows temporary exceedance of memory.max. OOMKilled with code 137 was recorded in the JVM of the receiver during this series after 656 checked files, so a complete second snapshot is not available for it. Partial data was not inserted into the comparison.
