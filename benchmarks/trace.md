# Kafka · where does delivery time take place

[Tables by run](trace-results.md) · [Machine-readable results](evidence/trace.jsonl) · [Primary events](evidence/trace) · [Reproduction of calculations](runner/trace_report.py)

[Open the interactive time scale](timeline.html). To view it, a browser without network connection is sufficient. Select a run and highlight the desired segment.

## 1000 × 1 MiB

The order of three consecutive rounds is ASO, SOA, OAS. Calculation based on [events and resource snapshots](trace-results.md). For each column, the median of three values is taken, CPU is first summed by role. Time ends upon the first successful reading of all files. Repeated file reads were required by JVM. The separate diagnostic JVM P is not included in the calculation.

| Variant | Time, s | Min–max, s | CPU, s | RSS sender/receiver peak, MiB | Runs without failures |
|---|---:|---:|---:|---:|---:|
| A · JVM | 71.568 | 52.580–74.985 | 48.74 | 579.02 / 1015.64 | 0 out of 3 |
| S · SQLite FULL with move | 56.349 | 54.257–82.616 | 11.30 | 23.04 / 71.21 | 3 of 3 |
| O · offsets with move on delivery | 40.799 | 39.317–52.524 | 11.87 | 22.92 / 70.86 | 3 of 3 |

The median time reduction relative to JVM is calculated as 100 × (1 − Franzfer time / JVM time). A 21.3% improvement was achieved for S and 43.0% for O. In two out of three runs, S was slower than A. Intervals overlap, so a win on another host cannot be guaranteed based on these data. The JVM archives the file on both sides, with different parameters and record counts. This comparison covers the entire service variant.

### What delays sending and receiving

* **S.** Five non-overlapping sender journal calls until the last publication fixation took 31.811 / 53.076 / 34.229 s. Calculation based on fields tx.sender_claim + sender_plan + sender_published + record_receipts + position in [JSONL](evidence/trace.jsonl). In the same rounds, sender_kafka took 5.332 / 5.171 / 5.047 s. In the second round, the full journal counter reached 53.983 s, of which commit took 46.271 s, autocommit 7.562 s, and transaction body 0.116 s. Individual plan and result fixations took up to 3.542 and 4.405 s respectively. These are delays in write operation completion. It is impossible to split OS, virtual disk, and physical device times across these timers.
* **O.** The same five phases in memory took 0.112 / 0.124 / 0.116 s. Capture with all barriers took 26.622 / 24.702 / 26.897 s. From the last publication to the last SHA, 17.258 / 5.023 / 7.508 s elapsed, including 15.934 / 4.225 / 6.183 s inside receiver file preparation. In the first round of this remainder, 6.682 s was spent on build synchronization and 10.136 s on directory synchronization. These times fall into other stages and may overlap. See elapsed − published and rx_after_publish.
* **Overall disk.** In S, from 27.53 to 40.74 s capture and five-phase journal synchronization matched file or directory receiver synchronization. In O, from 24.13 to 26.07 s. In [calculation](runner/trace_report.py), this is the length of intersection of two unions of intervals. Time overlap alone does not prove contention. In O, receiver container inbound traffic was 1987.64–2001.75 MiB while sender outbound traffic was about 1007 MiB. Interface counters do not indicate the cause. To verify, partition-level Fetch counters and retry reads are needed.
* **JVM.** In [a separate run P](trace-results.md) with 1000 files, 1000 producer openings and 2000 deliveries were recorded. Accumulated wait_ack expectations took 23.966 s, opening took 16.195 s, and source archiving took 21.578 s. Base64 and JSON on delivery together took 1.013 + 1.361 = 2.374 s. On the receiver, part recording took 23.986 s, copying to exchange took 25.232 s, and archiving took 16.313 s. Due to coroutine overlap, the 57.000 s breakdown by shares is not valid.

### What changes should be checked next

1. With the same receiver group size, increase the byte capture limit from 16 MiB to 32 MiB. Currently, with a 32 MiB limit, the group holds 16 files of 1 MiB each, confirmed by 63 sender_claim calls. Doubling the limit allows for 32 groups instead of 63 under full utilization. Verify the delay of the first file, p95, and recovery after stop between phases.
2. Verify merging of receipt preservation and secure local position in a single transaction. Save barrier before Kafka commit and separately commit the broker-confirmed position. Exclude promotion through erroneous write. Check stops before and after commit, file eviction, and retry.
3. Isolate sender and receiver disks in the test environment. Verify tail delays and barrier frequencies before changing the journal engine. For offsets, separately compare the installation group size and directory synchronization frequency with output integrity check.

## 3 × 1 GiB

In [warm up A1](evidence/trace-warmup.json) the sender started before the record of partition creation appeared. Warm up stalled. On restarting the test sender, the segment size changed from 0 to 195 bytes. The test receiver also had to be restarted. Both restarts occurred before measurement started. The cause of the stall could not be determined.

In [event A1](evidence/trace/largeA1.json.gz) the second matching SHA was obtained after 265.566 s. Due to disk reserve, observation was interrupted after 303.178 s, at which point 2 out of 3 were verified. The time for all three is unknown. In [Kafka stream auditing](evidence/trace-large-audit.json) all 1611 unique file parts were found and their hashes verified against the original corpus. At position 3389, part of file 000000 at byte 109977615 repeated. Total records: 3 × 1611 + 1 warm-up record + 1 repeat = 4835. The group remained at 4261 before and after [check](runner/trace_audit.py); the difference from the upper bound was 574 records. Position lag does not prove file loss or duplicate delivery.

In [earlier experience](integrity.md) all three files had the required length after (5521305557670 − 5152906489245) / 10⁹ = 368.399 s, SHA matched for two of them. [Raw events](evidence/large-A-events.jsonl). This test and [previous numbers Franzfer](disk-results.md) pertain to other series. New large runs of Franzfer were not restarted after disk stop.

## Mode selection

For a new route without mandatory archive copy at the receiver, we recommend [profile G](../deploy/examples/kafka-g.toml) and `move_on_delivery = true` **only at the receiver** before init. For both roles, SQLite FULL, `process_durability = false`. After the sealed copy is delivered, the inbox is no longer available. The source for subsequent recovery must be stored separately. If the policy requires a dedicated archive, see [transfer limitations](disk.md). Existing routes and default values remain unchanged.

For systems with external deduplication allowing retransmission after failure, use the same transmission parameters and replace `journal_backend` with `"offsets"` with `allow_volatile_state = true` on both roles. SHA checks and file synchronization are preserved. It is impossible to determine file delivery and removal by the external system via Kafka offset. After a failure before publication, there remains a risk of a captured file without a saved plan. A spool verification procedure is needed. [Restart tests](backend-validation.md) and [limits](../docs/state-backends.md) do not allow assessing the frequency of such failures.

## How to read a comparison

* [Runner](runner/matched.py) launches clients one variant at a time on the running smokec. Each role gets 2 CPU, 2048 MiB, swap 0. JVM Xmx is set to 1024 MiB. One partition and one receiver group. The image, TLS configuration, and Kafka JVM parameters are defined in [legacy.py](runner/legacy.py). The comparison relates to these configurations and different delivery guarantees, not to programming languages.
* [Test corpus](runner/scenarios.py) has seed 41. For each run, separate group, topic, and volume, copy and SHA until timer start. Source copies do not undergo preliminary fsync in the generator. Deferred writing may reflect in subsequent sync delays. Cold cache was not modeled. Broker restart is not required.
* [Watcher](runner/legacy_observe.py) counts from the start of the first rename to the end of reading with SHA. "Full size" is the maximum of initial expected length checks across all names, regardless of SHA. "SHA of all" is the maximum of initial SHA and size matches, only if obtained for the entire corpus. "Last valid SHA" in case of incomplete delivery applies only to matching files. The last read version of each name is checked separately. No files present means no full delivery result. Wait limit is 420 seconds, scan time may exceed this. The observed field in JSON includes practical observation time and overhead until the final report.
* Strict negative result occurs in any observed short read, incorrect SHA, correction after error, read error, or retry event. [Duplicate](../tests/acceptance/observer.py) means change in attributes of already checked file. This does not prove reprocessing in the receiving application. Interval between scans is 5 ms plus the scan itself. The observer may miss a short race. Franzfer confirmation is separately verified for all files, including warm-up. This is an agent receipt, not completion of a business operation.
* [Resources](runner/client_usage.py) — differences between snapshots before and after publication, either after 0.5 s of stability or upon observation period expiry. CPU and throttling are measured per cgroup, disk via /proc process, network per container interfaces excluding loopback, RSS via VmHWM from startup. CPU time does not equal delivery delay. Zero physical read allows reading from cache. Network includes TLS and overhead traffic. In the usage array are interval duration, CPU-seconds, CPU percentages, RSS, and peak cgroup in MiB, read, write, RX and TX in MiB, seconds, and number of CPU limits.
* The diagnostic JVM JAR [with instrumentation](runner/legacy_profile.py) runs separately and is not part of the original client's median. Its timers are nested and overlap across coroutines. Their sums cannot be divided by the series duration and considered as percentages. Serialization time is included in producer_send, readiness waiting includes pauses, and wait_ack reflects the time waiting for an already sent record.
* At the start of the series, compression of part of the Windows build cache occurred on the host. The external disk load is not isolated. In particular, the first round cannot be considered a controlled experiment on an empty host. Immutable client limits do not constrain background load on the shared disk. The cause of the variation between rounds can only be established based on these data.

## Franzfer time scale

[The timer](../crates/franzfer-agent/src/timer.rs) in the enabled Linux mode FRANZFER_BENCH_TRACE=1 records the phase name, end time by CLOCK_MONOTONIC, and duration in nanoseconds. The synchronization is calculated on common Linux container hours. The interval start is recovered by subtraction. Between duration reading and clock times there is a small error. The buffer is flushed upon status request. The time for recording diagnostic data is included in the experience. There is no separate correction for instrumentation.

[Sender](../crates/franzfer-agent/src/send.rs) is measured from the first input file to the end of the last published_batch record. In offsets, this is a memory marker. The kafka_sent boundary corresponds to the return of the last publish_ready. The receipts boundary marks the end of the last incoming receipt record. It may occur after external file validation. [Receiver](../crates/franzfer-agent/src/main.rs) is measured until the observer checks the last file. Journal measurements additionally cover the time between [status snapshots](runner/matched_worker.py) after warm-up and after receipts.

For each phase, the length of interval union is taken after trimming by window boundaries. Nested phases, different roles, and waiting times in parallel tasks cannot be summed. For example, sender_publish includes sender_kafka, and chunk_ack is included in sender_kafka. source_sync includes source opening and verification. capture_dirs includes directory synchronization. For individual phases p95 — the element with index ceil(0.95 × N) in the sorted array of durations, indexed from one. In call statistics, completed operations after start until snapshot are counted, including tail receipts. Control events also use shared file timers.

uncovered — the remainder of the window after subtracting the union of all phases of the corresponding main table. For large files, most of the work occurs within the sequential processing path, outside wave_prepare and wave_publish. Individual reading, writing, SHA, sync, and delivery timers are further analyzed. This is application-level tracing. The exact time spent in device queue, kernel, broker, and within JVM without instrumentation cannot be determined. Production telemetry is moved to [R6.9](../plan/release.md#r6-9).

## Repeat

From the project root with a ready-made smokec test environment, test corpus cache, JAR, and release binary. Variant A uses the original JAR. For separate P, add --jvm-profile to A. Code S means SQLite FULL, O — offsets. Commands run one trial at a time. The --ephemeral-data flag removes only the synthetic data topic of the current run if all verified files are present and the last read versions match. Original events are preserved locally.

```powershell
$python = ".local/lab-venv/Scripts/python.exe"
$common = @("-B", "benchmarks/runner/matched.py", "--scenario", "many", "--load", "--resources", "--cpus", "2", "--memory-mib", "2048", "--wide", "--ephemeral-data")
& $python @common --orders A
& $python @common --orders G --backend sqlite --move --trace
& $python @common --orders G --backend offsets --move --trace
```

For 3 × 1 GiB replace many with large. After stopping A1 the trial two-stage threshold of 47 GiB for JVM is removed. Now the runner before the run requires 40 GiB reserve plus data budget. For JVM it allocates seven volumes: input, archives, build, output, Base64, and overheads. For Franzfer with migration three volumes, with copying four. During large runs with monitoring an additional host reserve of 40 GiB is checked during observation. Exceeding the threshold is possible during shutdown.

Retranslation from *.json.gz archives is not connected to the test environments. Each archive contains a row with the original measurement, manifest and events — expected and read files, gateway and archive — Franzfer traces. Time in machine-readable series and traces is specified in nanoseconds, except for usage.

```powershell
& $python -X utf8 -B benchmarks/runner/trace_report.py > benchmarks/trace-results.md
& $python -X utf8 -B benchmarks/runner/trace_view.py
& $python -B benchmarks/runner/test_trace.py
```
