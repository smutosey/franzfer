# Franzfer · where does time pass

[All stages by role](evidence/stages.md) · [Source client code](legacy-stages.md) · [SQLite and Valkey](journal-choice.md) · [Operation grouping](batching.md) · [Integrity checking](integrity.md)

## Changes after profiling

Last [Check Kafka on 1000 files](evidence/ready-many-B.json) occupied 216.427 s. In [in the previous diagnostic run](evidence/profile-many-B.json) it was 236.660 s. The time of receiver log calls reduced from 85.32 until 67.12 s, number of calls with 5670 until 3598. Directory syncs became 4002 instead 5002. All checked 1 048 576 000 byte. The observer saw the last publication through 82.962 s, checked up to this point 266 files. The earlier one [builds without detailed timers](evidence/many-next-B.json) result 213.189 s. No new record on this test environment.

In [new processing path](../crates/franzfer-agent/src/receive.rs) the file has already been verified and synchronized in inbox. A private copy is first prepared. If preparation succeeds, [one transaction](../crates/franzfer-state/src/inbox.rs) creates READY, receipt, and OUTPUT_INTENT. Only a new entry grants the right to install the file without overwrite. On preparation error, READY is preserved for retry. After installation, DELIVERED is separately recorded. If the process is stopped with an open OUTPUT_INTENT, verification is required upon recovery. The message position is advanced after delivery. For End with 32 or more parts and Claim of 16 MiB, early confirmation is preserved after separate READY.

During Kafka build, synchronization of the temporary .part directory name is disabled. Until it is placed in inbox, this name may be lost and restored from Kafka. sync_all data, SHA-256 verification, synchronization of both directories after move on Linux, WAL with FULL and acks=all are preserved. Tests [transactions](../crates/franzfer-state/tests/journal.rs), [emergency shutdown](../crates/franzfer-state/tests/crash.rs), [Kafka](evidence/ready-crash-B.json), and [S3](evidence/ready-crash-C.json) with two subscribers passed. Process checks do not prove stability upon power loss.

In [three new pairs per transport](evidence/paired-ready.json), with 10 files, the median number of receiver journal calls decreased from 60 to 40 for Kafka and from 72 to 52 for S3. For Kafka, the new version won two pairs, with a median change of -17.06% per pair. For S3, one pair was won, with a median change of +2.72%. For Kafka, individual median control and candidate times are 1.314 s and 1.352 s, respectively; for S3, they are 3.990 s and 2.541 s. The impact of variance is significant. [Calculation rule](batching.md) and [script](runner/paired.py).

## Measurement limits

One receiver, one partition, seed 41. On 10 files this is [JVM](evidence/profile-A.json), [Kafka](evidence/profile-B.json), and [S3](evidence/profile-C.json). On 1000 files this is [JVM](evidence/profile-many-A.json), [Kafka](evidence/profile-many-B.json), and [S3](evidence/profile-many-C.json). Each file contains 1 048 576 bytes. Runs are sequential, one dimension per cell, on separate local brokers. During profiling, C on the host also loaded and collected the experiment's storage snapshot. These values help identify expensive operations. For ranking implementations, repeated measurements with identical resources are needed.

* [Watcher](../tests/acceptance/observer.py) measures the time from the start of the first publication to the last correct length and SHA-256 verification. Status and receipt acquisition times are moved to observed_confirmation_ns. Diagnostic intervals in tables are divided by 10⁶, seconds in text by 10⁹. Counter changes in Rust between two status calls include operations until receipt polling and service logging of the previous status response. Therefore, for 1000 files, the receiver shows 2001 file installations instead of 2000.
* [JVM temporary build](runner/legacy_profile.py) measures System.nanoTime around operations in source copies. The numbers include nested calls and overlapping coroutines. For example, producer_send includes json_encode, assemble includes base64_decode and write. poll_nonempty includes json_decode. commit_async_call measures return from a call, the broker response was not measured separately. Warm-up is excluded. Original JAR is preserved.
* In [Rust](../crates/franzfer-agent/src/telemetry.rs), the call time of the journal includes queuing and execution. [Executor](../crates/franzfer-state/src/writer.rs) distinguishes tasks that modify counter total_changes from others. This is not a number of fsync operations or transactions. ready, intent, delivered, position, record_receipts, and ack_receipts are included in the journal. sender_kafka includes wire_encode; sender_capture includes directory synchronization. output_prepare includes name verification, copying, synchronization, and hashing. Simple operations are included in kafka_poll, including after publication completion. Nested times or durations of two processes cannot be summed.
* In [load run](runner/run.py) unique published strings were separately read after warm-up. This is an observation moment depending on scan frequency. The counter valid_at_publish_observation is taken from the last directory traversal. JVM does not have such a marker.

## Original JVM client on 1000 files

The first [run](evidence/profile-warmup-failed-A.json) stopped on heating check before sending load. The observer read content differing from expected. Later the file matched. In the second [run](evidence/profile-many-A.json) the last correct copy appeared after 142.845 s. Receipt failed. In the [event statistics](evidence/profile-many-A-observer.json) there are 675 mismatches for 108 different names, 108 subsequent fixes, and 15 events of re-occurrence or change of already verified file. This does not prove 15 repeated imports into the receiving application.

* Publisher waited cumulatively for file readiness of 2109.16 s across overlapping coroutines. Inside send_file, 815.26 s accumulated. Creating 1000 producers took cumulatively 22.01 s, reading took 26.28 s, Base64 took 1.68 s, send took 16.07 s including 2.54 s of JSON serialization, waiting for Future took 22.04 s, closing took 1.11 s, archiving copy took 18.37 s. Time intervals for coroutine and queue scheduling are not separately identified. These sums cannot be subtracted from 142.845 s or sorted by their contribution to the critical path.
* The receiver performed 42 non-empty polls over 27.72 s total. JSON deserialization took 16.49 s. Among 1182 build calls over 50.91 s, Base64 decoding took 12.31 s, writing took 38.15 s. 1171 copy calls to output took 63.52 s, 1000 copy calls to archive took 21.54 s. Copy timers include both completed and failed calls. Asynchronous commit placement took 1.91 s.
* Serialized 2000 values, deserialized 2342. Range of offsets for individual topic after experience [0, 2001), including warm-up. I cannot confirm where the additional deserialization calls came from. Their total time cannot be used as a measure for exactly 2000 successful decodings.
* The volume of values sent by JVM is 1 398 333 000 bytes versus 1 049 020 000 bytes by Franzfer. Savings (1 − 1 049 020 000 / 1 398 333 000) × 100 ≈ 24.98%. The number of records, metadata format, parallelism, and delivery guarantees differed. This is a comparison between two pipelines. For an isolated format comparison, the same processing code is needed with a replaceable codec.

## Kafka on 1000 files

The publisher completed publication approximately after 85.933 s. Then 202 files were checked. The last file passed verification after 236.660 s. The difference of about 150.73 s shows that the sender's acceleration alone will not eliminate the receiver's lag.

* Sender spent 12.50 s on group acquisition, 4.30 s on snapshot reading and hashing, 4.16 s inside Kafka sending, and 79.45 s on journaling, including subsequent receipt processing. In 134.56 s poll, receipt waiting is included. 4000 Kafka values consumed 1 049 020 000 bytes, exceeding the original 1 048 576 000 by 444 000 bytes. Another 310 000 bytes were used by 2000 reverse receipts. Broker keys, TLS, and auxiliary data are not included here.
* The receiver spent 85.32 s in the journal, 81.87 s in directory synchronization, 32.26 s in build synchronization, and 31.06 s in delivered copy synchronization. These operations are sequential on this build. Together, this accounts for approximately 97% of the 237.48 s confirmation interval. The journal portion separately equals 85.32 / 237.48 ≈ 35.9%. Of the 85.32 s within changing tasks, 84.82 s passed, and 0.12 s within others. Queue and overhead outside the executor account for approximately 0.38 s. This measurement does not show the exact fsync fraction within SQLite.
* The READY and OUTPUT_INTENT operations took 20.06 and 26.87 s, respectively. In the next build they are combined for regular new files. The achievable savings cannot be equated to the sum of the two operations. One long-lasting transaction remains until delivery and a separate commit follows it.
* Total encoding duration: 0.476 s, decoding: 0.157 s. Receiver: 888 / 100 = 8.88 processor seconds per 237.48 s observation, sender: 584 / 100 = 5.84. This aligns with expected I/O behavior. Removing only the journal under constant time for other operations would leave the receiver with over 145 s of file and directory synchronization. This is an arithmetic estimate; a run without the journal was not performed.

## S3 on 1000 files

The last publication was observed after 352.820 s, by which time 999 files had been checked. The entire path took 352.974 s. Lag similar to B is not observed.

* At the sender [version loading and validation](../crates/franzfer-agent/src/s3/mod.rs), it took 177.76 s, including snapshot reading, PUT request, and HEAD confirmation. The journal took 100.90 s, local version marker saving 54.40 s. Kafka Claim transmission took 0.65 s. 257 000 bytes of Kafka values do not include the S3 object body.
* At the receiver, GET with SHA-256 verification and downloaded file synchronization took 60.88 s, journal 111.65 s, directory synchronization 91.40 s, output copy synchronization 60.75 s. Network time within the SDK was not separately identified. From these numbers, no conclusion can be drawn about the superiority of one SDK over another.

## Libraries and parallelism

[Versions are fixed in Cargo.lock](../Cargo.lock). For the current profile, I'd keep rust-rdkafka, rusqlite, and Tokio. [FutureProducer](https://docs.rs/rdkafka/latest/rdkafka/producer/struct.FutureProducer.html) has its own polling thread. [Franzfer Sender](../crates/franzfer-agent/src/send.rs) uses a window of parts, but [session cycle](../crates/franzfer-agent/src/main.rs) sequentially processes files. Adding Tokio threads by themselves does not parallelize this cycle.

[Separate test](../crates/franzfer-state/examples/parallel_io.rs) takes 10 files from the cache into memory. For each file, creation, writing, sync_all, and SHA-256 reading are performed. Four rounds with reordering. [Medians](evidence/parallel.csv) for simultaneous tasks 1, 2, 4, and 8 equal 503.55, 427.42, 299.78, and 254.53 ms respectively. This is the potential parallelism of private copies. The test does not include SQLite, Kafka, and final name delivery.

Next experiment for B — up to four independent preparation operations with total byte limits. Dedicated streams are suitable either via [spawn_blocking with parallelism limitation](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html). The partition owner preserves delivery order, checks name conflicts, and advances only continuous durable prefixes. OUTPUT_INTENT permissions cannot be pre-issued to the entire group. For C, simultaneously check two independent loads with preservation of identifiers and claim order. The version marker must not be removed before autonomous recovery verification.

## Repetition

The first command reads saved JSON and CSV. The historical paired comparison is in [paired-ready.json](evidence/paired-ready.json). To repeat diagnostic runs, prepared test environments, a copy of the old client build tree, Gradle cache, and the current Franzfer release build from S3 are required. Hashes of the original builds are specified in JSON. The new build includes subsequent optimizations and will produce a different profile.

```powershell
python -B benchmarks/runner/stages.py
python -B benchmarks/runner/legacy_profile.py build
python -B benchmarks/runner/legacy_profile.py run --scenario many --load
python -B benchmarks/runner/trial.py smokeb B --release --scenario many --load
python -B benchmarks/runner/trial.py smokec C --release --scenario many --load
./tools/check/linux.ps1 -Command 'cargo run --release --locked -p franzfer-state --example parallel_io -- /build'
```
