# What restores the original JVM client

JVM source references use file names and line numbers from the [separate client archive](../docs/legacy-analysis.md).

[Scenario](runner/legacy_restart.py) · [Results and checksums](evidence/legacy-restart.json) · [Reading on delivery](evidence/scaling-visibility.jsonl)

**Conclusion.** Reassembly works if all previously confirmed parts are indeed written to the surviving temporary file. The original receiver may fix the Kafka offset even in case of failure to write to tmp. During subsequent tail writing, the length is insufficient for fullness verification.

## What does the code do

* Receiver policy (`FileReceivingServiceImpl.kt#L94`) groups messages from poll by file name and creates write jobs. The name of the temporary file includes the original name and topic.
* Recording parts (`FileServiceImpl.kt#L74`) opens a RandomAccessFile in rw mode, decodes Base64, and writes at offset. This is a byte offset within the file. Kafka offset is a separate position of a message within a partition.
* Verification (`FileReceivingServiceImpl.kt#L47`) compares length with totalSize. If a gap is created in the middle or at the beginning by the last part of the record, such verification may pass. The map of received ranges and the source SHA-256 in this verification are missing.
* Coroutine delivery and commitAsync (`FileReceivingServiceImpl.kt#L118`) are launched without a common success boundary. await is inside [launch](https://kotlinlang.org/api/kotlinx.coroutines/kotlinx-coroutines-core/kotlinx.coroutines/launch.html), which immediately yields control. The loop calls commitAsync after launching tasks, even if the fragment write result was negative. The call itself does not prove commit success. In practice, offset is read separately by the broker. [KafkaConsumer](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) resumes reading from the saved group offset when data and offset are available.
* At the end of run, temporary files are listed for logging. A separate re-output of all detected tmp upon startup in this code is missing.

## Failure to record, stop, and restart

Only synthetic data. One new topic with one partition and a separate group on the local smokec. The original JAR is verified against a known SHA-256. In [configuration](runner/legacy.py#L105) auto commit is disabled. One receiver container, same volume, and the same group before and after SIGKILL. Messages are sent by the test producer with fields from the original KafkaMessages (`KafkaMessages.kt`). This is an isolated receiver test.

1. For two inputs instead of the expected temporary file, a pre-created named directory blocking writing is used. Writing is allowed in all other paths.
2. Four messages were sent with Kafka offsets 0–3. This are the first parts of resume and hole, each 32 KiB, all blocked and control before. After checking position 4 on the broker, the process was forcibly stopped with exit code 137. Before restart, the first resume fragment and control before were verified. Only two empty directories, simulating failure, were removed.
3. While the receiver is paused, the last resume and hole parts of 16 KiB are sent along with a control after. In the topic, all 7 messages are stored, with boundaries at 0 and 7. The group offset is still 4.
4. After restart the position reached 7. After 2 s the exchange content was taken, sizes and SHA-256 were verified. The table below shows observations from this run.

| File | Result |
|---|---|
| resume.enc | The first part is saved. After appending, the size of 49 152 bytes and SHA-256 matches the expected values. |
| hole.enc | The first part was not recorded. The file was issued with the same 49152 bytes, SHA-256 matched the control sequence consisting of 32768 zeros and 16384 bytes of tail. |
| blocked.enc | The only message entered the confirmed position after write failure. The file in exchange is not found upon verification after restart. |
| before.enc, after.enc | Both control deliveries are present. |

Scenario proves position retention on write failure in this run. This combination of artificial disk error and subsequent SIGKILL. It does not measure the probability of an accident during normal operation, loss upon power failure, or the behavior of other application versions. A separate process failure between a successful commit and a recording that has not yet started here was not injected. The possibility of such an order follows from the code.

## What does an external reader see

In regular runs, the observer reads only [archive/exchange](runner/legacy_observe.py#L21), which corresponds to /data/exchange in the receiver container. It does not read the temporary directory /data/tmp. In the source code (`FileReceivingServiceImpl.kt#L126`), tmp.copyTo opens the path with the final name until the copy is complete. The subsequent renameTo relates to archiving.

In [event sample](evidence/scaling-visibility.jsonl) all events by name with at least one corrupt read are retained. On 1, 2, and 4 CPU there are respectively 20, 30, and 26 names with 20, 26, and 21 reads. In all three runs each such name later passed verification. For synthetic-000246.enc in the 2 CPU run, first 647168 bytes are read, then 1048576. The difference in start read timestamps (5179287470413 − 5179251830176) / 10⁶ = 35.640237 ms. This is an observation interval, not the exact copy duration. Above events do not relate to irreversible fragment loss in the synthetic test.

In Franzfer [preparation](../crates/franzfer-agent/src/fs.rs) and [publication](../crates/franzfer-agent/src/receive.rs) are separated. On Linux, the final name is created using [renameat2 with RENAME_NOREPLACE](https://man7.org/linux/man-pages/man2/rename.2.html) for an already verified file within the same filesystem. This is a property of a single file. With multiple names, a failure between installations is possible. Therefore, intentions are logged before installation, and after directory synchronization, delivery is confirmed. The journal does not confirm processing by the receiving application.

To run the benchmark, start `.local/lab-venv/Scripts/python.exe -B benchmarks/runner/legacy_restart.py` from the root directory with a prepared [setup](runner/README.md). The script creates only the receiver container, topic, ACL, and temporary volume. After the test, it removes the created container and volume. Existing brokers, S3, and their data are not stopped.
