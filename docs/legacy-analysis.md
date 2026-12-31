# From kafka-client to Franzfer

[Overview Franzfer](../README.md) · [Current Architecture](architecture.md) · [Comparison of Implementations](../benchmarks/README.md)

This is the original client parse in Kotlin/JVM. The suggestions below reflect an early design phase. For Franzfer development, use [KFTP/1 specification](../protocol/README.md) and [work plan](../ROADMAP.md). Source references use file names and original line numbers from the private JVM archive.

**The solution I would adopt: Keep the agent with the familiar directory interface.** Make the unit of accounting the transmission of a specific package to a specific recipient. In a closed segment, retain the possibility of routing the entire package through Kafka. If all recipients have access to a shared storage, for large packages transmit only the immutable object description through Kafka. The choice is determined by the routing policy.

The question that the on-call service should answer is: "Where is the package, who has acknowledged receipt, and to whom can delivery be safely redelivered?"

## Check boundaries

Source — kafka-client-master.zip provided, SHA-256 hash `20F241E175111D5B6A58E2E5F2AED2FFCA3A3B07612F8BD7C18A5763CC070F1A` from Get-FileHash. The archive is excluded from this distribution. Search the unpacked tree by file name. The suffix `#L` indicates the original line number. The example workflow uses an optional verification gateway and a receiving application. Suggestions below are project solutions; performance has not been measured.

Static analysis of sources, configurations, documentation, and deployment has been performed. The positional recording in Java was separately verified. During initial parsing, the full service with brokers did not start. Later, [standalone JVM checks](../benchmarks/integrity.md) was executed, including verification of the test partition content. The archive lacks gradle-wrapper.jar and the src/test tree. Build settings (`settings.gradle`), Gradle (`build.gradle`), and wrapper (`gradle-wrapper.properties`) refer to internal repositories. Library versions in the build file are the declared dependencies; actual dependency resolution cannot be confirmed. Industrial cluster parameters, general storage availability, and actual incidents from the archive cannot be determined.

## How the original version works

1. Micronaut Factory (`ApplicationConfiguration.kt#L44`) creates handlers for route lists and schedules them via cron. Kafka sender (`KafkaProducerServiceImpl.kt#L55`) and Kafka receiver (`KafkaConsumerServiceImpl.kt#L55`) apply local parameters to shared ones. In example of README (`README.md#L20`), acks=all is specified, auto-commit is disabled, and earliest is set. The code does not enforce this configuration. Upon startup, the input, destination, and temporary directory paths are checked by constructors, so automatic creation during subsequent reads does not compensate for their initial absence.
2. Scanner (`FileSendingServiceImpl.kt#L195`) lists the directory, optionally with subdirectories, checks the regular expression on the name and free space in the queue. Readiness check (`FileSendingServiceImpl.kt#L62`) waits for an interval, compares sizes, and calls renameTo on the same path. On successful renameTo, the zero-byte file is deleted. Default interval 10 ms (`ApplicationProperty.kt#L11`), in Ansible (`playbook.yaml`) example with 1000 ms, Docker and external role.
3. Reading (`FileServiceImpl.kt#L33`) stream. JSON message (`KafkaMessages.kt#L7`) contains fileName without directory, msgText in Base64, byte offset off, current size total and uuidFile. The last field is filled with the stream name. Sending (`FileSendingServiceImpl.kt#L125`) creates a producer on the file, sends records without keys, waits for Future.get in a coroutine, then awaits all and closes. On success, the source is archived or deleted. There is no feedback to subscribers.
4. Receipt (`FileReceivingServiceImpl.kt#L75`) performs a poll on schedule. The result is grouped by name within the poll. Assembly (`FileServiceImpl.kt#L74`) retains the first part for each offset within the group and writes bytes to positions. The temporary name depends on the file name and topic. If the length matches total of the first record, the file is copied to the output directory taking into account overrideFiles. Then the temporary file is archived or deleted. On exclusion of copying, the code attempts to rename the temporary file with a timestamp.
5. Archiver (`FileServiceImpl.kt#L98`) sets the date, copies and deletes the original, and on error attempts error_move_to_arch. Metrics (`AppMetricsImpl.kt`) counts files, coroutines, queue, time, and version. The receipt counter increases until archiving. Neither counter confirms pickup by the receiving application.
6. Vault parameters (`bootstrap.yml`) by default disables configuration retrieval from Vault. HASH (`EncodeFileConfiguration.kt#L29`) initiates configuration rewrite, DECODE (`DecodeKafkaProperty.kt#L19`) performs reverse transformation. Jasypt password (`EncoderConfiguration.kt#L19`) depends on the host and working directory. This is reversible parameter encryption. The client does not decrypt the transferred files or verify their signatures.

## Where delivery fails

**Critical.** Missing parts may go unnoticed. Checked only for length (`FileReceivingServiceImpl.kt#L47`), the hash field is transmitted empty (`FileReceivingServiceImpl.kt#L102`). Local experience on Windows, Liberica JDK 21.0.5, with a new temporary file and the same FileChannel.write yielded the following result.

```java
// r — new empty RandomAccessFile in rw mode
r.getChannel().write(ByteBuffer.wrap(new byte[]{7,8,9}), 6);
// length == 9, bytes read [0,0,0,0,0,0,7,8,9]
```

3 bytes recorded at offset 6, record end is 6 + 3 = 9. The client condition is true, the first 6 bytes were not received. [Java FileChannel](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/nio/channels/FileChannel.html#write(java.nio.ByteBuffer,long) does not guarantee the content of the interval. Even with sequential Kafka reading, polls from different tasks may complete in reverse order. Experience verifies the condition; I cannot confirm the frequency of such events in production.

**Critical. Read position precedes write.** Lines 90–155 (`FileReceivingServiceImpl.kt#L90`) launch async, then individual launches and call commitAsync without waiting. A sequence "successful commit → process stop → unwritten portion" is possible. After launch, reading continues from the [committed position](https://kafka.apache.org/26/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html). A simple replacement with commitSync at the same location preserves the error. Even waiting for all tasks is insufficient if an error result is skipped or temporary disk is lost during node switch.

**Critical.** No stable identity. Multiple directories with the same name, repeated sending, and leftover from old build use the same temporary path. There is no binding of all file parts to a single partition for [entries without a key](https://kafka.apache.org/26/javadoc/org/apache/kafka/clients/producer/ProducerRecord.html). In a group with multiple agents, parts may end up on different VMs. Even with a key during rebalancing, the new partition owner must restore previously received parts.

**High priority. Sender may stop progressing.** When send=false (`FileSendingServiceImpl.kt#L172`) the file remains in the queue, the next pass excludes it. After all slots are filled, new files are not taken. Waiting for readiness is not time-limited. A stable size during a short pause does not prove source closure. In the read and write cycle (`FileServiceImpl.kt#L43`) actual read and write byte counts are ignored. EOF reading, complete buffer writing, and chunkSize > 0 must occur.

**High priority. Directories — part of the protocol.** copyTo directly into the final name (`FileReceivingServiceImpl.kt#L124`) allows a neighboring program to see an incomplete copy. The results of renameTo, archiving, and a series of delete operations are ignored. During recursive traversal, the subdirectory error_move_to_arch might again be sent. Entry, working area, archive, and quarantine must be scanned and verified on startup. The message name is used directly in the path. Apply [OWASP Safe Identifier Rules](https://cheatsheetseries.owasp.org/cheatsheets/File_Upload_Cheat_Sheet.html#filename-safety), generate internal names locally, prohibit traversal outside the directory, link navigation, reserved names, and case-insensitive ambiguities. Check sizes, ranges, and quotas before allocating space.

**Operation.** Validator (`KeystoreValidator.kt#L19`) selects JKS, although the README example specifies truststore type PKCS12. Without parameters, it only logs passive mode. I cannot confirm actual route disablement via this code. For a secure profile, verify final route configuration, storage type, and certificate availability. Remove configuration logging on startup, retrieve secrets externally. Prometheus (`application.yml`) is marked sensitive=false, the application listens on 0.0.0.0, labels contain paths. Limit access and replace paths with route identifiers. External port accessibility from the archive cannot be set.

## Which transport to choose

| Conditions | My recommendation | Price of the solution |
|---|---|---|
| Kafka is the only allowed channel | Save binary transmission via Kafka. If the packet with headers fits within the client, topic, and broker limits, use one entry | For large files, assembly and reconstruction are required. The stream is charged with broker disk and reading each group |
| Internal object storage is allowed, especially for large archives and frequent repetitions | [Claim Check](https://developer.confluent.io/patterns/event-processing/claim-check/) — encrypted object and event with a pointer to the exact version | Additional rights, availability, agreement between two systems and assembly of orphaned objects |
| One recipient, direct route allowed, no need for receipt log entry | Consider the existing managed file transfer (MFT) or SFTP with receipts | Independent distribution, storage, and verification must be checked in the specific product or implemented separately |

For the object variant, first register the intent locally, load the object under an immutable ID, verify size and checksum, store the version and event in a reliable publication queue. After Kafka acknowledgment mark the event as published. In case of failure between loading and state writing, verify the object by ID; if the result is ambiguous, retry with the same ID. Periodic verification of objects without events and events without available objects is required. Store a logical pointer in the message, without passwords or temporary links. The receiver allows access via a configured list of stores. Delete according to retention policy, taking into account mandatory receipts and read retry window.

**Volume model.** Let B be the volume of encrypted files per day, G be the number of groups consuming the entire stream, R be the number of replicas, D be the storage duration in days. For binary data without compression, overhead, duplicates, or additional archiving, the disk volume of Kafka is estimated as B × R × D, and client read volume per day as B × G. For Claim Check, the same volume B × G is read from storage if all clients download the file. The gain is offloading from Kafka, not the disappearance of byte transfers. The threshold for selection by size I would define on the test environment.

## Delivery contract for external applications

Proposed scheme for the described process, if the policy allows transmission of the encrypted original to an archive.

```text
Inbound gateway → encrypted package
                 ├── archive group → store original → archive receipt
                 └── crypto gateway group → policy checks
                         ├── failure → quarantine and notify
                         └── success → application input → application receipt
```

Archive and verification gateway receive independent copies through different group.id. Replicas of one function divide work within the group according to [Kafka rules](https://kafka.apache.org/26/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html). The original transfer event alone cannot authorize downstream processing. If both archiving and successful verification are required to start, preserve both receipts by ID and proceed to the next stage only after both have been received. If signature, archive, and receipt arrive separately, describe the package composition via manifest and issue a single readiness token for the complete set. Keys and decrypted data shall remain in the authorized zone.

Split three identifiers. transferId is stable across all technical retries of a transfer. deliveryId links a transfer to a logical receiver. businessId identifies a package in the application system according to its rules. Files with the same name may belong to different transfers. A re-encrypted package may have a different set of bytes. The hash of the encrypted file verifies integrity during transfer and does not replace signature verification or business deduplication.

For each delivery, store the route version, mandatory and optional recipients, deadlines, and expected receipts. Distinguish between "published", "reliably received by agent", "issued to catalog", "archived", "verified", "received by the receiving application", and "rejected". The latter statuses are reported by the respective system. The absence of a file in the incoming directory does not confirm processing. If the return channel is disabled, record the result locally for verification. The sender must not indicate unconfirmed delivery.

Example operational resolution — archive confirmed receipt, crypto gateway is unavailable. Retry delivery to the crypto gateway only from the preserved original with the same deliveryId. If the receiving application could have accepted the package but the receipt is lost, first request the result by businessId. When neither the request nor deduplication exists at the receiving application, stop automatic reissue and send for manual verification. [Transaction guarantees Kafka](https://kafka.apache.org/41/design/design/#message-delivery-semantics) themselves do not cover the external file system or the receiving application.

## Kafka protocol for the closed segment

1. **Capture.** The source ends recording by renaming from .part or by transmitting a readiness marker with package metadata. The agent takes the ready immutable file into its own working area. The ID is written to a persistent name or journal before the first delivery. After restart, the journal and files are verified. If the old source cannot be modified, provide observation mode with timeout and snapshot verification, explicitly indicating its weaker guarantee.
2. **Transfer.** For a small file — one binary message with metadata. For a large file — start with protocol version, ID, and size, followed by parts indexed with byte data, ending with the number of parts and SHA-256 of the original encrypted bytes. Compute hash during reading. Key — transferId; partition is selected once and retained for repeats. Do not change the partition binding during transfer expansion. For data with the same key, store all parts without compaction. Configure acks=all, idempotent producer, and verify [replication and retention settings](https://kafka.apache.org/41/configuration/topic-configs/) under failure scenarios. Idempotent producer does not eliminate retransmission at the application level.
3. **Receipt.** One owner of the poll cycle. Working tasks are limited by the number of bytes in processing. On overload, suspend partitions while continuing to serve consumers. Preserve parts by ID, verify index, length, range, and metadata consistency. Duplicate part reception is safe; conflict — quarantine. For fixed-size parts, use a bit map, checking the length of the last. All indexes, final message, size, and hash match are required. For incomplete transfers — timeout, signal, and recovery.
4. **Position.** Disable autocommit. For each section, confirm only the continuously processed sequence of received records. For example, if records at offsets 40, 41, 42 are reliably preserved and records 40 and 42 are saved, the next safe offset is 41. On section rollback, cease issuing new tasks, discard late results from the previous owner, and preserve the safe offset. A corrupted record can be skipped only by explicit policy after reliable quarantine and cause registration.
5. **Recovery point.** For the initial simple release, hold position until file completion and stable result registration; on failure, restart from the beginning of the unfinished transfer. Cost — repeated neighbor messages and position lag if parts of different files are mixed. Limit the number of concurrent transfers within a section. When committing in parts, first ensure byte and journal preservation for the new section owner. The local database on the previous VM does not solve this task. Set Kafka retention period to maximum possible duration, transfer, and retry, and monitor deletion by volume. To recover lost already-deleted records, the original must be preserved.
6. **Delivery.** Prepare the file on the same volume as the output, outside the observable set. Synchronize data, retain the delivery intent, publish [atomically by moving](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/nio/file/Files.html#move(java.nio.file.Path,java.nio.file.Path,java.nio.file.CopyOption...), and store the result with a receipt awaiting delivery to the receiver. Check support on the specific volume. In case of absence, use a mutually agreed marker with the receiver. Do not rely on universal rejection upon name collision. A failure between publication and result storage requires verification with the receiver.
7. **Storage.** Separate successful delivery and source cleanup. Archive failure re-attempts archiving without new publication. Store deduplication journal for at least the agreed replication window. Link last copy removal to route policy. On disk space shortage, halt capture and signal, without silent deletion.

## Performance, language, and delivery

First eliminate visible expenses in the code.

- In example README (`README.md#L30`) the part occupies 666 531 bytes. According to [RFC 4648, §4](https://www.rfc-editor.org/rfc/rfc4648.html#section-4) Base64 occupies 4 × ceil(666 531 / 3) = 888 708 bytes, verified by Java Base64. The difference is 222 177 bytes, or 25% of the encoded volume to JSON and compression. This is not a network speed prediction. Compression should be tested on real types of encrypted data.
- The long-lived [KafkaProducer](https://kafka.apache.org/26/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html) on a compatible set of parameters and credentials. Limited window of unacknowledged bytes and callbacks instead of blocking get on each partition. Check [idempotence settings](https://kafka.apache.org/41/configuration/producer-configs/) for the selected version. Kafka 4.1 documentation is used for design, not as evidence of current client 2.6.0 settings.
- Do not materialize the entire directory tree before selecting the first files. Use notifications for low latency and periodic traversal for validation. Remove full traversal of the temporary directory after each poll and detailed logging of each part in normal mode. Separate queues for small and large files if measurements indicate starvation of short tasks.
- Instead of the number of coroutines as the main indicator — the age of the oldest unverified package by recipient, time from readiness to delivery and to application receipt, bytes in queue, free disk space, overdue builds, hash mismatches, duplicates, lag from Kafka deletion boundary — store transmission ID in the journal, without separate metric rows per ID.

**My language choice.** Update the current client to Kotlin. For the new distributable agent, verify Rust + [rust-rdkafka](https://docs.rs/rdkafka/latest/rdkafka/) based on [librdkafka](https://github.com/confluentinc/librdkafka). The native library supports Windows and Linux. It is necessary to prove the feasibility of a specific build with the used certificates, authentication mechanisms, corporate cryptographic providers, and offline update processes. Do not promise a single autonomous exe or memory gain until the full package has been verified. If adapting the connection proves costly, remain on JVM with the same protocol.

| Environment | Proposed shipment | What to check |
|---|---|---|
| Windows | Signed package, [Windows Service](https://docs.rs/windows-service/latest/windows_service/), service account | Directory and network resource permissions, antivirus locks, long names, restart recovery |
| Linux | Package with [systemd unit](https://man7.org/linux/man-pages/man5/systemd.service.5.html), separate user, working directory and journal | Permissions restrictions, recovery after SIGTERM, disk full |
| Kubernetes | OCI image and Helm. Agent next to the application with a shared volume or a separate route handler with [persistent volume](https://kubernetes.io/docs/concepts/storage/persistent-volumes/) | One active owner of the input directory. The PVC of a specific replica should not follow the Kafka partition. Test node failure, partition reassignment, and volume unavailability |

A single kernel, configuration, and CLI for route checking, status verification, address rechecking, and address duplication. On shutdown, release the grab, terminate, or preserve active work, confirming only safe offsets. On temporary Kafka unavailability, show degradation and increase retry intervals. Do not turn general infrastructure failure into a cycle of restarting all agents.

## Transition and verification

**Urgent, no language change.** Remove early commit and write races, verify range coverage, safely deliver the file, introduce explicit policy for empty files, free queue space on error while preserving the job for retry. Until format change, limit simultaneous identical transfers and do not split builds across VMs. Old fields do not provide a reliable way to separate already mixed identical files. Suspect builds must be verified against the original.

**New format.** Separate topics and groups, canonical binary examples for both implementations. First, apply shadowing technique to an isolated directory with verification against originals. Do not run two scanners that delete the same source files. Switch routes after comparing the last old and first new transmission. On rollback, freeze output and verify the journal, exclude re-import into the receiving application.

**Acceptance tests.**

| Impact | Required result |
|---|---|
| Last part of the first, skip the middle, two different parts with one index, corrupted bytes | No delivery of a corrupted file, diagnosed cause |
| Same names from different directories, duplicate already issued ID | Different transmissions are not mixed; technical repetition does not generate a second output |
| Stop after sending to archive, after local recording until commit, after delivery until receipt | Recovery from the journal or explicit verification in case of uncertainty |
| Change of partition owner in the middle of a file, loss of Pod together with local disk | Recovery from available medium or full re-read |
| Disk is full, folder is inaccessible, archive is occupied, broker is disabled | Limited queues, no loss of a single copy, operation resumes |
| Archive is working, crypto gateway lags, the receiving application did not return status | The state of each recipient is visible; successful stages are not repeated. |
| Kafka or object storage period expired | Clear signal of break and controlled recovery from original |

For comparison, take the original client, optimized in Kotlin and Rust with the same new protocol. Compare on identical hardware, disks, channel encryption, Kafka configuration, and anonymized size and burst distributions. Run separately: many small files, large archives, and mixed traffic with a slow consumer. Measure only correctly delivered files and useful bytes per second, p50/p95/p99 latencies, CPU, peak RSS, disk and network traffic, recovery time. Isolate the format effect from the language effect.

**What determines the final choice: the matrix of allowed connections, volume distribution and maximum simple threshold, reissue feasibility, presence of package identifier and the receiving application receipts, storage requirements for the original, and allowable cryptographic providers.** Without these data, it is impossible to justify the numerical size threshold, number of partitions, or savings from Rust.
