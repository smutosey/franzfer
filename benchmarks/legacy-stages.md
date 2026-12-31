# What does the original JVM client do?

JVM source references use file names and line numbers from the [separate client archive](../docs/legacy-analysis.md).

The analysis used a local copy of the original Kotlin sources. Only the diagnostic probe is included here. Parameters are taken from [Lab Run A, lines 78–107](runner/legacy.py#L78) with [one partition and one replica](runner/legacy.py#L35). cron values and timeout set the schedule and wait limit. Based on them, actual delays cannot be computed.

## Sender A

| Stage | What is included in the operation |
|---|---|
| Search | FileSendingServiceImpl, 54–55 (`FileSendingServiceImpl.kt#L54`) and 195–245 (`FileSendingServiceImpl.kt#L195`). Scheduled once per second, the directory is scanned, and up to 100 files with matching names are added to the queue. A coroutine is launched for each file. The queue limit does not guarantee 100 concurrently running threads. |
| Readiness | 62–104 (`FileSendingServiceImpl.kt#L62`). After a delay of 10 ms, the existence, size, and result of renameTo on the same name are checked. When the size changes, the check is repeated. The zero-sized file client attempts to delete. |
| Connection | 125–135 (`FileSendingServiceImpl.kt#L125`) and KafkaProducerServiceImpl, 55–63 (`KafkaProducerServiceImpl.kt#L55`). A KafkaProducer is created for each file. Constructor time is separated from the waiting for metadata or network inside send. |
| Reading and Base64 | FileServiceImpl, 33–66 (`FileServiceImpl.kt#L33`). BufferedInputStream, reading an array, Base64.encodeToString and emit with the file name, offset, length, and stream name in uuidFile. The return value of read by byte count is not verified. The built-in serialization timer also covers the emit handler operation and rounds down to seconds. |
| JSON and sending | KafkaMessages, 7–25 (`KafkaMessages.kt#L7`) and FileSendingServiceImpl, 106–161 (`FileSendingServiceImpl.kt#L106`). Jackson writes JSON inside the Kafka serializer. Part of it involves one send without a key and a coroutine that calls Future.get. With acks=all, the sender waits for awaitAll and closes the producer. JSON duration occurs during the send call. Individual Future waits may overlap. |
| Archive | 172–187 (`FileSendingServiceImpl.kt#L172`) and FileServiceImpl, 98–146 (`FileServiceImpl.kt#L98`). After successful delivery, the original is copied to an archive and then deleted. Receipts from the final receiver are not awaited. |

## Receiver A

| Stage | What is included in the operation |
|---|---|
| Kafka reading | FileReceivingServiceImpl, 24–33 (`FileReceivingServiceImpl.kt#L24`) and 55–80 (`FileReceivingServiceImpl.kt#L55`). One consumer subscribes to the topic. On each scheduled call, directories are checked and one poll is performed with a 1-s timeout. Inside the poll deserializer (`KafkaConsumerServiceImpl.kt#L55`) invokes Jackson readValue (`KafkaMessages.kt#L22`). |
| Grouping | 90–116 (`FileReceivingServiceImpl.kt#L90`). Within a single poll, grouping occurs by file name, and an async task is launched for each group. The temporary file name is determined by the file name and topic. uuidFile is not included in the group. |
| Base64 and recording | FileServiceImpl, 74–89 (`FileServiceImpl.kt#L74`). Among the parts of the group, the first one is selected at each offset; Base64 is decoded into memory. A RandomAccessFile is opened in rw mode on the group. A single position write is performed at the offset without checking the number of written bytes and without explicit force. |
| Completion | 47–52 (`FileReceivingServiceImpl.kt#L47`) and 118–149 (`FileReceivingServiceImpl.kt#L118`). Coroutines wait for the result of their group and compare only the length. Recording the last part may provide the required length in case of a skip in the middle. There is no SHA-256 verification or map of all parts. Then copyTo copies the output under the final name. After that, the temporary file is renamed and copied into the archive (`FileServiceImpl.kt#L126`). |
| Kafka position | 118–155 (`FileReceivingServiceImpl.kt#L118`). After launching coroutines, commitAsync is called without waiting for their completion. The call may precede recording, validation, and delivery. The duration of the commitAsync call does not measure the broker's acknowledgment time. |

## How many bytes per 1 MiB

For [test name synthetic-000000.enc](../tests/acceptance/observer.py#L23) and [666 531 bytes](runner/legacy.py#L89), the original 1,048,576 bytes are divided into 666,531 and 382,045 bytes. During full array reading of encoder (`FileServiceImpl.kt#L49`), 4 characters are read for every 3 bytes with padding of the last group. This results in 4 × ⌈666,531 / 3⌉ + 4 × ⌈382,045 / 3⌉ = 888,708 + 509,396 = **1,398,104 bytes**. The overhead added to the original data is 349,528 bytes, approximately 33.33%.

According to message schema (`KafkaMessages.kt#L7`), a compact string `{"fileName":"synthetic-000000.enc","msgText":"","off":0,"total":1048576,"uuidFile":""}` occupies 86 bytes UTF-8. With offset 666531 it occupies 91 bytes. In total, the calculated volume of two Kafka values equals 1 398 281 bytes plus bytes of two escaped stream names. Compression, Kafka metadata fields, and TLS are not accounted for.

In [configuration B](../deploy/examples/franzfer.toml#L19), which [the test environment reads](runner/run.py#L30), 1 MiB exceeds the limit of 786 432 bytes. [Sender B](../crates/franzfer-agent/src/send.rs#L193) sends Begin, two parts of 524 288 bytes each, and End. This is 1 048 576 bytes of payload plus [Protobuf envelopes and keys](../crates/franzfer-wire/src/lib.rs#L158). Receipts are sent separately. For [C](../crates/franzfer-agent/src/send.rs#L184), the content is stored in S3, and Claims are transmitted via Kafka.

## How to read the results

The observer's measurement ends at the verified output file. Archiving, receipt acquisition, and offset commit may conclude later. The durations of coroutines for different files cannot be summed to obtain the total game time. To compare codecs specifically, separate measurements on identical content and segment boundaries are required, without disk or broker involvement.

[Audit A](integrity.md) recorded incomplete reads of 136 names out of 1000, and in a separate load it detected a file of correct size with zeros instead of 58 parts during proper messages in the topic. The specific operation causing the corruption could not be identified. These observations do not provide an estimate of the time required for integrity checks and reliable delivery on JVM.
