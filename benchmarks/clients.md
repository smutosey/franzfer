# Directory-to-directory benchmark · 2027-01-01

[Results](../README.md#performance) · [Raw samples](evidence/clients.jsonl) · [Input generator](../tests/acceptance/observer.py)

This is a local snapshot, one completed batch per configuration. No confidence interval, cold start measurement or fault injection. The question is when an application watching the destination can read all the correct bytes.

## Conditions

- Docker Desktop on WSL2. One isolated Apache Kafka 4.1.1 broker (image ID `0bc1bb2478f4`), one new single-partition data topic per run, replication factor one. The broker was outside the client limit. Two listeners on that broker allowed mutual TLS and plaintext. No host ports exposed.
- One sender, one receiver and the observer shared a Linux container with two CPUs and 2 GiB. Input, private state and output used its writable layer. Same limit, different base images. Runs were sequential in the order below. Cache and disk conditions could vary. Other host activity was not controlled.
- One 1 MiB warm-up transfer, one second pause, then 1,000 files of 1,048,576 bytes each. Generate each file with `write_sample(path, 41, index, 1048576)` for indices 0 through 999 before timing. Use the same warm-up bytes as index zero under a distinct filename.
- Start a monotonic timer immediately before renaming the prepared files into the watched directory. Poll after submitting the batch. Read pending final paths, check length and SHA-256, then wait 10 ms after each incomplete pass. Stop when every file has matched once. First-file times include submission and polling. A separate byte-for-byte check after the clients stopped confirmed all 1,000 names and contents for every row.
- All senders used 524,288-byte chunks. One warm-up plus the batch advanced Kafka end offsets by 4,004 for Franzfer (Begin, two Chunks and End) and 2,002 for each other run. No compression requested. Scheduling, checksums, retention, logging and durability policies differ. These are whole applications.

| Raw route | Client | Link | First verified, s | All verified, s | Early paths |
|---|---|---|---:|---:|---:|
| manym | OpenMSIStream | mTLS | 0.213 | 72.836 | 959 |
| manyp | OpenMSIStream | Plaintext | 0.635 | 70.836 | 934 |
| manyf | Franzfer | mTLS | 1.800 | 23.187 | 0 |
| manys2 | StreamSend | Plaintext | 2.616 | 38.541 | 0 |

## How to read the samples

Filter [JSONL](evidence/clients.jsonl) to `n == 1000`. Time values are seconds. Useful MiB/s equals `1000 / elapsed`. CPU seconds equal `sum(cpu)`, the change in each client process's user and system ticks from Linux `/proc/PID/stat` divided by ticks per second. The observer and broker are excluded. Both arrays are in **receiver, sender** order. Peak RSS is lifetime `VmHWM` in KiB divided by 1,024, including warm-up. These peaks can occur at different times. They do not measure total cgroup memory.

`early` counts paths once if any read before the first match had the wrong size or hash. A zero cannot rule out events between polls. This test assumes an application may read a filename immediately. [OpenMSIStream's disk writer](https://github.com/openmsi/openmsistream/blob/v1.8.8/openmsistream/data_file_io/entity/download_data_file.py#L366-L371) writes chunks into the output path. Applications using completion notifications have a different contract.

## Configuration and limits

- **Franzfer 0.1.0** used the Debian executable with SHA-256 `67df68326a08fbc34320c1734696e3ea1da7f556804a9c218b8973e7e9fc1b1b`. Standard Kafka profile, SQLite FULL, move delivery, receipts off, no additional archive. The private sender spool remains. Kafka requires [TLS in this client](../crates/franzfer-agent/src/kafka.rs#L37).
- **[OpenMSIStream 1.8.8](https://github.com/openmsi/openmsistream/releases/tag/v1.8.8)** used Python 3.13, confluent-kafka 2.16.2 and kafka-python 2.3.3. DataFileUploadDirectory and DataFileDownloadDirectory used two threads each, watchdog lag zero, producer linger zero, minimum fetch one byte and earliest reset. A wrapper translated two [admin client](https://github.com/openmsi/openmsistream/blob/v1.8.8/openmsistream/kafka_wrapper/consumer_group.py#L179-L202) keywords from `ssl_certificate_location` and `ssl_key_location` to `ssl_certfile` and `ssl_keyfile`. No changes to chunk handling. Franzfer and OpenMSIStream used the same Python base image and test identities for mTLS.
- **[StreamSend standalone](https://github.com/streamsend-io/docsify/tree/main/downloads)** Linux amd64 build dated 2025-08-15, archive SHA-256 `e97031112b65080922dbaa08d0fd3c6dbf872fec078c79c11a2cfc636cf61620`. Uploader and downloader used plaintext, minimum age and linger zero, earliest reset and the same chunk override. The uploader logged a lower recommended maximum. [Authentication options](https://github.com/streamsend-io/docsify/blob/main/authentication.md) differ from Franzfer's. Compare only within a listener. The two OpenMSIStream runs do not establish a TLS correction factor.
- Setup attempts before timing included a missing Franzfer replay topic and an observer that expected StreamSend's output subdirectory before it existed. The successful runs provisioned the topic and waited for the directory. Neither failed attempt reached the measured batch.

## Why Kafka Connect has no timing row

[FilePulse](https://github.com/streamthoughts/kafka-connect-file-pulse) and [SpoolDir](https://github.com/jcustenborder/kafka-connect-spooldir) ingest files into Kafka. A matching sink must also reconstruct the original names and bytes to complete this test. Timing ingestion alone would omit half of the operation. The [File Chunk source and sink](https://github.com/streamsend-io/file-chunk-connectors) would be closer. The documented [source](https://api.hub.confluent.io/api/plugins/markteehan/file-chunk-source/versions/latest) and [sink](https://api.hub.confluent.io/api/plugins/markteehan/file-chunk-sink/versions/latest) package lookups both returned HTTP 404 during this check. No Connect worker was benchmarked.
