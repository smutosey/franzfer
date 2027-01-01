# Kafka File Transfer Protocol · KFTP/1

[Franzfer](../README.md) · [Architecture](../docs/architecture.md) · [Recovery](../docs/recovery.md) · [Testing](../tests/README.md)

**Kafka File Transfer Protocol (KFTP)** is an application protocol defined by the Franzfer project. Franzfer is its reference implementation. Apache Kafka transports the records. KFTP defines their keys, Protobuf values, ordering and verification rules.

**KFTP/1** denotes major version 1. This specification describes version 1.0 for evaluation. It covers file bytes, optional delivery receipts and references to versioned S3 objects. The [0.1.0 packages](../CHANGELOG.md) ship with S3 disabled.

[Protobuf schema](kftp/v1/kftp.proto) · [Rust codec](../crates/franzfer-wire/src/lib.rs) · [Test corpus and independent verification](../tests/wire/README.md)

## Kafka Topics and Groups

The Protobuf package remains `kftp.v1`. Kafka routing uses `franzfer.v1.*`. See [namespace migration](../docs/cli.md#kafka-namespace-migration) before changing any existing route.

On Kafka-only SQLite FULL routes, [receipt delivery is optional](../docs/routes.md#optional-delivery-receipts). Set the policy consistently before initialization. With receipts disabled, omit the receipt topic, its permissions and the sender's receipt consumer group. Data and replay topics, recipient groups, message encoding and identifiers stay the same.

| Topic | Who writes | Who is reading |
|---|---|---|
| `franzfer.v1.data.{route}` | Authorized route publisher | Independent groups `franzfer.v1.{route}.{recipient}` |
| `franzfer.v1.receipt.{route}.{recipient}` | Agent of the specified receiver | Sender agent that verifies receipts |
| `franzfer.v1.replay.{route}.{recipient}` | Publisher for address-based replication | Only the specified receiver with the same deduplication journal |

For the `packages` route, `franzfer.v1.packages.archive` and `franzfer.v1.packages.crypto` independently read `franzfer.v1.data.packages`. If replay is needed only for the crypto gateway, the sender publishes it to `franzfer.v1.replay.packages.crypto`.

Names `route`, `sender`, `recipient`, `profile` must entirely match the ASCII pattern `[a-z][a-z0-9_-]{0,62}`. The recipient list is tied to the revision of the local configuration. An unknown revision blocks processing. Upon connecting a new group, historical reading requires explicit agreement on the range and permissions.

Set `cleanup.policy=delete` for all data topics and replication topics. Log compaction by file key could remove previous parts. Storage duration and volume should be verified together. [Topic parameters Kafka](https://kafka.apache.org/41/configuration/topic-configs/).

## Identifiers and partition selection

- `transfer_id` — random UUIDv4. Franzfer assigns it during capture and stores it on each retry. Two new captures of the same file receive different IDs.
- Logical delivery is uniquely defined by the set `(route, sender, transfer_id, recipient)`. For broadcast and address-based duplication, one delivery record applies.
- `publication_id` denotes the publication plan. Network retry preserves the plan ID, address retry creates a new plan.
- `business_id` — optional identifier of the application system. Franzfer does not interpret its value.

The Kafka key for all messages is exactly 16 bytes `transfer_id` in network byte order. It must match the field in the message. When first publishing to a specific topic, the publisher interprets the first 4 bytes of the ID as an unsigned integer in big-endian order and takes the remainder of division by the number of partitions. The resulting partition number is stored in the plan. When the topic is expanded, active transmission remains in the same partition. If writing to it is impossible, the transmission should be paused. Franzfer pins the partition count for the route revision. It stops on a topic count mismatch and quarantines a record whose actual Kafka partition differs from the partition derived from the transfer ID.

## Encoding

Kafka value — one serialized Envelope in [Protobuf proto3](https://protobuf.dev/programming-guides/proto3/), without external length prefix. No Base64, arbitrary URLs, or mandatory Kafka headers. Empty Kafka value is prohibited. In all tables, u32 and u64 mean uint32 and uint64, b16 and b32 mean bytes of strictly specified length. Strings are UTF-8. Numbers after # — field numbers. For mandatory scalars with a permissible zero, use explicit presence. Size limits for the entire record must be checked before decoding. Duplicate known single fields and multiple body variants, including repetitions of the same variant, are prohibited. Structure validation on wire must occur before the standard decoder, which may accept the last value. Do not re-hash already serialized protobuf.

| Envelope | Type and rule |
|---|---|
| #1 major, #2 minor | u32, version 1.0. Missing minor equals 0 |
| #3 route, #4 revision, #5 sender | string, u64 greater than zero, string. sender is always the original publisher, including Receipt |
| #6 transfer_id, #7 publication_id | b16, b16. publication_id — ID of one publication plan. Network replay preserves it. Address-based replay creates a new one. |
| #8 target | string, missing from the overall delivery. Required in replay and receipt, matches the topic recipient |
| #9 created_ms | u64, publication creation time in Unix ms UTC, informational, not used for ordering. In Receipt, receipt creation time |
| #10 Inline, #11 Begin, #12 Chunk, #13 End, #14 Claim, #15 Receipt | Exactly one branch oneof. Receipt is allowed only in the receipt channel |

**Manifest** is common for all delivery methods. #1 name string, one base name up to 255 bytes without path. #2 size u64, length of the transmitted file in bytes. #3 sha256 b32, raw SHA-256 of these bytes. #4 business_id string up to 128 bytes, optional. Manifest fields, sender, and revision remain unchanged upon repetition. Comparison by field values, name is compared byte-by-byte. ID collision with different content blocks delivery and triggers an incident. Internal metadata of the name is also visible to topic readers. For sensitive names, agree on pseudonyms.

| Body | Fields |
|---|---|
| Inline | #1 manifest Manifest, #2 data bytes length, including zero |
| Begin | #1 manifest Manifest, #2 chunk_bytes u32, #3 part_count u32 |
| Chunk | #1 index u32 from zero, #2 data bytes |
| End | #1 part_count u32, #2 sha256 b32, both match with Begin |
| Claim | #1 manifest Manifest, #2 profile string, #3 object_key string, #4 version_id string up to 1024 bytes, non-empty and not null |
| Receipt | #1 event_id b16, #2 seq u64 from 1, #3 stage enum, #4 sha256 b32, #5 reason enum, #6 observed_ms u64 Unix ms UTC |

Values of stage — 0 UNSPECIFIED are forbidden, 1 READY, 2 DELIVERED, 3 ARCHIVED, 4 REJECTED, 5 UNCERTAIN. READY means a verified stable copy on the receiver's side, DELIVERED — publication in the output directory, ARCHIVED — successful separate archiving of this file. REJECTED means final rejection prior to delivery. UNCERTAIN requires verification. Signature verification and application processing require separate confirmation from a trusted source.

Values of reason — 0 NONE for success, 1 INTEGRITY, 2 POLICY, 3 NAME_CONFLICT, 4 EXPIRED, 5 PUBLISH_UNKNOWN, 6 ID_CONFLICT, 7 INCOMPLETE. For failure and uncertainty, a non-zero code is required. If transfer attributes are invalid, log the incident locally without sending a receipt. Do not include content, tokens, or paths in the error.

## File transfer through Kafka

Inline selection is allowed when the actually encoded value fits within the budget. The budget is formed by the minimum verified limit across the entire chain, taking into account the key, framing, and batch. Do not equate fetch limits to strict memory protection. For the first test, propose a portion of 512 KiB with Kafka compression disabled, then adjust the size based on measurements. For portions, verify that the record with the maximum index fits within the budget.

For size > 0 and chunk_bytes > 0, define N = 1 + floor((size − 1) / chunk_bytes). Require N ≤ min(max_parts, 2³² − 1). For 0 ≤ i < N, start equals i × chunk_bytes, length equals min(chunk_bytes, size − start). Arithmetic with overflow checking. When part length is zero, no parts exist; only Inline and Claim are allowed.

1. The publisher sends Begin, Chunk(0)…Chunk(N−1), then End after acknowledgments of chunks. Each publisher keeps multipart files separate within a partition and limits the number of bytes in flight. Set acks=all and enable.idempotence=true and keep min.insync.replicas consistent across brokers. [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).
2. The receiver links parts with (topic, partition, publication_id, transfer_id). Data may duplicate. A repeated Begin with the same fields does not clear the assembly. Repeat parts must be verified against stored bytes, conflicts must be isolated. Do not mix different publication_id. An unknown part without Begin requires position recovery or verification. Do not allocate space solely by index. A receiver recovering a grouped send may temporarily verify one previously completed original over an open original. Require a matching journal entry including publication ID, transfer, recipient, revision and manifest. Retain the open assembly and its reservation. The duplicate cannot advance the safe offset, trigger a new delivery or admit another nested publication. This exception does not apply to a targeted retry.
3. Store part map. After End, full coverage, and length verification, read the file sequentially and compare SHA-256. Incomplete End prevents delivery. Repeating previous records of already completed publications does not trigger delivery. Completed publications are verified against the stored manifest binding and ID.
4. If the outcome is unknown, repeat the entire publication with the same ID, including Begin. A failure before End leaves an incomplete assembly. When the timer expires, reconcile the transfer. Never skip it automatically. Manual termination requires durable quarantine, a reason and an audit record.

For a synthetic test with size=9 and chunk_bytes=4, chunks 0, 1 and 2 cover [0, 4), [4, 8) and [8, 9). Writing only Chunk(2) at its offset produces a file of length 9. Coverage is still 1 out of 3. Even if End arrives, the receiver must withhold delivery.

## S3 Claim Check

A strict profile of the first release requires verified version support, precise version reading, conditional creation, and multipart. Compatibility with arbitrary S3 endpoints is not assumed beforehand. Basis — [Claim Check](https://developer.confluent.io/patterns/event-processing/claim-check/), [versions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html), [conditional entries](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).

1. Save the plan with a deterministic key {prefix}/{route}/{sender}/{transfer_id} in 32 lowercase hex. Record the ID, size, and digest in object metadata. Use PutObject or multipart with If-None-Match: * for object creation or CompleteMultipartUpload. Do not allow external writes or deletions until policy approval.
2. For multipart, retain upload_id, part numbers starting from one, lengths, and ETag of each verified part. Choose size no smaller than max(5 MiB, ceil(size / 10000)) and no larger than 5 GiB, except for the lower limit of the last part. Check object and specific provider limits. Upon recovery, verify the list of parts and reload unknown parts from an immutable snapshot. [Limits AWS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html) and [multipart](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html).
3. Get version_id and verify HEAD of this version, size, and metadata. On response loss or 412, verify the object by key, record the exact version, and confirm bytes via GET using full-object hash if no trusted full-object checksum is available. Do not consider ETag as a file hash. On 409, verify state and, if necessary, start a new multipart. Do not publish a conflicting object.
4. One transaction writes a link and outbox for Claim. Publish only after fixation. After broker ACK mark PUBLISHED. On ACK loss repeat the same link. Do not provide recipients with temporary links and secrets.
5. Receiver verifies the profile and key against expected values, accepts only authorized endpoint. GET strictly requires version_id. Write stream with size limit, verify returned version, length, and hash. For v1, restart a truncated GET. On 403 check access, on 404 check profile, version, and storage duration. Never substitute the current version for a missing one.
6. Clean up a specific role after mandatory confirmations, expiration of retention window, retries, and absence of active references. Remove only the specified version. Unfinished multipart and orphaned objects are verified against the journal and isolated until resolution. The lifecycle provider must not delete a version before the agent.

## Receipts

Keep the receipt alongside the state transition in outbox. Network retransmission preserves event_id and seq. The number increments at the level of logical delivery. When replaying by address for an already-delivered file, send a fresh receipt with a new seq, the previously achieved state, and a new publication_id without redelivery. The sender verifies publication binding, recipient, revision, and sha256. Events are stored by event_id; identical seq with different results isolates. A stale, lower seq does not roll back state. DELIVERED includes READY; ARCHIVED in this contract follows DELIVERED. A conflicting success requires verification. Technical retransmission is not permission for a new business import.

## Initial implementation conventions

- Envelope tags 10–31 are reserved for message bodies. In version 1.0, only tags 10–15 are known. Unknown tags in this range and multiple bodies are rejected for standard decoding. New optional Envelope fields are added starting at tag 32. A new branch with a mandatory delivery semantics requires a new major version. Tags within nested messages have their own namespace.
- Receipts for the publisher are read by the group `franzfer.v1.receipts.{route}.{sender}`. In the new group, the operator explicitly marks the start of each partition during initialization. On an empty test environment, start from earliest, preserving allowed initial positions. Do not perform automatic reset upon loss of a known offset.
- In strict mode, targeted retry is allowed only for the queue that has been blocked or for a request for reconfirmation of already issued receipt. Do not issue subsequent files until blockage is resolved. Comparing offsets of different topics to determine order is prohibited. If the queue cannot prove the transmission position, verification is required.
- Irreversibly corrupted record stops the partition. Manual closure requires permissions on a specific route, preserved quarantine, coordinates and record hash, reason, solution identifier, and audit transition. If the loop policy does not define permissions, the skip is disabled. Closure does not generate a receipt for successful delivery.

## KFTP versioning

When incompatible changes occur, `major` and topic prefixes are modified. Version `minor` allows only new optional fields without altering the delivery semantics. Unknown additional fields can be ignored. Unknown branches, version `major`, mandatory rules, and enumeration values halt processing with diagnostics. Deleted field numbers and names must be reserved. The first version does not require Schema Registry. Before operation begins, a coordinated schema and reference vectors must be published for independent decoders.
