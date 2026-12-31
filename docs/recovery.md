# Franzfer · Journaling, Kafka offsets and recovery

[Reconcile a pickup](pickup.md) · [Check sender retention](retention.md)

[Franzfer](../README.md) · [Architecture](architecture.md) · [KFTP/1 Protocol](../protocol/README.md) · [Testing](../tests/README.md)

**Recovery design.** The agent commits the Kafka offset after saving the verified file and recording a delivery task. The local stages READY and DELIVERED distinguish recovery of an assembled file from a completed handoff. With [delivery receipts](routes.md#optional-delivery-receipts) enabled, the receiver also publishes these stages to the sender. With receipts disabled, recovery uses the same durable state and the sender only knows that Kafka accepted publication.

With [move on delivery](cli.md), the sequence is the same through DELIVERED. After moving the file and syncing both directories, the [journal](../crates/franzfer-state/src/inbox.rs) clears path in the transaction that records DELIVERED and the receipt. It retains the output path, identifier and manifest. Only these entries may have a missing inbox file during [backup verification](../tools/release/snapshot.py). An unresolved intent with a missing file requires manual reconciliation. With [offsets](state-backends.md), delivery history lives only in memory.

## Upgrading an existing SQLite route

1. Run `check-config` with the new binary. It does not open the journal. Confirm the [namespace and route binding](cli.md#kafka-namespace-migration) are unchanged. A schema upgrade cannot migrate topics, group IDs or configuration bindings.
2. Pause file intake and downstream pickup. Drain and stop the old owners, disable automatic restarts and [back up](offline.md#moving-a-stopped-franzfer-instance) the journal, files and configuration together. Keep the matching binary. Do this **before** running the new `doctor`, `status` or any other command that opens the stopped journal.
3. Keep the same paths, owner and configuration. Run `doctor` on the stopped instance. The [SQLite writer](../crates/franzfer-state/src/writer.rs) checks the stored owner and automatically upgrades schemas 1–4 to 5 in a transaction. It rejects unsupported versions. Migration happens before [route validation](../crates/franzfer-agent/src/main.rs), so a failed diagnostic can still leave an upgraded journal. Never run `init` on existing state.
4. Check `status` and resolve outstanding incidents before restarting. To roll back, stop the new owner and restore the complete pre-upgrade backup with its matching binary. Reconcile Kafka positions and any external handoffs since the backup before resuming. Do not edit `user_version` or rewind offsets to force a downgrade.

## Targeted retries after an upgrade

Kafka-only SQLite FULL senders store one [pending replay](../crates/franzfer-state/migrations/004.sql) before publishing. The sender reuses the saved plan after restart. Preserve the journal and private spool together. Back up the stopped route before upgrading to SQLite schema 5. Schema 4 introduced the pending replay. [Schema 5](../crates/franzfer-state/migrations/005.sql) preserves the identity of a fully verified original that arrived after a targeted delivery. A legacy retry left without a recoverable plan requires manual reconciliation. See [recovery limits](validation/rust-review.md#targeted-retry).

## Sender spool at startup

For Kafka-only SQLite FULL, [run and doctor](../crates/franzfer-agent/src/main.rs) check the sender spool under the directory locks before starting Kafka. The [scanner](../crates/franzfer-agent/src/storage.rs) examines existing snapshot names and sizes in pages of 128. The [journal](../crates/franzfer-state/src/transfers.rs) checks the transfer ID, original route, revision, sender, exact spool path and recorded size. An interrupted storage probe may leave an empty regular file with a private temporary name.

* An unknown snapshot, wrong size, unexpected entry or missing snapshot for CAPTURED, PLANNED or PUBLISHING blocks startup. Files remain in place. Check the original volume, directory mapping and matching journal before retrying. Do not initialize a new journal or move a suspect snapshot into the input directory.
* A CLAIM_INTENT may still be at the source. [Capture recovery](../crates/franzfer-agent/src/fs.rs) refuses to choose between two existing copies. A missing PUBLISHED snapshot does not block unrelated work. A retry still requires the original bytes.
* This metadata pass cannot detect same-size changes. [Resume and replay](../crates/franzfer-agent/src/send.rs) verify the stored digest before publishing an existing plan. Receiver inbox files follow a separate rule because installation can precede READY. Kafka replay can verify the existing file.

[Windows and Linux checks](../benchmarks/evidence/k59-checks.json) include `r3_11_spool_verification_never_adopts_or_removes_a_snapshot`. It tests two failed openings of a journal with an unknown file, a missing captured file, a size change, an unexpected nonempty temporary file and a revision mismatch.

## Durability boundary

One active process per logical receiver and its local journal. By default, it is safer to stop delivery upon loss of state. A new empty journal cannot be automatically treated as a clean startup. Initialization of a new receiver is separate, with selection of the initial position and confirmation of the storage identifier. On startup, verify consistency of the route, group, cluster, topic, storage, and local journal. Re-creation of a topic with the same name requires verification.

SQLite WAL and synchronous=FULL on a verified local storage device. One dedicated write stream, short transactions. Do not place the journal on a shared SMB or NFS. [WAL limitations](https://www.sqlite.org/wal.html) and [synchronization modes](https://www.sqlite.org/pragma.html#pragma_synchronous). SQLite does not combine Kafka, directory, and S3 into a single transaction. Before writing READY, complete file writing, synchronize data and required directory changes via the platform, then store a reference in the journal. On a platform without verified durability, explicitly limit the guaranteed guarantee. Backup must cover the consistent journal and all files mentioned therein.

## Logical tables and constraints

| [SQLite tables](../crates/franzfer-state/migrations/) | Identity and content |
|---|---|
| routes | Route, revision and local configuration digest |
| transfers | Transfer ID, route, sender, source, spool, digest, size and capture stage |
| publications | Publication ID, transfer, target, saved plan and confirmation flag |
| pending_replay | A single pending targeted request, publication and saved plan |
| verified_original | Inbox entry and unique original publication ID when a targeted delivery arrived first |
| uploads / upload_parts | profile, key, upload_id, part_no, ETag, version, cleanup status |
| assemblies | stream and publication_id, initial position, manifest, temporary path, coverage. Rebuild unverified map after failure by retry |
| inbox | Logical delivery keyed by route, sender, transfer and recipient. Stores the manifest, publication, stage, paths and sequence |
| positions | cluster + group + topic + partition, next_safe, the last acknowledged commit and the owner's generation |
| outbox | Event ID, inbox entry, publication, stage, sequence, timestamp and acknowledgement flag |
| receipts | event_id is unique, additionally, the delivery + seq is unique. Store the history and separately the reached stage |
| incidents / audit | reason, transmission or Kafka coordinates, operation, initiator, resolution, time. Limit access and storage duration |

## State machines

- The [Kafka sender](../crates/franzfer-state/src/transfers.rs) records `CLAIM_INTENT`, `CAPTURED`, `PLANNED` and publication progress through `PUBLISHED`. [Spool retirement](retention.md) is a separate operator action.
- The [receiver](../crates/franzfer-state/src/inbox.rs) records `READY` → `OUTPUT_INTENT` → `DELIVERED`. A local post-delivery archive adds `ARCHIVED`. An unresolved intent or `UNCERTAIN` may require [pickup reconciliation](pickup.md).
- With receipts enabled, the receiver records stage events in the same journal transaction and sends them from the outbox. After a lost acknowledgement it retries the same event ID. With receipts disabled, these events remain local.
- In the absence of a return channel, the mode is explicitly marked as unconfirmed. PUBLISHED remains the last automatically verifiable stage of the sender. Removal of the last copy by timeout without a coordinated rule is not permitted.

## Committing Kafka offsets

In the first version, the confirmation point is the same for Inline, parts, and Claim — the fully verified file is already in the stable inbox and the delivery task is saved. For Claim, this means waiting for S3 upload. This solution increases lag during slow S3, but the read link cannot become the last remaining copy after commit.

1. Franzfer [pins](../crates/franzfer-agent/src/kafka/options.rs) `enable.auto.commit=false`, `enable.auto.offset.store=false` and `auto.offset.reset=error`. For a new group without a position, `init` selects each partition's earliest retained offset. See [position selection](../crates/franzfer-agent/src/kafka.rs).
2. Store ordered intervals of actually received records linked to publications. For parts, all transfer records remain open until READY. Do not rely on arithmetic continuity of offsets. Store several consecutive parts as an interval. Limit the number of open publications and the window size.
3. The [receiver loop](../crates/franzfer-agent/src/session.rs) can advance a large transfer after a durable `READY` checkpoint. For small files and volatile state, it waits for handoff. Only a fully closed prefix advances `next_safe`. For example, with records 40, 42 and 43 received and 42 incomplete, committing 41 is safe. Once all three are complete, commit 44.
4. Pass the position explicitly via partition map. One commit in flight; acknowledgment and error are handled by the consumer owner. On restart, read from the acknowledged Kafka offset; suppress duplicate effects via inbox. If the broker proves local state or the start of available log is beyond the required position, pause for verification.
5. On partition revocation, stop accepting work for that partition, increment the local generation, ignore late results of the old generation. Split generation temporary files. Do not attempt to indefinitely wait for disk inside callback. Re-read an unclosed prefix. Before starting delivery, verify exclusive ownership of the journal. A new machine without this journal does not automatically continue.
6. It is not possible to suspend a partition merely because its first file has not yet been completed if End still needs to be read. Reserve space for the entire file, free memory upon partial writes. If the window is filled with abandoned garbage, transition to controlled recovery or quarantine. During reading stop, continue servicing poll. Upon corrupted write without verified ID — suspend the partition until resolved, without silent commit.

## Crash recovery

Use `franzfer status` and `franzfer inspect --transfer HEX` to check a transfer. For an uncertain Kafka handoff, compare the receiver's journal with [external pickup evidence](pickup.md). `franzfer retry` preserves `transfer_id` and cannot resolve an uncertain handoff. The `reconcile` command is available only in builds with object storage support and checks object inventory.

| Last known point | Recovery |
|---|---|
| CLAIM_INTENT, the file might have moved | Verify source path and spool by capture ID. Isolate two ambiguous copies. Do not continue under new ID |
| Kafka messages sent without End | Repeat from Begin with the previous plan. If the source is unavailable, record the incident and locate the original. |
| S3 load completed, reply lost | Verify key and version by protocol. Do not blindly download a new object |
| Object created, event is absent | Restore outbox according to the plan after version check. Separate verification of orphaned versions |
| Publication confirmed, result record lost | Repeat the plan. The receiver will suppress a repeat by logical ID |
| Parts are present only in the temporary file | Delete only confirmed temporary data from the previous generation. Redownload Kafka from a safe offset |
| READY saved, commit not passed | Deduplication on repetition. Task to restore delivery from inbox |
| The commit has passed, delivery has not started | Continue from a stable inbox without dependence on Kafka or S3 |
| OUTPUT_INTENT, final file found | Verify ownership using a unique name or marker and hash. In doubt UNCERTAIN |
| OUTPUT_INTENT, file is not available | If the consumer could retrieve the file, request its journal. Do not automatically retry without evidence |
| Receipt is missing | First request a verification. Address replay preserves transfer_id. A previously issued file receives only a new receipt. |
| Disk is full or journal is corrupted | Stop partition acquisition and commit, preserve sources, verify backup and journal before recovery |
| Volume loss after commit | Restore the consistent snapshot, verify deliveries to the consumer, and perform a controlled replay from the original. Do not claim automatic unconditional guarantee in such a loss. |

## Retention

The minimum project repetition window is composed of the maximum downtime, detection time, recovery time, catch-up read time, and margin. Also verify byte limits per partition accounting for peaks. For S3, count from load to the last possible link delivery, including replay. Deduplication period covers all allowable repetitions, including backup recovery. When manual replay is unlimited, store a compact result record without expiry or prohibit automatic replay beyond the window. Original deletion is permitted after required receipts and completion of all applicable periods, taking into account archival retention policy.

## Review an interrupted inbox

Stop the Kafka receiver and select one SQLite FULL instance. With the original volume mounted, run

```sh
franzfer --config receiver.toml review-inbox
```

[The offline command](../crates/franzfer-agent/src/storage.rs) takes the normal owner locks. It counts canonical private inbox files for which the bound route, revision, sender, recipient and transfer ID have no matching journal row. The `sample` contains up to 32 transfer IDs and sizes. The count `other_entries` includes temporary and noncanonical names. The report does not enumerate those names. It does not hash the files or verify that every journal row still has a file.

An interruption before READY may leave a valid file in this state. Keep it isolated in the private inbox. Use the original journal and Kafka position for recovery. The receiver can verify the bytes on replay. If no corresponding record remains, preserve the volume for manual investigation. Never move an unmatched file directly into exchange or infer pickup from absence. [Tests](../crates/franzfer-agent/src/receive/tests/crash.rs) repeat the review and check that neither journal entries nor outputs are created.
