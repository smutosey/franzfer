# Sender and receiver archives

Both archives are disabled by default in the standard profile. Specify a separate absolute path for each instance before the first `init`. If both copies are needed, prepare two directories. One transfer will store a single filename `<transfer_id>.bin`.

## Sender archive

Add a line to the sender section, for example `[instances.send_packages]` from [example](../deploy/examples/routes.toml).

```toml
sender_archive_dir = "/storage/packages/sent"
```

The same parameter via environment for this instance sets `FRANZFER__INSTANCES__SEND_PACKAGES__SENDER_ARCHIVE_DIR=/storage/packages/sent`. For a single route, use `FRANZFER__SENDER_ARCHIVE_DIR`. The mode requires full synchronization and is incompatible with `process_durability = true`.

1. [Sender](../crates/franzfer-agent/src/send.rs) captures input files into a private spool directory and records the transfer plan. When archiving is enabled, it sequentially preserves an independent copy of each file in the group and verifies size and SHA-256. Only then does it begin loading the group into S3 or publishing to Kafka.
2. If space is limited or other bytes lie under the same ID, publication stops. Check permissions, available space, and archive contents. Save the conflicting file for verification. Do not delete the journal and spool. When restoring from SQLite FULL, the agent rechecks incomplete transfers one by one. A matching copy can be reused.
3. The event [`sender_archived`](observability.md) confirms the storage or verification of a copy. The `published` event confirms Kafka publication. For a subscriber's handoff, check that receiver's `delivered` event or enable [delivery receipts](routes.md#optional-delivery-receipts) for sender-side tracking. An address-based `replay` of a previously published transmission does not create a new archive. Its source remains the standard transmission store.

Archive does not replace the journal. In [offsets mode](state-backends.md) after state loss, redelivery and a new identifier may occur. Archiving adds a disk record and check before transmission. Baseline measurements without this option are directly inapplicable to such a route.

### How to verify publication stop

On the prepared test environment `smokec`, start [sidecar scenario](../tests/acceptance/sidecar.py) with the image of the tested build. Dependencies of the test environment and access to Docker are required.

```sh
python tests/acceptance/sidecar.py --image franzfer:r87-qa --rounds 1 --sender-archive --output .local/r87-side.json
```

[Conflict check](../tests/acceptance/sender_archive.py) works in the temporary volume. First, the service name is occupied by a directory, then a file with different content but the same length is created under the transfer identifier. The positions of the end of the single Kafka partition segment are compared before and after each failure. After integrity verification, the test deletes only its conflicting file and launches sidecar. The same transfer in the archive and its bytes at both receivers are verified.

[Kafka result with SQLite FULL](../benchmarks/evidence/r87-sidecar.json) · [Windows and Linux module checks](../benchmarks/evidence/r87-checks.json). For S3 [test of operation order](../crates/franzfer-agent/src/send.rs) uses the saved plan without connection to the object store. The cross-check conflict with S3 remains open.

## Receiver archive before delivery

To leave an independent copy of the received file and forward the original to the processing directory, set the parameters at the top level of the **receiver configuration** before `init`. All other route parameters remain in the [agent configuration](cli.md).

```toml
recipient = "archive"
state = "/data/state"
exchange = "/data/exchange"
move_on_delivery = true
archive_dir = "/storage/packages"
```

For Windows, use absolute paths in single quotes in TOML, for example `archive_dir = 'D:\Archives\Packages'`. The Windows example requires verification against the target file system.

| Configuration | What does the external system receive | What remains after delivery |
|---|---|---|
| `move_on_delivery = true` | A file from a private inbox is moved with its original name | The receiver does not have a separate archive copy |
| `move_on_delivery = true` and `archive_dir` | Transfer after successful archiving | Independent file `<transfer_id>.bin` in the specified directory |
| `move_on_delivery = false` | Verified copy | Original file in inbox |
| `move_on_delivery = false` and previous `archive_local = true` | Verified copy | File in inbox and an additional copy created in `state/archive` after delivery |

## Directories by date UTC

By default, files are placed directly into the root of the external archive. For a new route with `mode = "kafka_only"` and SQLite FULL, you can add `archive_layout = "utc_ymd"` to the sender, receiver, or both sections. This setting [becomes part of the route identity](../crates/franzfer-agent/src/config.rs). Set it before the first `init`. Changing the schema on an active journal requires migration.

```toml
[instances.send_packages]
sender_archive_dir = "/storage/packages/sent"
archive_layout = "utc_ymd"

[instances.receive_packages]
move_on_delivery = true
archive_dir = "/storage/packages/received"
archive_layout = "utc_ymd"
```

These are additional parameters [examples of instances](../deploy/examples/routes.toml). They can be set via environment like so

```sh
export FRANZFER__INSTANCES__SEND_PACKAGES__SENDER_ARCHIVE_DIR=/storage/packages/sent
export FRANZFER__INSTANCES__SEND_PACKAGES__ARCHIVE_LAYOUT=utc_ymd
export FRANZFER__INSTANCES__RECEIVE_PACKAGES__MOVE_ON_DELIVERY=true
export FRANZFER__INSTANCES__RECEIVE_PACKAGES__ARCHIVE_DIR=/storage/packages/received
export FRANZFER__INSTANCES__RECEIVE_PACKAGES__ARCHIVE_LAYOUT=utc_ymd
```

For one instance use `FRANZFER__ARCHIVE_LAYOUT=utc_ymd` and `FRANZFER__SENDER_ARCHIVE_DIR` or `FRANZFER__ARCHIVE_DIR`. No other templates are available currently. The internal archive `archive_local` retains its previous structure.

[Archive module](../crates/franzfer-agent/src/archive.rs) builds the path `YYYY/MM/DD/<transfer_id>.bin`. Each part of the date contains only digits. The root must exist in advance. The agent sequentially creates missing subdirectories, checks each one before moving to the next, and stops upon encountering a reference, a Windows re-analysis point, or a file conflict.

| Instance | Where does the date come from? |
|---|---|
| Sender | From the `created` field [of a saved schedule](../crates/franzfer-agent/src/send.rs) |
| Receiver | From time [first local receipt READY](../crates/franzfer-state/src/inbox.rs), including after its confirmation |

For example, when creating a plan for December 31, 2026, at 23:59 UTC and saving READY for January 1, 2027, at 00:01 UTC, the sender's archive goes to `2026/12/31` and the receiver's archive goes to `2027/01/01`. The file name matches. [Reissue from READY](../crates/franzfer-agent/src/receive.rs) uses the previous day. If the address-based re-publishing arrives first, the receiver retains the local READY day. Subsequent receipts and restarts do not change it. If the original receipt cannot be read, the agent reports an error. Upon recovery after DELIVERED, it only verifies the existing copy.

## Placement and storage of both archives

Create directories before startup. For move delivery, inbox and exchange must be on the same filesystem. Archive may be on a separate volume. Specify a dedicated directory with write permission granted only to the route owner. State, delivery, and archive directories must not coincide, overlap, or be linked via symbolic links. The agent acquires a lock on `.franzfer.lock`. The service name `.franzfer-copy.tmp` is reserved for incomplete copies, and the agent may remove it upon retry. Other processes should read only published files with the `.bin` extension.

The transfer identifier consists of 32 hexadecimal characters. Duplicate original names for different transfers are assigned separate instances. The content can be found by transfer identifier in the journal. The agent does not delete ready archives. Predefine the retention policy in the external system. The external directory is not included in `spool_quota`. Before copying, the availability of space for the file beyond `reserve_free_bytes` on the archive volume is checked. Account for concurrent storage of the build and its copy. For a shared filesystem, they consume the same free space.

**Storage policy.** By default, the retention period for generated `.bin` files is unlimited. Date-based partitioning controls only the naming scheme. The agent does not perform rotation, does not delete old days, and does not free up space by removing previous transmissions. When storage space is insufficient, [copying stops](../crates/franzfer-agent/src/fs.rs).

For external cleaning, the following order is recommended.

1. The route owner defines the retention period and conditions for lifting the deletion restriction. Account separately for incomplete reconciliations and the need to restore from backup.
2. By identifier, verify transmission completion in the journal. For the sender's archive, wait for PUBLISHED and required receipts; for the receiver's archive, wait for ARCHIVED. Preserve copies for incomplete and disputed transmissions. The status cannot be determined by a single directory date.
3. Confirm shutdown with the owner, verify the backup, and preserve the file list with timestamps, identifiers, and hashes. Do not delete the entire day-old directory. Do not modify system files, journal, and spool. After restart, check free space and presence of incomplete operations.

## Receiver guarantees and recovery

1. The receiver verifies the collected file in a private inbox. The queue owner processes archives in order, including the route with parallel preparation.
2. The agent copies the content into a temporary file in the archive, synchronizes the file, and verifies the size and SHA-256 of the copy. On Linux-supported systems, reflink is possible. Modifying the delivered file does not alter the archive.
3. A copy is published without replacing the existing archive. If a file with this identifier already exists, its size and SHA-256 are first compared. A conflict or insufficient space blocks delivery. The ready build remains in READY in the journal. After resolving the cause, the agent retries the operation upon recovery.
4. Only after this is the intention to deliver registered, and the agent moves the file from inbox to exchange. If there is a conflict in the target replacement name, no replacement occurs. After delivery, DELIVERED and ARCHIVED are recorded. If a failure occurs between these two records, the agent checks the saved copy and finalizes the receipt without re-delivering. Undetermined delivery with OUTPUT_INTENT remains permanently in the journal and requires manual verification. The presence of an archived file does not itself confirm delivery to the recipient.

Use SQLite FULL for recovery. The [offsets](state-backends.md) mode allows retransmission after a failure. When an archive file matches, it is not replaced. The archive path is part of the route identity. It cannot be changed on an already initialized journal without migration. `archive_dir` is incompatible with `process_durability = true` and `archive_local = true`.

Synchronization of directories is implemented for Unix in the [file layer](../crates/franzfer-agent/src/fs.rs). Completion checks do not guarantee integrity in case of host power loss. [Delivery order and recovery tests](../crates/franzfer-agent/src/receive.rs) · [parameter validation](../crates/franzfer-agent/src/config.rs).
