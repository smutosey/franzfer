# Running Franzfer

[Review an interrupted inbox](recovery.md#review-an-interrupted-inbox) · [Reconcile a pickup](pickup.md) · [Check sender retention](retention.md) · [Choose whether to return receipts](routes.md#optional-delivery-receipts)

For a new route, start with the [standard profile, multi-instance examples and environment settings](routes.md). The receiver moves verified files into `exchange`. Set [archive_dir](archive.md) to keep a separate copy before delivery. Older single-instance configurations without `profile` retain their previous behavior. [Kafka settings](kafka-options.md) · [Monitoring](observability.md)

[Journal modes and recovery](state-backends.md) · [Refetch implementation](../crates/franzfer-agent/src/refetch.rs)

To retrieve a separate copy of a retained transfer, use the receiver configuration. Substitute the transfer ID and specify a new absolute directory under an existing trusted parent. Keep it outside every state, exchange and archive directory in the manifest, even when selecting a single `--instance`.

```sh
franzfer --config receiver.toml refetch --transfer 2aa8e466c2d245b3a861d811746d8524 --directory /srv/recovery/case-01
```

The file is saved under the name `<transfer>.bin`. The command leaves the group offset unchanged and sends no receipt. Access to the original data is required.

[CLI implementation](../crates/franzfer-agent/src/main.rs) · [Configuration](../crates/franzfer-agent/src/config.rs) · [Build](validation/build.md)

## Automation and diagnosis

```sh
franzfer --version
franzfer --config deploy/examples/routes.toml check-config --json
franzfer --config sender.toml doctor --json
```

`--version` shows the build, KFTP version and object storage support. `check-config` validates the configuration offline. Run `doctor` with the initialized route stopped. It takes the directory locks, checks TLS mounts, local state and storage, and verifies Kafka metadata without publishing a test message. [The live check](../benchmarks/evidence/k60-retire.json) compares positions before and after each diagnosis.

Both checks with `--json` return one aggregate object on stdout. [Schema 1](../crates/franzfer-agent/src/main.rs) contains no route names, input values or raw error text. The first failed check ends the command. Kafka write authorization remains unverified even on success.

```json
{"command":"check-config","failure":null,"kafka_write":"unverified","kftp":1,"ok":true,"s3":false,"schema":1}
```

| Exit code | Meaning |
|---|---|
| 0 | All selected checks succeeded |
| 1 | A check failed. Inspect `failure` for `configuration`, `capability`, `tls_files`, `journal`, `storage`, `kafka` or `io`. The category identifies the check, not whether retry is safe. |
| 2 | Invalid CLI arguments. The argument parser prints usage without a JSON report. |

[CLI tests](../crates/franzfer-agent/tests/cli.rs) · [Offline spool retirement](retention.md#retire-one-verified-copy)

## Delivering without an extra copy

To deliver a verified file without keeping an inbox copy, set this option on a new receiver before `init`.

```toml
move_on_delivery = true
```

For [profile G](../deploy/examples/kafka-g.toml) add this line only on the receiver side. The sender's configuration remains unchanged. The legacy profile preserves an inbox copy by default. The standard profile uses move on delivery for SQLite FULL unless a conflicting setting is specified. The parameter enters the route fingerprint. It cannot be enabled for an active state directory, on the sender side, with `archive_local = true` or `process_durability = true`.

The receiver assembles and synchronizes the file, performs SHA-256 verification and installs it into inbox. Before delivery to the client, the path, name, length, and SHA-256 are re-verified. After approval in the journal, the name is transferred to exchange without replacing the occupied name. Directory synchronization occurs between both directories prior to confirmation. The handler can immediately retrieve the file. The existing recipient file is not overwritten. [Code](../crates/franzfer-agent/src/receive.rs) · [File operations](../crates/franzfer-agent/src/fs.rs).

One file system volume is required for this mode. Check the handler's permissions on the file created in the auxiliary directory. If the original object is lost in Kafka or S3 and no external archive exists, the refetch command will not help. In the backup, after confirmed transfer, delivery records remain, but no separate file exists in inbox. The uncertainty window between installation and recording DELIVERED persists. In offsets mode, no history exists to prevent redelivery after restart.

## Concurrency

For the standard Kafka route with SQLite FULL tested [profile G](../deploy/examples/kafka-g.toml). This fragment applies to both clients. Replace the corresponding keys at the top level, without duplicating them. With the example's initial values, it's sufficient to add `kafka_fetch_backoff_ms = 10`. Verify the configuration via `check-config`. [Results and limitations](../benchmarks/backends.md).

These top-level TOML optional parameters apply during restart and do not alter the route fingerprint. The default is 16 MiB (16777216 bytes) and 32 files. To try 32 MiB without changing the file count, set `capture_batch_bytes = 33554432` or `FRANZFER__CAPTURE_BATCH_BYTES=33554432`. To change the count independently, set `FRANZFER__CAPTURE_BATCH_FILES=48`. For one sender in a manifest, use `FRANZFER__INSTANCES__SEND_PACKAGES__CAPTURE_BATCH_BYTES=33554432`. The receiver has its own `receive_batch_bytes` and `receive_workers` settings. [Profile resolution](../crates/franzfer-agent/src/settings.rs).

```toml
capture_workers = 16
capture_batch_files = 32
capture_batch_bytes = 16777216
receive_workers = 16
upload_workers = 16
s3_part_workers = 1
receive_batch_records = 64
receive_batch_bytes = 16777216
receive_linger_ms = 12
kafka_prefetch_kib = 16384
kafka_fetch_backoff_ms = 10
kafka_fetch_partition_kib = 4160
```

| Parameter | Allowed | What limits |
|---|---:|---|
| kafka_prefetch_kib | 1–262144 | librdkafka local queue threshold in KiB. Memory for the decoded group is counted separately |
| kafka_fetch_backoff_ms | 1–1000 | Pause until next read request when queue is filled. A low value may increase CPU consumption |
| kafka_fetch_partition_kib | 1–65536 | Initial Fetch limit per partition in KiB. The [standard profile](../crates/franzfer-agent/src/settings.rs) defaults to [4160 KiB](../benchmarks/optimization.md) unless a corresponding consumer property is set. The legacy profile leaves the default to librdkafka. The library may raise the limit for large messages |
| capture_workers | 1–32 | Sender threads that synchronize input files before moving them. Default 16. Override with `FRANZFER__CAPTURE_WORKERS` |
| capture_batch_files | 1–128 | Maximum file count in one capture group |
| capture_batch_bytes | 1–268435456 | Total source size in bytes. The first file larger than the budget is processed separately |
| receive_workers | 1–32 | Number of independently prepared files at the receiver |
| upload_workers | 1–32 | Concurrent S3 uploads per batch. Does not define parallelism within a single object |
| s3_part_workers | 1–4 | Parallel parts for multipart PUT and range GET. Default is 1. Does not alter route identity |
| receipt_batch_files | 1–128 | Kafka-only SQLite FULL receiver only. Send pending receipts after this many complete files, default 32. Set `FRANZFER__RECEIPT_BATCH_FILES` on a receiver or its instance-specific equivalent |
| receive_batch_records | 1–256 | Maximum number of Kafka records in the data window, including Begin, parts, and End |
| receive_batch_bytes | 1–268435456 | Kafka value budget in bytes and separate limit for the total size of concurrently collected files |
| receive_linger_ms | 0–100 | Waiting window with the first record. At 0 remains non-blocking delay |

A [receipt](../README.md#what-counts-as-delivered) is a small per-file status from a specific subscriber. The [receiver](../crates/franzfer-agent/src/receive.rs) also checks for pending receipts on idle and after a one-second interval during polling. This is a flush trigger, not a delivery deadline. It reads at most twice the configured file count per SQLite page. The producer waits for delivery reports in windows of up to 16 events. A page is acknowledged locally only after all of its events succeed. When a reply is lost, the same event can appear again on Kafka.

Boundary checks are located in [config.rs](../crates/franzfer-agent/src/config.rs). For sequential processing, set `capture_workers`, `receive_workers` and `capture_batch_files` to 1 for Kafka-only transfers. Increasing parallelism increases the number of concurrent operations and the volume of recovery. When memory is insufficient, reduce buffer byte limits, the number of workers, and the number of records together. Budgets do not cover all SDK and Kafka buffers.

* By default, after the first record write, the receiver polls Kafka records, waiting up to 2 ms within a 12 ms window from the start of the group. Up to 64 records are assigned to a group with a budget of 16 MiB based on actual Kafka record lengths, including a max_record_bytes reserve for the next record. After the last complete file, the tail remains in a bounded buffer for the next group. If no complete files exist in the window, stream assembly operates. If one record can be larger, it is processed individually. Independent complete files totaling up to 16 MiB are collected and verified in parallel. Unfinished assemblies, name and identifier overlaps, address duplicates, and lack of reserve move corresponding records to a sequential path. Visible output follows the reading order. There is no global order between different Kafka partitions.
* The sender continues traversing the directory, as long as suitable files are found. By default, the capture group is limited to 32 files and 16 MiB. A single larger file runs separately. Independent objects are uploaded to S3 in parallel. Freed space is immediately taken by the next object from the current group, up to 32 objects. On error, new requests are not started, and already initiated ones are terminated. Before publication, the agent locks versions. The group is not published on partial failure until recovery. The traversal order of the directory does not have to match the order of name creation.
* In status and metrics, receive_waves, receive_parallel_files, upload_waves, upload_parallel_files are tracked. Groups of two or more files are considered. The number of assigned tasks is verified by receipts. The sum of timers for overlapping operations may exceed actual time.

**Group recovery.** After broker confirmation, the agent records the PUBLISHED state of one transaction per group capture. Upon shutdown, prior publications with the same identifiers may be retried up to capture_batch_files. S3 versions are stored in the journal. Old .version files are considered during conflict checks and inventory verification. The matched_markers counter includes matches with the journal.

On receipt without a local archive, independent files receive OUTPUT_INTENT in a common transaction. After ordered installation of all files and synchronization of directories, the agent marks DELIVERED for the entire group. A interrupted delivery may require manual verification of up to receive_workers files, including those not yet installed. To limit verification to a single file, set receive_workers = 1. In archive_local mode, delivery is marked file by file. Positions are checked for fixation after 64 safe advances or after one second elapses; earlier fixation may occur during idle periods or upon process completion.

## Resilience to failures

For the standard SQLite FULL profile, keep the configured capture batch size. During recovery the receiver can verify one previously recorded original while another file in the same partition is incomplete. An unknown publication, a conflicting manifest or an unresolved handoff blocks the partition. Preserve both journals and spool data for reconciliation. See [multipart recovery](validation/rust-review.md#batched-originals).

By default process_durability = false. SQLite WAL FULL, forced file writes, and Linux directory synchronization are enabled. Keep this mode for durable transfers. SIGKILL tests check process termination; power loss is not simulated in them.

Only for routes with the ability to restore files externally can you explicitly set the top-level TOML parameter `process_durability = true` **before init**. It is part of the configuration fingerprint. Do not modify this setting on an active journal and do not delete the journal to switch modes. The agent uses WAL NORMAL and skips forced recording of transfer files and directories. SHA-256 checks, non-overwriting delivery, receipts, and duplicate detection remain. On OS, power, or disk write failures, gaps and duplicates may occur, even if the Kafka offset has been acknowledged. After such a failure, stop the route and verify the journal, directories, and subscriber acknowledgments against an independent source before resuming.

[Choice of commit moment and the role of the journal](../benchmarks/offsets.md)

## Kafka namespace migration

This development build uses `franzfer.v1.*` for Kafka, `.franzfer.lock` for directory ownership and `/srv/franzfer` in Linux examples. The CLI reads only `franzfer.toml` by default. Select any other configuration explicitly with `--config`.

**This is a breaking change for earlier development routes.** First compare the actual topics and group IDs with [KFTP/1](../protocol/README.md). An earlier build may report the same version. The [route binding](../crates/franzfer-agent/src/config.rs) now includes the namespace. The agent rejects a journal bound without it, including a sender with receipts disabled.

1. Pause new input. Drain the old route with its matching binary. Resolve partial publications, uncertain delivery and pending replies before switching. If draining is impossible, keep the old route isolated and follow [recovery](recovery.md).
2. Stop all previous writers and disable automatic restarts, including services and Pods. Different lock names cannot guarantee mutual exclusion. Preserve the old binary, configuration, state, files, positions, ACLs and archive together for rollback. Use the snapshot tool matching that build.
3. Provision fresh topics, consumer groups and ACLs for every participant. Use separate empty directories, storage IDs and, where applicable, a new external state namespace. Never copy offsets, edit journal bindings or initialize over an existing directory.
4. Validate the new configuration and initialize only the new route. Check `doctor`, `status`, monitoring labels and delivery to every subscriber with an isolated file. Resume input after reconciliation. See [cutover and rollback](migration.md).

For an update within the same namespace and binding, retain the original state, group IDs and configuration. Follow the [SQLite upgrade procedure](recovery.md#upgrading-an-existing-sqlite-route) before opening the journal with the new binary.

## Setup

For quick verification on the existing test environment, use [ready scenario](../benchmarks/runner/README.md). For independent startup, copy [example sender](../deploy/examples/franzfer.toml) for each role. Each role requires its own key, certificate, and two separate non-overlapping directories, state and exchange, on a single local volume. Specify absolute paths, unique storage_id, and broker address. Save the consolidated list of recipients. In each subscriber's configuration, before the tables, add `recipient = "archive"` or `recipient = "crypto"`. [Topics and ACL](../tests/lab/README.md) are prepared separately.

```sh
franzfer --config /etc/franzfer/franzfer.toml check-config
franzfer --config /etc/franzfer/franzfer.toml init
franzfer --config /etc/franzfer/franzfer.toml doctor
franzfer --config /etc/franzfer/franzfer.toml run
```

Run `init` only for new state. With SQLite, a new consumer starts from the group's existing in-range offset or the earliest retained offset if the group has no position. [Offsets mode](state-backends.md) requires a fresh group on first initialization. See [position selection](../crates/franzfer-agent/src/kafka.rs). After journal loss, restore the journal and files together. An empty replacement could lose delivery history and make old receipts impossible to match.

Launch the subscriber and sender. Write a temporary file, close it and rename it atomically to a unique final name. The sender skips names starting with a dot or ending in `.part` or `.tmp`. It moves eligible files to its private spool. Monitor disk space and review the [retention policy](retention.md).

For S3, build with `--features s3`, enable S3 for recipients and set `mode = "s3_only"`. In `auto` mode, the threshold `s3_threshold` (in bytes) is inclusive. [Example of store formation](../benchmarks/runner/run.py) uses versioned bucket, HTTPS, and environment variable names for keys. In kafka_only mode, the block store is not required.

- `run --once` terminates operation after idle period. `drain` requests graceful shutdown.
- `status` returns JSON. On the sender, `inspect --transfer HEX` shows receipts. `retry --transfer HEX --recipient archive --request-id HEX --reason ticket` requests targeted retry. Save the request ID. If omitted, the CLI prints a generated ID to stderr before submission. After a timeout, pass that same ID explicitly. On Kafka-only SQLite FULL senders, restart the service after an interruption. It resumes the saved retry before accepting another publication. Reuse the same request ID, recipient, transfer, actor and reason to confirm the result. A conflicting request is rejected. For older requests without a saved plan or other profiles, preserve the journal and spool for manual verification before another retry. See [targeted retry](validation/rust-review.md#targeted-retry).
- `reconcile` in the S3 build performs [reconciliation without deletion](validation/tasks/R5.7.md).
- `monitor = "127.0.0.1:9080"` enables /live, /ready and /metrics. A receipt from the agent does not confirm import into the receiving application.

### Reconciling uncertain delivery at the receiver

For `kafka_only` with SQLite FULL (`process_durability = false`), run `status` with the configuration of the desired receiver. In the `inbox` array, unfinished deliveries on stages `OUTPUT_INTENT` and `UNCERTAIN` are listed. Copy the value of `transfer` and run `inspect --transfer HEX`, replacing `HEX` with this value. The command shows one transfer on any saved stage. Both queries are available during the pause between recovery attempts. [Query Processing](../crates/franzfer-agent/src/control.rs) · [Journal Sampling](../crates/franzfer-state/src/inbox.rs)

Compare with the external consumer's journal the route and revision (`route`, `revision`), sender and recipient (`sender`, `recipient`), transfer and publication identifiers (`transfer`, `publication`), size in bytes (`size`) and `sha256`. The `seq` field shows the number of the last local receipt. The response does not contain the file name, paths, or business identifier.

When `UNCERTAIN`, preserve results for manual verification. The absence of a file in the directory does not prove that no delivery occurred. These requests do not change the stage, do not confirm delivery, and do not release locking. Do not retry to resolve uncertainty. [Recovery Rules](recovery.md)


When `archive_local = true`, the receiver creates a local copy in `state/archive/<transfer_hex>.bin` after delivery and marks ARCHIVED only after verification. Set this parameter before init. For inbox and archive, double quota is required and separate space for the output copy is needed. An archive on the same disk does not protect against volume loss. [Agent suspension reservation](offline.md).

In `status.timings` each key contains a pair of call count and sum of nanoseconds since journal opening or process start. session_retries uses only a counter. For [diagnostics](../benchmarks/performance.md) compare two snapshots of the running process. After process stop, the status command will open a new connection to the journal and will not show measurement history. For collecting history, [Prometheus metrics directory](../deploy/monitoring/README.md) is available.


In the `inspect` output of the receiver, the `publication` field refers to the original inbox file. The `seq` number accounts for subsequent receipts on address duplicates. Each address duplicate has its own publication ID in outbox, stored transfer ID, and the original file. [Example with audit verification and receipts on two receivers](validation/main.md#targeted-retry-after-pickup).
