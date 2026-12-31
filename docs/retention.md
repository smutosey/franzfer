# Check sender archive before spool cleanup

The sender requires [delivery receipts](routes.md#optional-delivery-receipts) for this check. With `receipts = false` the command refuses to recommend a deletion.

Use `retention-dry-run` for review. Never unlink the reported files by hand. A targeted [retry](../crates/franzfer-agent/src/send.rs) can arrive after the dry run releases its locks. The separate `retire-spool` command repeats all checks under exclusive ownership and disables further retries for the selected transfer. Both commands require receipts and a separate sender archive.

## Capacity without automatic cleanup

Both receipt modes retain the sender spool after Kafka acknowledges publication. A separate sender archive does not free this space. [Admission](../crates/franzfer-agent/src/fs.rs) checks the total size of files in the local storage directories and the free-space reserve before taking new inputs. For example, 2 MiB of spool quota fits two 1 MiB originals if the directories were empty and the reserve is satisfied. The third input remains at the source. Budget capacity for the retention period and monitor free space. Retrying or restarting alone does not free space.

### Routes without receipts

Automatic deletion stays disabled. A broker ACK confirms publication and cannot establish pickup by each subscriber. Keep the spool for the lifetime of the route, including the agreed retry window. Alert on quota headroom before it is exhausted. If the quota is reached, leave new inputs in place and extend capacity or stop the route. An external archive alone does not authorize removal from the live spool. To release the old state without receipts, decommission the route under an explicit operator decision after independently checking subscriber outcomes and retaining a verified [backup](../tools/release/snapshot.py). A new route needs its own state and ownership. Never remove individual files behind a running owner.

[Sender accounting](../crates/franzfer-agent/src/fs.rs) enumerates retained spool entries on the first admission after recovery. The exclusive owner charges each captured snapshot at its verified size. Idle scans reuse the total. The next admission after 60 seconds recounts the directory. Restart and assignment changes discard the sample. Offline retirement holds the same locks and the next session sees the new total. The owner checks free disk space, stage, inbox and quarantine at each admission. External changes to a live private spool violate the ownership contract and can escape detection until reconciliation. The receiver continues accounting for in-flight reservations separately.

## How to get a report

1. Use sender configuration `mode = "kafka_only"` with SQLite FULL and a directory set prior to `init` [sender_archive_dir](archive.md). The archive path and schema placement are included in the [configuration fingerprint](../crates/franzfer-agent/src/config.rs).
2. Stop the sender after `drain` and wait for the process to complete. With multiple instances, select the sender using the `--instance` parameter. The command takes [standard locks](../crates/franzfer-agent/src/main.rs) of the state, exchange, and archive directories. [Lock files](../crates/franzfer-agent/src/fs.rs) may be created upon entry.
3. Specify a coordinated storage boundary in milliseconds Unix. In the example, this is the start of 2025 by UTC. The date serves only as an example. The value must be positive and not later than the current time.

```sh
franzfer --config sender.toml retention-dry-run --before-ms 1735689600000 --limit 32
```

[The sample limit](../crates/franzfer-state/src/retention.rs) ranges from 1 to 128 records, [defaulting to 32](../crates/franzfer-agent/src/main.rs). It is applied in the order of addition of transmissions after the [primary SQL filter](../crates/franzfer-state/src/history.rs), before additional recipient and file checks. The result may be shorter. A repeated run with the same data will recheck the start of the sample. The limit does not affect the cost of database integrity checks or the size of read files.

## What does the command check?

- [Selection in SQLite](../crates/franzfer-state/src/retention.rs) opens the current journal for reading only with WAL. Schema version 5, successful `quick_check`, correct owner, path, revision, and hash are required. The command does not perform migrations or modify journal entries. Any incident blocks the entire report, as the [quarantine context](../crates/franzfer-agent/src/kafka.rs) may contain only Kafka coordinates and record hash.
- The journal must contain an exact set of reverse-channel sections with `next_safe = committed`. For the section of the current transmission, each receiver must have a positive position and broker-confirmed acknowledgment. The command operates without Kafka connection. Current broker positions, lag, and unread events in the report are not verified.
- [The receipt history](../crates/franzfer-state/src/history.rs) must confirm one original publication `PUBLISHED`, without address duplicates or associated audit records. Each configuration receiver must have either `DELIVERED` or `ARCHIVED`; a single `READY` is insufficient. Contested or negative events, regression of stage, foreign publication identifier, and mismatched recipient set exclude delivery. The creation and observation time of each receipt and the plan time must be strictly less than `--before-ms`.
- [File verification](../crates/franzfer-agent/src/retention.rs) compares the plan format, partition, and fragment size, expected spool path, size, and SHA-256 of both copies by journal. Verification rejects links and does not restore missing files. At [date-based placement](../crates/franzfer-agent/src/archive.rs) UTC days are taken from the original plan. Verification does not create archive directories.

## How to read JSON

`candidates` contains only identifiers `transfer` and `publication`, size `size` in bytes and `sha256`. The `unverified` field counts records that passed the journal filter but could not be verified according to the plan or files. It does not include records excluded by the journal itself. An empty list does not prove the absence of held files. If the journal or lock verification ended with an error, the report cannot be used.

To run file selection and verification tests, execute

```sh
cargo test -p franzfer-state r3_10
cargo test -p franzfer-agent --bin franzfer r3_10
```

## Retire one verified copy

After the retention period and replay window have expired, drain and stop the sender. Review the report and substitute its transfer ID and cutoff. Run as the sender account. Use a short reason without confidential data. It is stored in the audit log.

```sh
franzfer --config sender.toml retire-spool --transfer 2aa8e466c2d245b3a861d811746d8524 --before-ms 1735689600000 --reason retention-expired
```

The [command](../crates/franzfer-agent/src/retention.rs) records STARTED before removing the private spool file, requests directory sync and records OK. It preserves receipt history, the archive and deduplication state. A previous retry blocks retirement. A retirement intent blocks [new retries](../crates/franzfer-agent/src/control.rs). The cutoff is an operator decision. The command does not query Kafka for events still in flight.

If interrupted, repeat the same command under the same identity. An open intent permits an already absent spool only after checking the archive and journal again. A completed request returns its recorded success without another deletion. A changed reason, cutoff or identity is refused. Investigate any hold before proceeding. Keep the original account and arguments for recovery. On Windows, [directory sync](../crates/franzfer-agent/src/fs.rs) does not issue a device barrier. Evidence covers process failure, not power loss.

[Kafka exercise with two receivers](../benchmarks/evidence/k60-retire.json) · [Retry first](../benchmarks/evidence/k60-empty.json) · [Snapshot checks](../benchmarks/evidence/k60-snapshot.log)
