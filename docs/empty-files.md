# Zero-byte inputs

A finished zero-byte file can travel in a single Kafka Inline record. By default Franzfer sends it. The [sample manifest](../deploy/examples/routes.toml) illustrates both policies. `send_packages` leaves empty files in place. `send_reports` keeps the default. Choose based on the receiving application’s contract.

| Kafka-only sender setting | New, closed input of length zero |
|---|---|
| `skip_empty_files = false` (default) | Capture, archive if configured, publish and await receipts. |
| `skip_empty_files = true` | Leave the file at its original path. Create no claim, archive or publication. Check it again on a later scan. |

Set this option in a **sender** section. For a single sender use `FRANZFER__SKIP_EMPTY_FILES=true`. With a manifest use `FRANZFER__INSTANCES__SEND_PACKAGES__SKIP_EMPTY_FILES=true`. An enabled setting on a receiver fails configuration validation. The setting controls new admissions. It does not cancel unfinished transfers or affect replay. A skipped file continues to occupy a directory entry on each scan. Producers should clean up abandoned placeholders.

**File readiness is a separate requirement.** Write under a temporary name such as `report.enc.part`, close it and atomically rename it to `report.enc` on the same filesystem. The [scanner](../crates/franzfer-agent/src/send.rs) ignores names ending in `.part` or `.tmp`. A final name presented while a writer is active can be claimed before the writer finishes. Checking for zero cannot protect a partially written nonempty file. Recursive scans check for ambiguous basenames before the size filter.

## Verification

Run `python -B benchmarks/runner/replay_control.py --empty` on the configured smokec lab. The [runner](../benchmarks/runner/replay_control.py) first enables the filter, verifies that the source remains and checks SQLite for zero transfers. It restarts with the default policy, using the same journal and input. The [result](../benchmarks/evidence/k51-empty.json) records the empty SHA-256, zero-length spool and archive, one delivery per receiver, one directed replay to archive and no repeat file after either receiver restarts. The temporary placeholder remains untouched. Flat and recursive scans, pending files and environment parsing are covered by [scan tests](../crates/franzfer-agent/src/send/scan_tests.rs) and [settings tests](../crates/franzfer-agent/src/settings/tests.rs).

During migration, review the legacy JVM sender in the original distribution, `FileSendingServiceImpl.kt`, function `checkFileForReadyToSend`. Its readiness check attempts to delete a zero-length file and returns false. Neither Franzfer policy deletes an input solely because it is empty.
