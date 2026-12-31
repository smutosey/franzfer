# Franzfer Rust review

[Development board](../../plan/board.md) · [Local checks and measurements](../../benchmarks/k61.md) · [Crate boundaries](../../crates/README.md)

The review covers the Kafka and SQLite FULL path. It combines source inspection, independent feedback via Orca, focused regression tests and workspace checks. S3 internals, vendor code, platform power failure and hosted GitHub runners were outside the review. The references were [Apollo Rust practices](https://github.com/apollographql/skills/tree/7bb6475737811c4e20d6cee177d582b091ad44e0/skills/rust-best-practices) and [review checklist](https://github.com/apollographql/rust-best-practices/tree/0727a45244caa460be11d2c446e9b79a518bd8c4/.codex/skills/rust-code-review).

## Changes made

- **Initialization.** [The CLI](../../crates/franzfer-agent/src/main.rs) checks mounted Kafka TLS paths before opening state for init. The [CLI test](../../crates/franzfer-agent/tests/cli.rs) verifies failure before either managed directory changes. See the [security review](security-review.md).
- **Namespace ownership.** [Protocol names](../../crates/franzfer-core/src/protocol.rs) now have one implementation used by envelope routing, Kafka, refetch, retention and metrics. The [binding](../../crates/franzfer-agent/src/config.rs) includes the namespace. The [reopen test](../../crates/franzfer-agent/src/storage.rs) checks refusal without rebinding a previous journal. Use the [migration guide](../cli.md#kafka-namespace-migration).
- **File naming.** [available_name](../../crates/franzfer-agent/src/fs.rs) folds the candidate once per lookup. Existing entries are still checked individually, including case collisions. No change to no-replace installation or synchronization.

## Batched originals

**Q5.** The sender may lose the grouped acknowledgment for A after starting B on the same partition. The original [guard experiment](../../benchmarks/k61.md) forced one flush per multipart file. Grouped acknowledgments remain enabled. The [receiver](../../crates/franzfer-agent/src/receive.rs) now allows one additional assembly per interrupted partition exclusively for a previously recorded original. When a targeted replay arrives before the data topic, SQLite FULL retains the first delivery ID and [records the original ID](../../crates/franzfer-state/migrations/005.sql) after the complete original has been verified. The receiver validates the publication ID and manifest through the journal, reserves capacity, checks the bytes, and never issues that duplicate again. The [cursor](../../crates/franzfer-agent/src/kafka.rs) keeps the offset behind the open file through this verification.

[Tests](../../crates/franzfer-agent/src/receive/tests/interrupted.rs) cover partial B, duplicate A after pickup, completion of B, rejected interleaving, capacity, identity and uncertain pickup. If the journal no longer contains A, including after an offsets-mode restart, there is no evidence for this exception. The receiver stops before advancing through the gap. A temporary copy can require space for one extra original per affected partition.

## Targeted retry

**Q4.** For Kafka-only SQLite FULL senders, [schema 4](../../crates/franzfer-state/migrations/004.sql) stores one pending replay per sender. [Registration](../../crates/franzfer-state/src/replay.rs) binds the audited request, transfer, recipient, immutable publication ID and plan before Begin. [Recovery](../../crates/franzfer-agent/src/send/durable_replay.rs) checks the source digest and plan and completes the same publication before another retry. Kafka can receive duplicate frames after an uncertain ACK. The final transaction records success and removes the pending job together. The same completed request returns success without reopening its spool file. Other arguments fail. The [journal tests](../../crates/franzfer-state/tests/replay.rs) exercise rollback and rejection of a legacy unresolved request.

Back up a stopped sender before upgrading. Opening an older SQLite journal migrates it forward. Do not downgrade against a migrated journal. An older unresolved retry with no stored plan requires manual reconciliation. This recovery contract does not cover other backends or process-only durability.

## Spool capacity

**Q6.** [Sender scans](../../crates/franzfer-agent/src/send.rs) share the retained byte count across batches under the state owner lock. [Quota tests](../../crates/franzfer-agent/src/send/scan_tests.rs) compare with a fresh count and check restart, offline removal and live quarantine growth. See the [retention policy](../retention.md#routes-without-receipts). This change targets the growing sender spool. It does not cache mutable receiver directories.

## Partition checkpoints

**Q7.** [Reader::flush](../../crates/franzfer-agent/src/kafka.rs) persists safe prefixes before the broker commit and records confirmed offsets after success in a separate transaction. Receipt fences can cover the first phase. Pending in-memory positions are cleared only after local confirmation. [Journal::advance_batch](../../crates/franzfer-state/src/positions.rs) retains single-row autocommit. The [16-partition test](../../crates/franzfer-state/tests/positions.rs) compares 32 autocommit operations with two grouped commits. Other tests cover rollback on stale generation, duplicate entries and unsafe advancement. These are transaction counts, not measured disk flushes.

## Architecture decision

Keep the existing four crates. Protocol types and names belong to core, decoding and framing to wire, durable transitions to state and platform I/O to the agent. Keep [wire preflight](../../crates/franzfer-wire/src/preflight.rs) independent from the [Python decoder](../../tests/wire/check_vectors.py). Leave the bounded publication window, file worker limits and memory reclamation unchanged. Move code across modules when changing a contract, for example replay planning into state and Kafka transport into the agent. A second executor or a different journal engine would need its own evidence.

The [Windows directory synchronization limit](../archive.md) still applies. The [site checklist](../../plan/optional-validation.md) records this separately from restart tests.

## Final Kafka review

The follow-up review covered the default SQLite FULL flow, including offline backup checks, sender admission, ordering across topics, partition validation and the benchmark observer. It did not review S3 or qualify a production deployment.

| Finding | Resolution | Verification |
|---|---|---|
| A targeted retry can arrive first because data and replay topics advance independently. A later repeat of the original could block an unfinished successor. | [Schema 5](../../crates/franzfer-state/migrations/005.sql) keeps the first inbox identity. On a fully verified ordinary delivery with another ID, the poll owner records a second identity before advancing the cursor. An unrelated ID cannot take over an interrupted stream. | [Replay-first test](../../crates/franzfer-agent/src/receive/tests/interrupted.rs) exercises serial and parallel preparation, reopening and pickup. |
| A backup could accept a pending retry without a confirmed original or with conflicting geometry. | The [snapshot inspector](../../tools/release/snapshot.py) checks the original publication, plan, spool path and audit relation. It also checks schema 5 identity collisions. | [Snapshot suite](../../tools/release/test_snapshot.py) covers invalid originals, double audit entries, plan mismatches and restore. |
| A request timeout could hide the generated ID needed to safely retry. | [CLI](../../crates/franzfer-agent/src/main.rs) prints a generated request ID to stderr before submission. The response on stdout remains machine-readable. | [Negative CLI test](../../crates/franzfer-agent/tests/cli.rs) and a live targeted retry. |
| A record on the wrong partition or a reused publication ID could bypass reservation ownership. | [Reader](../../crates/franzfer-agent/src/kafka.rs) checks the configured partition and [admission](../../crates/franzfer-agent/src/receive.rs) requires the open assembly to match the reservation. | Tests cover [data and replay quarantine](../../crates/franzfer-agent/src/kafka.rs) and [ownership across partitions and topics](../../crates/franzfer-agent/src/receive/tests.rs). |

The [Linux checks](../../tools/check/check.sh) passed formatting, Clippy, dependency checks and workspace tests. Summing 27 Cargo result lines per profile gave 268 passed and 13 ignored with no defaults, 287 passed and 21 ignored with all features, zero failures in either profile. These suites overlap. The Python snapshot suite passed 19 tests. A separate [Kafka test](../../crates/franzfer-agent/tests/kafka_e2e.rs) used three partitions and two subscribers. Three inputs produced six deliveries, targeted replay succeeded and restart caused no redelivery. The replay-first interruption itself was a deterministic component test.

**Operational limits.** Back up a stopped SQLite route before upgrading. The schema migrates to version 5. Earlier binaries cannot open the migrated journal. Verified-original binding is limited to Kafka-only SQLite FULL. A route without persistent history cannot use that evidence after losing its journal. The private spool and immutable ready-input contract still apply. The byte quota cannot bound the number of empty files. Monitor free space and file counts. This review preceded the [0.1.0 Windows checks](release-0.1.0.md). Hosted GitHub jobs are tracked separately.

[Matched JVM and Franzfer runs](../../benchmarks/review-many.md) use distinct hashes for the builds before and after this review.
