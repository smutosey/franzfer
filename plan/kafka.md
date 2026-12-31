# Franzfer · R2 and R4 tasks

[Roadmap](../ROADMAP.md) · [KFTP/1](../protocol/README.md) · [Architecture](../docs/architecture.md) · [Journal](../docs/recovery.md) · [Stack](../docs/stack.md) · [Scenarios](../tests/README.md)

This is a task for future implementation. By default, features are disabled; to verify S3 build, explicitly pass `--features s3`. Commands specify the names of test targets to be created together with the code. Execute from the root workspace. Submit changes, tests, commands, number of executed scenarios, and the test results journal without secrets. If the test environment is unavailable, mark it as "not verified". Omitted tests do not close the task.

**Dependencies.** Each R2 task requires all of R1. Each R4 task requires all of R2 and all of R3. Below are additional dependencies within stages. In case of contract divergence, first agree and update the corresponding specification. Generated types remain in `franzfer-wire`, pure rules in `franzfer-core`, transactions in `franzfer-state`, network operations in `franzfer-agent`.

**Scope.** In the paths below `core/`, `wire/`, `state/` and `agent/`, `crates/franzfer-{core,wire,state,agent}/` directories are meant respectively. Each command `--test NAME` corresponds to a file `tests/NAME.rs` within the specified crate. The card owns this test and the minimal connections of its modules. Agree among executors on common changes to manifests and root modules.

**Compatibility solutions.** On R2.1, R2.3, R4.2 and R4.8–R4.10 check [the first release rules](../protocol/README.md#initial-implementation-conventions) for tag ranges, receipt groups, strict queue, and quarantine.

## R2 · Contract KFTP/1

<a id="r2-1"></a>

### R2.1 · Schema and assembly

Depends on R1.

- **Input:** R1, tables Envelope, Manifest, tel, stage and reason from KFTP/1, attached `protoc`.
- **Files:** `protocol/kftp/v1/*.proto`, `wire/build.rs`, `wire/Cargo.toml`, `wire/src/generated.rs`.
- **Actions:** Move field numbers and types without renumbering. For six messages set one `oneof`. Distinguish absence of a required field from zero for allowed null values, including size, index, empty data, and reason. Preserve the specified exception for minor. Generate Rust via prost-build in OUT_DIR and descriptor set for contract validation. Do not contact the network during build.
- **Verification:** `cargo test --locked --offline -p franzfer-wire --test schema`. Verify field numbers and types, codes of both enumerations, oneof membership, presence, and incompatible permutations against a separately defined table.
- **Deliver:** the original schema, a reproducible build, a mapping table, and a test that detects number reuse or type changes.

<a id="r2-2"></a>

### R2.2 · Values and limits

Depends on R1, R2.1.

- **Input:** R2.1, identification rules, section selection and part geometry.
- **Files:** `core/src/transfer/`, `wire/src/mapping.rs`, `wire/src/limits.rs`.
- **Actions:** enter validated IDs, manifest, body, topic context, and recipient. Split logical output, publication, and receipt event. Verify UUID transfer, byte field lengths, UTF-8 byte size, valid identifiers, mandatory target, version_id, stage/reason, and revision. Parsing external name must not generate a path. Compute part count, offset, and length with overflow checking. Return an error on zero parts; otherwise apply KFTP/1 rule to the first four bytes of the ID.
- **Verification:** `cargo test --locked -p franzfer-core --test transfer_bounds` and `cargo test --locked -p franzfer-wire --test mapping`. For W1/W2 check size 0, 1, section boundaries, number of sections above the limit, logical length greater 4 GiB without allocating such a buffer, erroneous IDs, empty version S3 and incorrect recipient.
- **Hand over:** public verified types without dependencies from core SDK and Protobuf, error table and reversible transformations of valid messages.

<a id="r2-3"></a>

### R2.3 · Strict codec

Depends on R1, R2.1, R2.2.

- **Input:** R2.1–R2.2, key, topic, route configuration and record limit.
- **Files:** `wire/src/{codec,preflight,error}.rs`, `wire/src/lib.rs`.
- **Actions:** Limit size during decoding. Verify lengths, varint, depth, allowed field types, duplicate single fields at all levels, and multiple bodies, including two identical ones. Do not scan payload as nested protobuf. Decode via prost, verify key, version, channel, role, and recipient. Skip unknown optional fields of compatible version; reject unknown required variants. Provide planner with calculated actual encoded length without creating full large Inline. Hash is computed per file bytes.
- **Verification:** `cargo test --locked -p franzfer-wire --test strict_codec`. W2/W4, including truncated nested field, repeated body, foreign key, missing minor, additional field of compatible version, unknown major and enum, field reordering. Compare the calculated length with the actual result on varint boundaries.
- **Deliver:** bi-directional codec for six tele and diagnostic codes without raw data. No file or network effects on error.

<a id="r2-4"></a>

### R2.4 · Independent reference vectors

Depends on R1, R2.1, R2.2, R2.3.

- **Input:** R2.1–R2.3, W1–W4 and A1.
- **Files:** `tests/vectors/kftp-v1/`, `tests/reference/`, `wire/tests/golden.rs`.
- **Actions:** Save synthetic records with key, channel, expected values, or failure class. For the second decoder, use Python Protobuf with a separate environment and its own wire and semantics validation, without invoking Rust. Create both implementations independently and verify their contents without requiring serialized equality. For W3, define event sequences and expected build outcome for R4.5.
- **Verification:** `cargo test --locked -p franzfer-wire --test golden` and `python tests/reference/check_vectors.py --suite tests/vectors/kftp-v1`. Each decoder is required to process the entire body, including incorrect variants and permutations.
- **Deliver:** test corpus, offline reproduction instructions, report with zero discrepancies and checklist of checks postponed until the current disk path R4.

## R4 · Kafka Integration

For tests with the broker, use an isolated R1 profile. In the test adapter, read the path from `FRANZFER_TEST_KAFKA_CONFIG`. Require explicit marking of the test cluster, separate random routes, test groups, and directories. A run with `--ignored` in the absence of a profile must result in an error. Do not use production credentials. For observation, read actual committed offsets from a separate client and maintain an independent count of deliveries according to [test rules](../tests/README.md).

<a id="r4-1"></a>

### R4.1 · General interfaces and test environment

Depends on R2, R3.

- **Input:** R2, R3, R1 assembly profiles, verified KFTP and API journal types.
- **Files:** `agent/src/transport/{mod,ports}.rs`, `agent/src/kafka/mod.rs`, `agent/tests/support/kafka/`.
- **Implementation.** Separate acknowledged publication from byte retrieval. The inbound path passes record coordinates, assignment generation, the verified Envelope and a byte reservation. Inline, chunk assembly and the future R5 path must all produce the same verified temporary file. After sync and the READY transaction, the journal returns an acknowledgment to the consumer owner. Downloading a Claim and acknowledging its publication are separate operations. Define interfaces for publishing references from the R5 outbox and receiving them into staging under a size limit. Use a test implementation until R5. Without S3 support, never fall back silently or acknowledge an unprocessed Claim.
- **Verification:** `cargo test --locked -p franzfer-agent --test transport_ports` and the same command with `--features s3`. Check slow, successful, and interrupted load via simulator. No stable READY confirmation of processing is received.
- **Deliver:** accessible R5 interface, test adapter, and common observation fixtures. Verify that a network request does not hold a database transaction.

Within R4.1, also collect a minimal `franzfer run` startup with an explicitly specified local profile. It binds ports R3 and is used as a child process in integration tests R4/R5. On R4.11, the command should launch the real scenario without waiting for R6.1. Internal details remain modular; observed behavior is verified through the process and test environment.

<a id="r4-2"></a>

### R4.2 · Publication plan and channel configuration

Depends on R2, R3, R4.1.

- **Input:** R4.1, capture snapshot from R3, cluster metadata, route policies and limits R2.
- **Files:** `agent/src/kafka/{config,plan}.rs`, `core/src/publication.rs`.
- **Actions:** Link data, receipt, and replay with authorized roles, revision, and exact KFTP names. Verify the number of partitions, storage mode, and client-broker limit compatibility. For Inline, consider key, framing, and batch. Otherwise, check maximum chunk record considering index length and full payload, Begin, and End. Record the plan prior to first delivery, including actual partition, ID, geometry, transport, and recipient. Do not recompute configuration on restart. Under strict ordering, require one partition and one active delivery.
- **Verification:** `cargo test --locked -p franzfer-agent --test kafka_plan`. W1 and K1, exact inline boundary ±1 byte, zero bytes, impossible geometry, section expansion, inaccessible old section, and inconsistent configuration.
- **Deliver:** validator and a stable plan. Confirm via journal that no record has been published prior to plan preservation.

<a id="r4-3"></a>

### R4.3 · Sending via FutureProducer

Depends on R2, R3, R4.2.

- **Input:** R4.2, stable outbox and R3 snapshot.
- **Files:** `agent/src/kafka/{producer,send}.rs`.
- **Actions:** Reuse the producer within matching connection and trust settings. Enable idempotence and acks=all, account for min.insync.replicas. Limit in-flight bytes. For a single partition, serialize multi-part publisher publications. Send Inline or Begin and stream parts. End is allowed only after positive delivery reports for all parts. For Claim and Receipt, ensure ready record submission via the same interface. Do not consider queue placement as acknowledgment. On unknown results, repeat the entire plan with the same ID, preserve retry timing and snapshot. Only after final record acknowledgment complete the corresponding outbox.
- **Check:** `cargo test --locked -p franzfer-agent --test kafka_produce -- --ignored --test-threads=1`. Stop the broker, lose results after delivery, interrupt transmission before End, exhaust the window, restart the agent, and verify records independently by a separate reader.
- **Deliver:** message and acknowledgment log, peak window indications. No End for unacknowledged parts and no removal of single copy on failure.

<a id="r4-4"></a>

### R4.4 · Load acquisition and load limitation cycle

Depends on R2, R3, R4.1, R4.2.

- **Input:** R4.1–R4.2, memory, disk, and work queue limits R3.
- **Files:** `agent/src/kafka/{consumer,dispatch,flow}.rs`.
- **Actions:** One thread owns BaseConsumer and handles poll, pause/resume, and commit commands. Disable enable.auto.commit and enable.auto.offset.store, set auto.offset.reset=error, and perform explicit initialization of a new group. Before task transfer, register its offset, generation binding, and memory reservation. Never lose already delivered poll records during overflow. Free memory of parts after recording. Pause overloaded partitions with poll continuation. Preserve the ability to redownload End of active build. Do not wait for S3 or disk inside callback.
- **Verification:** `cargo test --locked -p franzfer-agent --test kafka_flow -- --ignored --test-threads=1`. K2, queue filling, disk delay, growth of parts beyond window size, another independent group.
- **Deliver:** report with maximum queue utilization and consumer service interval. Active build completes, unaffected group continues reading, premature commit does not occur.

<a id="r4-5"></a>

### R4.5 · Byte reception and verification

Depends on R2, R3, R4.4.

- **Input:** R4.4, case R2.4, file staging, inbox and outbox R3.
- **Files:** `agent/src/kafka/{receive,assembly}.rs`, `core/src/coverage.rs`.
- **Actions:** verify key, identifiers, topic, recipient, revision, name, and size before file allocation. Reserve full length and buffer for delivery. Bind build to topic, section, publication_id, and transfer_id; split temporary files by generations. A repeated Begin does not clear the map. Check offset, length, and full record; suppress identical duplicates, isolate conflicts. After End, verify coverage, length, and SHA-256 by file sequence. Inline and future R5 end with the same verification. Synchronize the file and perform a READY transaction with delivery assignment and receipt according to policy. Verify deduplication by logical delivery, including previously issued files after removal from directory.
- **Verification:** `cargo test --locked -p franzfer-agent --test kafka_assembly`. W1/W3, file tail first, premature End, missed middle, duplicates, different bytes under one index, unknown part, manifest collisions. For actual running of a large file use test environment R4.11.
- **Deliver:** a report for each vector with its status and the number of delivery tasks created. Only a complete and verified file generates one logical delivery.

<a id="r4-6"></a>

### R4.6 · Secure partition position

Depends on R2, R3, R4.4, R4.5.

- **Input:** R4.4–R4.5, positions and transaction confirmations R3.
- **Files:** `core/src/offset_window.rs`, `agent/src/kafka/commit.rs`. When necessary to extend access to `state/src/positions.rs` by agreement with owner R3.
- **Actions:** Track received intervals by section and generation, maintain linkage of all parts until READY. Advance next_safe only for fully processed prefixes that allow Kafka numbering gaps. First store a safe local position, then send an explicit position map. One commit request in flight. Record successful responses separately; on timeout, reverify state. Do not acknowledge the last completed task bypassing an open one. On startup, compare broker position, local proofs, and start of available journal. On disconnection, shut down the section.
- **Verification:** `cargo test --locked -p franzfer-core --test offset_window` and `cargo test --locked -p franzfer-agent --test kafka_commit -- --ignored --test-threads=1`. For 40, 42, 43 with unfinished 42 check 41, after closing 42 get 44. Reproduce crash before READY, after READY until commit, after commit until delivery and loss of response.
- **Deliver:** trace of actual committed offsets and transactions, including handling of late responses. The result does not overlap an open record.

<a id="r4-7"></a>

### R4.7 · Rebalancing and stopping

[One-owner mode](../docs/kafka-options.md#partition-assignment) implemented. Actual smokec test: `python -B benchmarks/runner/rebalance.py`. [Results and limitations](../docs/validation/kafka-recovery.md).

Depends on R2, R3, R4.6.

- **Input:** R4.6, journal R3 ownership control and group protocol from R1.
- **Files:** `agent/src/kafka/{rebalance,shutdown}.rs`.
- **Actions:** Through ConsumerContext on rollback, prevent new tasks on the rolled-back section, increment the local generation, and defer results of old tasks until state is recorded. Separate late commit callbacks from the current generation. Do not block callbacks by waiting for disk. Upon assignment, verify positions and journal permissions, and resume from a confirmed position. Do not deliver files without the previous journal and confirmed ownership. On drain, stop new tasks, complete the available safe prefix, and close clients by deadline.
- **Verification:** `cargo test --locked -p franzfer-agent --test kafka_rebalance -- --ignored --test-threads=1`. K1, forced rollback between parts, delayed worker, network disconnection on stop, restart with and without volume. Do not start two owners of one directory.
- **Deliver:** lineage tracing, revoked sections, and re-reads. Old tasks do not alter the current inbox or positions.

[Intermediate result R4.7](../docs/validation/kafka-recovery.md). For current manual assignment, reproduce receiver disablement, stop, and recovery with the previous owner. Confirmation of rights to the previous journal and prohibition of the old owner continuing delivery are required for up to two active instances of a group. Network disconnection checking does not replace section revocation.

<a id="r4-8"></a>

### R4.8 · Quarantine and verification

Depends on R2, R3, R4.5, R4.6, R4.7.

- **Input:** R4.5–R4.7, incidents and audit R3.
- **Files:** `agent/src/kafka/{quarantine,reconcile}.rs`, `core/src/incident_policy.rs`.
- **Actions:** split transient failure, integrity violation, final rejection, and uncertain delivery. Transient failure preserves state and retains the next attempt. For conflicts, isolate data within quotas, retain Kafka coordinates and root cause. For unverified ID or revision, halt splitting without sending an unconfirmed receipt. For trusted final rejection prior to delivery, record REJECTED and reason. In uncertainty, record UNCERTAIN. Neither timeout nor quarantine placement allows automatic bypass. For manual resolution, require auditable justification and confirmation of quarantine integrity; do not advance position without a consensus rule.
- **Verification:** `cargo test --locked -p franzfer-agent --test kafka_quarantine -- --ignored --test-threads=1`. W2/W3/K2, unknown ID, quarantine quota exhausted, unavailable revision, broken build, and unconfirmed delivery.
- **Deliver:** the matrix "failure → state → receipt validity and commit", recovery journal without secrets. No automatic skip or re-import upon uncertainty.

<a id="r4-9"></a>

### R4.9 · Receipts and recipient reconciliation

Depends on R2, R3, R4.3, R4.6, R4.7, R4.8.

- **Input:** R4.3, R4.6–R4.8, receiver snapshot, receipts and outbox tables R3.
- **Files:** `agent/src/kafka/receipts.rs`, `core/src/receipt_policy.rs`.
- **Actions:** Send priority events from outbox via topic-specific channels by recipient; on retry, preserve event_id and seq. On sender side, verify ACL profile, topic, target, source sender ID, plan, revision, and sha256. Store history and highest proven stage transactionally until channel receipt position is confirmed. Account for early receipt before local PUBLISHED. Isolate sequence conflict and contradictory failure; lower seq does not roll back success. Return to R3 resolution for mandatory recipients and deadlines. For unconfirmed events, do not report delivery and do not remove the last copy without separate policy.
- **Check:** `cargo test --locked -p franzfer-agent --test kafka_receipts -- --ignored --test-threads=1`. A1, two receivers with different stages, lost ACK, retry, reordering, foreign topic, early receipt, result conflict, route without reverse channel.
- **Deliver:** event history and result calculation for each recipient. Publishing in the directory does not constitute confirmation of import into the receiving application.

<a id="r4-10"></a>

### R4.10 · Targeted retry

Depends on R2, R3, R4.2, R4.3, R4.8, R4.9.

- **Input:** R4.2–R4.3, R4.8–R4.9, original or reference to saved version, authority journal R3.
- **Files:** `agent/src/kafka/replay.rs`, `core/src/replay_policy.rs`.
- **Actions:** Accept from the journal owner a reviewed request for one recipient. Verify revision, rights, presence of original, and absence of uncertainty. Preserve original transfer_id, manifest, and mode; create a new publication_id with target and replay-topic section. Do not recalculate the existing plan. Account for open replay during S3 hold. The recipient uses a shared inbox for data and replay. For already issued files, send a fresh receipt with incremented seq and new publication_id without redelivery. For UNCERTAIN, require reconciliation.
- **Check:** `cargo test --locked -p franzfer-agent --test kafka_replay -- --ignored --test-threads=1`. A2, receipt loss after delivery, two recipients, replay to wrong recipient, original lost, version unavailability through R5 simulator, data race and replay.
- **Deliver:** interface for future CLI and trace route, recipient, transfer_id, publication_id, seq, and delivery count. Another recipient does not receive a repeat event.

<a id="r4-11"></a>

### R4.11 · Kafka end-to-end acceptance

Depends on R2, R3, R4.1, R4.2, R4.3, R4.4, R4.5, R4.6, R4.7, R4.8, R4.9, R4.10.

- **Input:** R4.1–R4.10, isolated test environment R1.3. In this task, add a simple independent observer to the R1.3 ledger. `tests/lab/` for verifying the first visible bytes and the number of deliveries. R7.1 later expands it for benchmarks.
- **Files:** `agent/tests/kafka_e2e.rs`, `agent/tests/support/kafka/`, `tests/kafka/`.
- **Actions:** Start the publisher and two independent receivers with separate journals, verify Inline, parts, strict ordering, and receipts. Start a large file larger than 4 GiB with a limited window and documented disk buffer. Repeat with a slow receiver, disk filling, response loss, rebalancing, retention expiry, and shutdown before and after READY. Verify both build profiles. For Claim, limit to the simulator; real S3 results belong to R5.
- **Verification:** `cargo test --locked -p franzfer-agent --test kafka_e2e -- --ignored --test-threads=1` and `cargo test --locked -p franzfer-agent --features s3 --test kafka_e2e -- --ignored --test-threads=1`. Verify exact bytes, first visibility, number of deliveries, and actual group offsets independently of agent counters.
- **Deliver:** cleaned report W1–W4, K1–K2, A1–A2 with seed, versions, results of each failure, and list of failed checks. Closure criterion — absence of corrupted outputs, hidden losses, and automatic duplicates when the journal is preserved.
