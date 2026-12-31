# R3. Stable Franzfer kernel

[Development Plan](../ROADMAP.md) · [Modules](../crates/README.md) · [Architecture](../docs/architecture.md) · [KFTP/1](../protocol/README.md) · [Recovery](../docs/recovery.md) · [Testing](../tests/README.md)

Cards are intended for future implementation. The stage input consists of fully completed R1 and R2 goals. Use fixed dependencies, supported platform profiles, and protocol types of these stages. Operate on synthetic files within a separate temporary directory. Real Kafka and S3 clients will be connected later. In R3, verify contracts through managed adapter simulations.

Paths in cards are relative to `crates/`. For a single executable package `franzfer-agent`, tests should connect via modules `#[cfg(test)]` targeting `franzfer`. Do not add a public interface for testing. Align module declaration in the parent file with the package owner. In each card, specify a command **to be run from the root of the repository for future verification**. The filter name must appear in the test path. Empty selections, skipped scenarios, or unrun platforms do not validate results. On passing, attach a list of modified paths, command logs with the number of passed checks, constraints, and remaining errors.

<a id="r3-1"></a>

## R3.1 · Adapter states, events, and boundaries

Depends on R1, R2.

**Inputs and files.** R2 models, transitions from document recovery. `franzfer-core/src/{lifecycle,decisions}.rs`, `franzfer-agent/src/ports/`, test implementations in `franzfer-agent/src/test_support/`.

**Operation.** Reuse ID and manifest R2. Set clean transitions for event send and receive and current stage. Return the expected previous state, new stage, and ordered actions. Separate the command to execute an action from the event confirming it. Distinguish temporary error, failure, result loss, and ID conflict. In the agent, define contracts for clocks, ID generator, file access, journal, Kafka publication, and version storage. For reading, provide a bounded stream, cancellation, and failure during transfer. For writing—operation identity and result with confirmation or undefined outcome. Do not include SDK, SQL, and Tokio types in the core.

**Verification.** `cargo test -p franzfer-core r3_01` and `cargo test -p franzfer-agent --bin franzfer r3_01`. Pass both state chains, event repetition, forbidden transition, failure after delivery, and loss of response. Reconfirmation does not trigger redelivery; skipping verification before READY is unacceptable.

**Deliverables.** The transition table with negative cases, implemented contracts, and deterministic test adapters. For each external action, specify the completion event and the recovery rule.

<a id="r3-2"></a>

## R3.2 · Configuration and immutable route revision

Depends on R3.1.

**Inputs and files.** Route parameters from architecture, KFTP/1 limitations and build capabilities. `franzfer-agent/src/config/`, `franzfer-core/src/policy.rs`, `franzfer-agent/tests/fixtures/config/`.

**Operation.** Separate strict parsing of `franzfer.toml` from semantic validation. Validate ID, positive revision, uniqueness of recipients, mandatory receipts, consistency of limits, deadlines, and order mode. Validate intersection of available transports. For `auto` with two paths, require a threshold. Reject configurations requiring S3 in the absence of the `s3` feature. Store in a snapshot references to source secrets. Reject rule changes in the previous revision. Isolate local path validations for R3.3. Handle endpoint temporary unavailability separately from parameter errors.

**Verification.** `cargo test -p franzfer-agent --bin franzfer r3_02` and `cargo test -p franzfer-agent --bin franzfer --features s3 r3_02`. Verify unknown field, empty intersection, invalid part size, ambiguous policy, secret rotation, and S3 configuration in both profiles. The test secret value is missing from errors, the journal, and debug output.

**Deliverables.** Validator, revision snapshot and anonymized positive and negative configuration examples with expected error codes.

<a id="r3-3"></a>

## R3.3 · File operations and exclusive ownership

Depends on R3.1.

**Inputs and files.** Volumes profiles from R1, file port R3.1, F1 and OS. `franzfer-agent/src/fs/{roots,names,durable}.rs`, `franzfer-agent/src/os/`

**Operation.** Verify actual roots and directory nesting considering case, aliases, and links. Limit operations to trusted directories, exclude traversals through links and path substitution between verification and opening. Allow only one valid base name for external names. Isolate exclusive creation, full write, synchronization, publication without replacement, and directory ownership operations. When atomicity cannot be guaranteed, allow only a user-agreed marker. Upon loss of exclusive ownership, prohibit writing. Do not propagate local locking to unverified inter-node switching.

**Verification.** `cargo test -p franzfer-agent --bin franzfer r3_03 -- --test-threads=1` on Windows and Linux. Test register and name collisions, references, two-owner race, and occupied name. Verify the content of the source file after conflict and ensure no record exists outside the test root.

**Deliverables. Platform primitives and the matrix of verified modes on each tested volume. Inaccessible guarantees must be detected before acquisition.**

<a id="r3-4"></a>

## R3.4 · SQLite, migrations and journal identity

Depends on R3.1.

**Inputs and files.** Logical tables of the recovery document, solution R1 for SQLite. `franzfer-state/src/{open,migrate,writer}.rs`, `franzfer-state/migrations/`, `franzfer-state/tests/`.

**Operation.** Separate explicit creation of a new store from opening an existing one without automatic creation. Verify the expected store ID against external binding. Apply migrations transactionally, check engine, WAL, FULL, and foreign key versions. Implement routing, transfer, publication, upload, part, assembly, inbox, position, outbox, receipt, and audit schemes. Add uniqueness for logical delivery, event_id, and the pair "delivery + seq", indexes for pending tasks. For u64 fields, define reversible representation and correct sorting at the signed range boundary. Write through a dedicated stream with a bounded queue.

**Verification.** `cargo test -p franzfer-state r3_04`. Test clean and re-migration, rollback on failure, unknown schema version, foreign ID, missing journal, corrupted copy, extreme u64 values, and duplicate keys. Failed journal opening does not create a new journal.

**Deliverables.** Versioned migrations, opening and writing API, reopening tests, and actual SQLite configuration report.

<a id="r3-5"></a>

## R3.5 · Inbox, outbox, and position transactions

Depends on R3.2, R3.4.

**Inputs and files.** Route snapshot, R3.1 solution, R3.4 schema. `franzfer-state/src/{transfers,inbox,outbox,positions,audit}.rs`.

**Operation.** Implement conditional state transition with generation check, previous stage verification, and identity match. Atomically fix READY, reference to synchronized file, delivery task, and receipt when reverse channel is enabled. Similarly link delivery, archiving, and their receipts. Preserve publication plan prior to network actions. For S3, provide a transaction "version + task Claim". Separate safe offset, broker-confirmed position, and owner's generation. Discard stale completions. Prefix calculation and Kafka call belong to R4. Network and file copying do not retain transaction.

**Verification.** `cargo test -p franzfer-state r3_05`. Introduce a failure between transaction operations and after commit until response return. After opening, only the full set of changes or their absence is allowed. A repeated concurrent transition does not create extra work; outdated generations do not alter position.

**Deliverables.** Transaction API, rollback and retry scenarios, and recovery of unfinished tasks after restart.

<a id="r3-6"></a>

## R3.6 · Detection and capture of the original

Depends on R3.3, R3.5.

**Inputs and files.** Readiness policy, approved directory operations, test F2. `franzfer-agent/src/source/{scan,watch,claim,snapshot}.rs`.

**Operation.** Merge startup and periodic sweeps with notifications, combine repeats by specific source. Verify readiness and backup before capture. Record CLAIM_INTENT with constant transfer_id. On the same volume, perform exclusive transfer of ready file to spool. Between volumes — copy to a closed temporary file, synchronization, verification, and preservation of original linkage. Verify source integrity. Record size and SHA-256 from snapshot before CAPTURED. Policy on empty files is explicit. In case of uncertainty, do not delete the source and do not assign a new ID.

**Verification.** `cargo test -p franzfer-agent --bin franzfer r3_06`. Lose notification, repeat event, pause recording, change source, stop copying, pass empty file. For a ready source one recording CAPTURED, for an incomplete one there is no publication. The checksum of the snapshot matches independently.

**Deliverables.** Scanner, event adapter, volume capture and tests for both branches of operation. Mark scenarios verified only by simulation.

<a id="r3-7"></a>

## R3.7 · Publication plan, queues, and limits

Depends on R3.6.

**Access and files.** Capture snapshot, route revision, encoded record sizes from R2, receiver capabilities. `franzfer-core/src/publication.rs`, `franzfer-agent/src/scheduler/`.

**Operation.** Determine the available path, verify the threshold and constraints of the selected path. Calculate inline or geometry of parts taking into account the full record size. For Claim, save the profile and expected key. Select the partition by KFTP/1 and save the plan until the first publication attempt. Repeat the same plan upon loss of response. Limit the number of tasks, bytes in flight, disk reserve per volume accounting for the second copy and journal space. Upon resource release, resume pending tasks. Handle receipts during overload. For strict ordering, block the next file until the previous error is resolved. Save the time of the next attempt with bounded delay and random jitter.

**Verification.** `cargo test -p franzfer-core r3_07` and `cargo test -p franzfer-agent --bin franzfer --features s3 r3_07`. Size variants below and above threshold, overflow, change in number of partitions, loss of ACK, queue saturation, temporary error, and reserve release. On retry, path, plan, partition, and ID do not change.

**Deliverables.** Scheduler with managed clocks and call journal for test transport. For R4/R5, pass exact publication, ban, and repeat conditions.

<a id="r3-8"></a>

## R3.8 · File verification and resilient inbox

Depends on R3.7.

**Inputs and files.** Manifest R2, publication identity, owner generation, reserved limit. `franzfer-agent/src/receive/{staging,verify,ready}.rs`.

**Operation.** Provide R4/R5 adapters with a temporary file under an internal name with generation isolation. Before writing, verify available space and boundaries, and limit data to the declared size. For parts, require proof of complete coverage and End from R4; for Claim, require an exact, verified version from R5. Send these attributes through test adapters in R3. Verify file length and streaming SHA-256, synchronize data and directory changes, trigger transaction READY. Only after successful completion return confirmation for position calculation. During deduplication, verify manifest linkage. Isolate conflicts with recording the cause.

**Verification.** `cargo test -p franzfer-agent --bin franzfer r3_08`. Verify W1 and W3 at the boundary of a completed file, including writing only the last part, incorrect version, crash, hash mismatch, outdated generation, sync failure, and database failure. No negative case allows progression of position.

**Deliverables.** Contract for transfer of prepared file, confirmation after stable fixation, deduplication and quarantine tests.

<a id="r3-9"></a>

## R3.9 · Local delivery and archiving

Depends on R3.8.

**Inputs and files.** Stable writing READY, name policy and verified operations R3.3. `franzfer-agent/src/output/{prepare,publish,archive}.rs`.

**Operation.** Save the verified inbox copy until completion of required stages. Prepare the file outside the observable set on the target volume. Verify length and hash, synchronize, write OUTPUT_INTENT with name and proof of ownership. Publish without replacement or according to a mutually agreed marker rule. Record DELIVERED with acknowledgment. During a confirmed conflict prior to publication, wait within policy limits; in case of unknown outcome, block reissue. Archive separately from the saved copy and only then mark ARCHIVED. Archive error repeats exclusively the archiving action.

**Verification.** `cargo test -p franzfer-agent --bin franzfer r3_09`. An independent observer opens the file immediately after readiness signal. Verify the occupied name, two different IDs with the same name, immediate file removal and retry after archive failure. No early incomplete files, overwrites, or second delivery.

**Deliverables.** Executors of delivery and archiving, observer journal, table of proven failure and uncertainty distinction.

<a id="r3-10"></a>

## R3.10 · Receipts, targeted retry and hold

Depends on R3.9.

**Inputs and files.** Stages and Receipt codes from KFTP/1, policy of mandatory recipients, deadlines and reverse channel mode. `franzfer-core/src/{receipts,retention}.rs`, `franzfer-state/src/receipts.rs`, `franzfer-agent/src/maintenance/`

**Operation.** Verify channel role, receiver, plan, revision, ID, and hash. Maintain history with deduplication by event_id and unique seq within delivery. Receipt may precede local PUBLISHED. Do not roll back success on late events. On conflict, block cleanup until verification. Network retry preserves the event. Address retry creates a new publication_id with the same transfer_id. For already delivered files, send a new receipt without redelivery. Before cleanup, verify mandatory stages, prohibitions, retention period, and open retries. Eliminate cleanup and replay race via persistent intent record. Do not remove the last copy from unconfirmed without a coordinated rule. Maintain deduplication throughout the entire retry duration.

**Verification.** `cargo test -p franzfer-core r3_10`, `cargo test -p franzfer-state r3_10` and `cargo test -p franzfer-agent --bin franzfer r3_10`. Pass A1 and A2 with permutations, losses, and conflicts. Simultaneously request replay and cleanup, advance test clocks. No held copy is deleted.

**Deliverables.** The receipt aggregator, journal of cleaning decisions, test implementation of targeted retry, and list of conditions under which an operator is required.

<a id="r3-11"></a>

## R3.11 · Restart and verify uncertain operations

Depends on R3.10.

**Inputs and files.** All failure points from the recovery document. `franzfer-agent/src/recovery/`, `franzfer-core/src/reconciliation.rs`.

**Operation.** Before scanner startup and delivery, confirm ownership and identity of the journal, revisions, sources, group, and storage. Verify CLAIM_INTENT against the original and spool. For unsent publications, restore the same plan. For open builds, request a re-read from a safe offset. After READY, restore the task from inbox. In OUTPUT_INTENT, confirm results only with sufficient proof of ownership and integrity or via the user's journal. In case of doubt, record UNCERTAIN and prohibit automatic retry. Isolate orphaned files for verification. Operator operations must be conducted through the journal owner with mandatory auditing.

**Verification.** `cargo test -p franzfer-agent --bin franzfer r3_11`. Perform two consecutive recoverys of the same snapshot. The set of uncompleted actions does not increase. Loss of journal, foreign volume, disappearance of result after delivery, and mismatch of positions block dangerous continuation. R6 commands are currently simulated via application API calls.

**Deliverables.** The recovery executor, matching each failure point with an automatic or manual resolution and revalidation tests.

<a id="r3-12"></a>

## R3.12 · Failure checking with forced shutdown

Depends on R3.11.

**Inputs and files.** Scenarios F1–F3, A1–A2 and local OS part, action boundaries R3.1–R3.11. `franzfer-agent/src/test_support/crash/`, `franzfer-agent/src/r3_12.rs`, `tests/core/`.

**Operation.** Lift the child test process onto a separate directory and real journal. Stop it forcibly through managed barriers before and after capture, synchronization, transaction READY, visibility of exit, DELIVERED recording, receipt sending, and cleanup. Individually implement disk errors and directory unavailability. An independent monitor preserves expected IDs, actually visible bytes, number of adapter deliveries, and acknowledgments. After each crash, restart and retry messages. Do not include emergency stop test commands in the production build.

**Verification.** On Windows and Linux, run the following commands from the root after implementation.

```text
cargo test -p franzfer-agent --bin franzfer r3_12 -- --test-threads=1
cargo test -p franzfer-agent --bin franzfer --features s3 r3_12 -- --test-threads=1
cargo test --workspace --locked
cargo test --workspace --locked --features franzfer-agent/s3
```

**Deliverables.** The matrix "platform × action × stop point × fact after restart", the reproducible scenario and result of each check. R3 completion conditions — all confirmed tasks are preserved, no corrupted outputs and unexplainable skips, undefined output does not auto-reproduce. List separately the unchecked volume properties. Process termination by itself does not confirm data integrity upon power loss.

## Stage boundaries and further transmission

R4 R5 receives the same mechanisms together with the object version port and cleanup intentions. R6 receives shutdown control, diagnostics, and reconciliation. Real rebalancing, lost S3 response, and Pod switching require integration tests at these stages.

Verify access to a specific route against D0 marker format, volume properties, storage identity source, result delivery method, and removal rules in unconfirmed. For undefined modes, use explicit termination with reason. These decisions do not hinder development or negative testing on local synthetic data.
