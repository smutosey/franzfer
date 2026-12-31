# R4.7 · Kafka receiver pause and resume

For SQLite FULL static assignment is used by default. For Kafka-only receiver [assignment via group](../kafka-options.md#partition-assignment) can be enabled. One process exclusively owns the journal and directories of the entire route. Support for two independent journals of one receiver is not available.

## K53 recovery checks

The [recovery series](../../benchmarks/k53.md) covers both directions of a lost commit exchange, a late worker after the file barrier, a live partition revocation and drain during disconnection. [Independent Kafka observations](../../benchmarks/evidence/k53-ack.json) show why an offset can advance before delivery. SQLite already holds the pending file and its READY receipt. On restart Franzfer finishes the handoff even if there are no remaining records in Kafka.

## Feedback between file parts

[Scenario](../../benchmarks/runner/rebalance.py) on the running smokec delivers the first file and receives half of the second. The group includes a technical client, to which data is assigned. It neither delivers nor records anything. Franzfer remains in the group upon incomplete section set, removes readiness, and suspends processing. After the second participant leaves, the same process checks positions and repeats the unfinished assembly. The withdrawal handler does not wait for disk. Preparation workflows complete before the next polling. [Implementation of ownership](../../crates/franzfer-agent/src/kafka/rebalance.rs) and [processing cycle](../../crates/franzfer-agent/src/main.rs).

[One stream](../../benchmarks/evidence/k48-rebalance.json) and [transfer at limit of 16 threads](../../benchmarks/evidence/k48-move.json) provided identical data positions. After the first half committed/high are equal to 4/6, at allocation split it is 4/8, after recovery and after stop it is 8/8. In each report two different transfer IDs and SHA-256 file hashes are present. The second owner of the same directory and launch without journal resulted in error code 1. This is a check of revocation for one owner; horizontal processing by independent receivers within the same group does not apply here.

Reproduction on smokec — `python -B benchmarks/runner/rebalance.py`.

After review, reassignment via assign is replaced with seek within the obtained set of sections. Results of seek are verified for each section, and the assignment loss flag is checked before and after the operation. [Replay on dfb3b689](../../benchmarks/evidence/k48-finalreb.json) confirmed the sequence 4/6 → 4/8 → 8/8. The test lost_assignment_during_recovery_leaves_ready_retryable models assignment loss after preparation, before OUTPUT_INTENT grant delivery. [Results](../../benchmarks/evidence/k48f-checks.json). Already issued grants are finalized under exclusive journal lock. There is no single atomic action between Kafka and the filesystem.

[Shutdown while disconnected on the same build](../../benchmarks/evidence/k48-stop.json) took 10.238 s against a 30 s limit. Before restart, committed was 0 with high=12. After reopening, committed=12 and pending=outbox=0. The duration comes from stopped.elapsed_s and the limit from stopped.deadline_s.

## TCP drop before offset commit

[Scenario](../../benchmarks/runner/coordinator_recovery.py) creates a separate route on the active smokec test environment. One receiver, one working stream for a precise moment of failure. Each of the three files is 1 MiB in size, four Kafka records per file. Only connections from the test receiver go through the local TCP proxy. TLS is preserved. The host independently reads the group offset and end offset.

After delivering the first two files, the test blocks writing the second log line, terminates connections, allows continuation, and publishes the third file. In SIGTERM scenarios, the test retrieves the first two files upon termination. The new process opens the previous journal without re-initiating `init`. A redelivery would be detected by files in exchange or by an additional log line.

| Measurement | To | After, copy | After, move |
|---|---:|---:|---:|
| Data | [Original build](../../benchmarks/evidence/k47-before.json) | [After fixing](../../benchmarks/evidence/k47-offline.json) | [After final review](../../benchmarks/evidence/k47-move.json) |
| From SIGTERM to exit, with | Interrupted after 30.004 | 10.587 | 10.439 |
| Return code | −9 | 0 | 0 |
| Group offset at stop / end of partition | 0 / 12 | 0 / 12 | 0 / 12 |
| To the third verified file after network return, s | — | 2.441 | 1.388 |
| Position after recovery / end of partition | — | 12 / 12 | 12 / 12 |

In two successful runs all three SHA-256 hashes coincided, and in exchange only `progress.enc` remained. With move delivery, the pending and outbox logs were preserved with `pending=0`, `outbox=0`. Each column contains one run. This is a recovery check; the time difference between copy and transfer does not provide an assessment of mode speeds.

[Non-stop process experience](../../benchmarks/evidence/k47-live.json) interrupted the connection for 15.040 s. PID remained, and after reconnection, the third file was received in 3.594 s, reaching position 12. In [independent simulator test](../../benchmarks/evidence/k47-mock.log), one NotCoordinator response was recorded on write and five on read. Positions 4 and 8 were confirmed. Coordinator switch in a multi-broker cluster was not verified.

## What was fixed

* [Coordinator](../../crates/franzfer-agent/src/kafka/coordinator.rs) sets 10 seconds for `session.timeout.ms`. In [librdkafka 2.16](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_cgrp.c#L4209-L4244) this parameter limits the waiting for deferred fixation in the coordinator queue. Synchronous commit is preserved. There is no universal limit for the entire shutdown.
* After a Kafka error during [session cycle](../../crates/franzfer-agent/src/main.rs) fixation, receipts remain in a stable outbox and no additional retry is initiated. Deferred read error takes priority. Only upon normal `run` shutdown with SQLite FULL is a successful transition to `ConsumerCommit(WaitingForCoordinator)` permitted. The journal does not receive a false confirmation. Event [commit_unconfirmed_on_stop](../observability.md) indicates subsequent reconciliation.
* [The partition position](../../crates/franzfer-agent/src/kafka.rs) now stores a single ID of an open multi-part publication instead of a table. For one sender this follows from [KFTP/1](../../protocol/README.md#file-transfer-through-kafka). Only the corresponding End can close it. A conflicting S3 Claim is rejected before download. The first retry of [init in offsets mode](../state-backends.md) verifies the plan and only appends missing positions.
* If after a failure the prepared file already occupies the entire quota, [receiver](../../crates/franzfer-agent/src/receive.rs) may re-use it after [fragment, coverage, size, and SHA-256 verification](../../crates/franzfer-agent/src/assembly.rs). The existing file is opened only for reading. For S3, space must be reserved for GET of a specific version.
* [Sender](../../crates/franzfer-agent/src/send.rs) no longer hashes the same buffer Inline consecutively. [Encoder](../../crates/franzfer-wire/src/lib.rs) still verifies SHA-256 before delivery. [Kafka settings](../kafka-options.md) account for the key and auxiliary fields to increase write budget.

## Checks and restrictions

[The Clippy and Cargo summary](../../benchmarks/evidence/k47-checks.json) contains test results in two profiles. Without additional features, 156 passed on Windows and 157 on Linux, with 11 failures each. With all features enabled, 175 and 176 passed respectively, with 19 failures each. Partial fixation during the first init is modeled by unit tests. A separate case of real OffsetCommit interruption during initialization is needed.

Commands for the prepared test environment after building Linux release in `/build/release/franzfer` from the project root

```sh
python benchmarks/runner/coordinator_recovery.py --outage 15
python benchmarks/runner/coordinator_recovery.py --stop-offline --outage 12
python benchmarks/runner/coordinator_recovery.py --stop-offline --move --outage 12
```

[Comparison of time, CPU, and memory](../../benchmarks/k47-review.md) is extracted separately. Remaining checks include physical volume loss, rollback during slow disk write, and prolonged unavailability of several brokers.
