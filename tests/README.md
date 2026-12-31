# Franzfer acceptance tests

[Overview of the project](../README.md) · [KFTP/1](../protocol/README.md) · [Recovery](../docs/recovery.md) · [Benchmarking](../benchmarks/README.md)

[Actual checks](../docs/validation/build.md) · [Recurring scenarios without test environment restart](../benchmarks/runner/README.md). Below is the full acceptance matrix.

The independent observer stores expected IDs, lengths, SHA-256 values, and recipient compositions. It records the time of first appearance and the number of deliveries, opens the file immediately after the final name or marker appears, and verifies the bytes. This enables detection of premature delivery even in cases of successful agent acknowledgment.

## Scenario matrix

| Verification | Impact | Requirement |
|---|---|---|
| W1 | Zero and one byte, Inline and chunk boundaries at −1, 0 and +1 bytes, files larger than 4 GiB | All bytes and sizes match. No offset truncation. |
| W2 | Unknown base version of KFTP, repeated body field, overflow during offset calculation, foreign key, too long fields, truncated Protobuf | Controlled failure before file creation from external data |
| W3 | End before all parts, skip the middle, duplicates and index conflicts, modified hash | No delivery check. Identical repetition is allowed, conflict is isolated |
| W4 | Two independent implementations decode identical messages, fields are swapped | The values match; different allowable serializations do not change identity |
| F1 | Two identical names and different IDs, one ID with another manifest, reserved names, links | No mixing and overwriting, conflict is visible |
| F2 | Source recording pause, volume switching, file disappearance or occupation | No capture without readiness. An unverified copy does not delete the original. |
| F3 | Hard stop before and after each transition from the recovery table | The state is restored from the journal or is registered as UNCERTAIN. No hidden loss |
| K1 | Several sections, owner change between parts, repetition after commit timeout, topic expansion | Key and saved partition are stable, commit does not pass open transmission |
| K2 | Slow group, disk exhaustion, original lost, retention expiry | The working group progresses when resources are available, errors are logged, and gaps are not masked earliest/latest |
| S1 | Lost PUT or Complete response, unfinished multipart, 409/412, repeated Claim | A verified version is used without overwrite. No unrecorded transport change. |
| S2 | A newer version with the same key, 403/404, GET drop, incorrect length | Only the specified version with a correct hash or an explicit rejection is obtained |
| S3 | Garbage collector runs simultaneously with replay, mandatory recipient has not yet confirmed | The version under retention is not deleted. After closure, only the authorized version is deleted. |
| A1 | Loss, duplication, incorrect binding and reordering of receipt | The stage is not rolled back, foreign events are not taken into account, a conflict is detected |
| A2 | Repeat to one group after successful import of another | A successful receiver does not receive a re-import. An undefined result requires verification |
| OS | Service stop, Pod restart with and without volume, two directory owners | Only the verified owner releases files; without a journal, after volume loss, automatic release is blocked |

## Acceptance criteria

Franzfer requires zero corrupted outputs, zero unexplained drops, and zero automatic retransmissions upon unchanged logical ID and preserved journal. Quarantine is expected only in explicitly defined negative scenarios.

Additionally generate random sequences of retries and restarts. Preserve the initial generator value, reproducible sequence of actions, Kafka offsets, state transitions, and independent list of outputs.
