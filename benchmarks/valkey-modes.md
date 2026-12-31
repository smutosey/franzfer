# Franzfer · what gain does Valkey provide in memory and with the journal

[Program](runner/valkey_modes.py) · [Medians, ranges, and round-by-round comparison](evidence/valkey-modes.md) · [Readings in nanoseconds](evidence/valkey-modes.jsonl)

**Conclusion.** Valkey in memory was fast. A group of 32 logical entries took 0.504 ms to process versus 21.414 ms with disk confirmation. The median ratio is 21413952.5 / 504385 ≈ 42.46. After stopping the process without disk saving, all 256 values disappeared. Both values for each of the 128 entries were preserved in Valkey with AOF and in SQLite during each test.

## When is a request conveyor useful

In [the first check](journal-choice.md) Valkey already grouped keys into one MSETNX command. However, the client expected a response for each command. Here two methods of sending 32 logical records in one exchange are tested.

* **One command.** [MSETNX](https://valkey.io/commands/msetnx/) atomically adds values to all records if none of the corresponding keys exist. A conflict on any one key will reject the entire group.
* **Pipeline of independent commands.** A separate MSETNX with state and event value for each transmission. Send 32 commands consecutively, then read all 32 results. Each pair is atomic individually. There is no atomicity across the group. [Valkey documentation on pipelining](https://valkey.io/topics/pipelining/) describes savings in exchanges and system calls. In [AOF always](https://valkey.io/topics/persistence/) mode, the server may batch synchronize multiple commands until responses are sent. The exact number of fsync system calls here was not measured.

Medians for 128 logical records in milliseconds. Headers indicate the number of records before the next acknowledgment or set of responses. A dash denotes absence of individual experience.

| Engine and mode | 1 | 32 | 64 |
|---|---:|---:|---:|
| SQLite WAL FULL, one transaction | 1065.474 | 21.755 | 10.218 |
| Valkey AOF always, one command | 962.274 | 21.414 | 13.931 |
| Valkey AOF always, conveyor | — | 25.768 | 24.951 |
| Valkey RAM, one command | 9.168 | 0.504 | — |
| Valkey RAM, conveyor | — | 0.521 | — |

With individual acknowledgments, Valkey AOF beat SQLite in 6 of 8 pairs, with a median time change of −11.59%. A pipeline of 32 independent commands reduced elapsed time by 97.03% relative to sequential Valkey commands in paired comparisons and won all 8 rounds. One command for 32 records yielded −97.14% on the same basis. The pipeline and the single command for 32 records each beat a SQLite transaction of 32 records in only 4 of 8 rounds. This workload shows no consistent advantage over SQLite group commit. Increasing pipeline depth from 32 to 64 commands produced little change in the median.

**Propose for Franzfer: Test the pipeline between independent stages of one stage if they must have separate results in case of conflicts.** Wait for confirmation before file delivery or removal. In case of connection loss after writing, verify the saved result by transmission identifier. Do not merge dependent operations if the second is allowed only after confirmation of the first. Delivery requires [state transition check and event recording](../crates/franzfer-state/src/inbox.rs). A single MSETNX insertion is insufficient for this. Memory without AOF is suitable for recoverable index when an independent confirmed source is available.

## What is exactly being measured

* The program runs in an isolated container without network and external ports, using a local Unix socket with one client. The total limit for the entire test together with Valkey as per [the first line of the report](evidence/valkey-modes.jsonl) — 2 CPU (200000 / 100000), 1 GiB (1 073 741 824 bytes), swap 0. Python 3.11.2, Valkey 8.1.3, SQLite 3.40.1 from the image. This is a direct comparison between two engines via Python. [The Rust test for four engines](storage-research.md) uses a different version of SQLite and a different key representation, so the absolute times of the two series cannot be combined into a single ranking.
* Each new directory in the Docker local volume has 128 unique 8-byte identifiers. Each has 256 bytes of state and 128 bytes of events. SQLite stores values in two tables WITHOUT ROWID, Valkey uses two prefixes of one byte length. The result of record validation in the full series is 128 × 2 = 256 values per point.
* Eight rounds with cyclic shifting of eight modes with preservation. Each mode occupies each position once. At the end of each round, three RAM diagnostic modes in fixed order. Total 64 points with preservation and 24 without. The values in the time column — median of eight elapsed_ns values divided by 10⁶. For comparison, within one round we use 100 × (median of ratios of variant time to control time − 1). The median pairwise ratios and the ratio of medians answer different questions and may differ.
* sql — SQLite with [WAL and synchronous=FULL](https://sqlite.org/pragma.html#pragma_synchronous). aof and pipe — Valkey with appendonly yes, appendfsync always. ram and ramPipe — Valkey with disabled AOF and snapshots. Background logging is disabled in all Valkey modes. Time for preparing Valkey commands, creating SQLite schema, starting, stopping, restoring, and checking values is excluded. Socket communication and response verification are enabled, as are Python calls during SQLite execution.
* After receiving the last confirmation, the SQLite writer process with an open connection or the Valkey process is terminated via SIGKILL. Data is verified after opening SQLite or after launching a new Valkey process on the same directory. In RAM variants, values are additionally checked before termination, and key absence is verified afterward. This test does not confirm data integrity upon power loss and does not verify failures during partially sent packets.
* Inserts were measured in a fresh database. State rewrites, duplicates, deletions, long history accumulation, TLS-enabled network Valkey, replication, competing writers, and full file transfers were not tested. Transferring percentages to transfer duration is not feasible.

## Verify the saved report

The [historical probe](runner/valkey_modes.py) shared a container and resource limits with a disposable Valkey process. New transfer benchmarks use [external Valkey](runner/README.md#external-valkey). Recalculate the original series from the repository root without a running server.

```powershell
python -X utf8 -B benchmarks/runner/valkey_modes.py --report
```
