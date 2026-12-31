# Franzfer · two confirmations of group delivery

The experiment measures the delay of two consecutive journal operations on the receiver. In [program](src/main.rs) a [real Journal](../../crates/franzfer-state/src/inbox.rs) and three narrow prototypes are used. The load is synthetic, metadata are stored in the database. Content of files, Kafka, S3, directory synchronization, name installation, and the receiving application acknowledgments are absent here. These numbers cannot be converted to archive transfer speed.

## Conditions

One writer, a new base for each dimension, 128 different transmissions to one receiver. Each record describes a file of 1 MiB with a synthetic name and digest. A group contains 16 or 32 transmissions. For each group, two operations are performed in order.

1. `ready_with_intent_batch` checks for the absence of an already registered delivery, saves the intention to issue with a destination path, and creates a READY event with number 1. Until return from the call, the entire group must be committed.
2. `mark_delivered_batch` matches the previous stage and owner, stores DELIVERED and creates an event with number 2. A further group commit is required. It is assumed that delivery between these calls has succeeded. File operations in the experiment are skipped.

One point contains 128 final states, 256 events, and 2 × 128 / fixation group size. This is 16 fixations for groups of 16 and 8 for groups of 32. Four rounds × two sizes × four engines give 32 points. Engine order cyclically shifts, group sizes are swapped. Round order is specified in CSV.

## Comparison boundaries

* **SQLite** uses a [journal stream](../../crates/franzfer-state/src/writer.rs), actual SQL queries, indexes, constraints, migrations, and WAL FULL settings. The mode and number of explicit commit calls are verified. The timer includes argument cloning for transmission to the writer, queue-based exchange, and waiting for a response. In the first transaction, SQL first inserts READY, then changes it to OUTPUT_INTENT.
* **redb** preserves state and event in two tables within one transaction with [Durability::Immediate](https://docs.rs/redb/latest/redb/enum.Durability.html). **Fjall** uses two key ranges and one atomic package with [PersistMode::SyncAll](https://docs.rs/fjall/latest/fjall/enum.PersistMode.html). In Fjall, current state verification occurs before package application. Correctness of such verification here depends on a single owner and key uniqueness within the group.
* **Valkey** runs within the same container via a local Unix socket with AOF and `appendfsync always`. Container limits apply to both the test program and the server. Local command exchange is also measured. Separate testing was performed for [in-memory operation and independent command pipeline](../valkey-modes.md).
* [Key model](src/kv.rs) uses the route, sender, transmission identifier, and receiver. The event key includes the number. The data stores publication, manifest parameters, path, stage, and number. Events obtain UUIDs in the same way as in Journal. Serialization enters the timer. Prototypes immediately record the final state of the first transaction and do not implement SQL indexes, the entire conflict spectrum, sequential outbox reading, retry deliveries, cleanup, and migrations. The result compares the cost of implementing a specific successful path. It does not prove storage interchangeability.

Outside of the timer, base and schema creation, input metadata preparation, closure, and post-reopen verification are performed. For SQLite, all DELIVERED deliveries are read in arrival order, along with all outbox events, verifying event order, identifier uniqueness, and receipt data uniqueness. For KV, final states and two receipts per expected key are read, values are compared, and event identifier uniqueness is verified. Reopening does not replace verification in the case of power loss, disk full conditions, or concurrent writes.

## Measurements

[Medians, stages, and pairwise comparisons](../evidence/journal-flow.md) · [CSV](../evidence/journal-flow.csv) · [Calculation](report.py)

Across four rounds Valkey with AOF always won 3 pairs against SQLite at each batch size. With 16 files the median paired change was −30.33%. With 32 files it was −27.88%. In the fourth round with batches of 32, Valkey took 158.293 ms against SQLite’s 94.516 ms. At the same batch size Fjall won all 4 rounds with a paired median of −23.43%. Both warrant further evaluation. For a single local owner Fjall needs no separate service. This test excludes TCP, TLS and remote server costs for Valkey. Testing after SIGKILL does not simulate power loss.

This is not an acceleration of the entire transfer. First, SQL limits and equivalent KV logic checks are needed during retries, missing acknowledgment responses, delivery failures, concurrent handlers, and long-term history storage. In testing with 1000 × 1 MiB, all real Franzfer clients used SQLite.

The formula for change is 100 × (median of ratios of engine time to SQLite time per round and group size − 1). To verify saved results, run `python -X utf8 -B benchmarks/journal-flow/report.py`.

## Historical scope

The [original probe](src/valkey.rs) launched, killed and restarted a disposable Valkey child process in the benchmark container. The saved results reflect those shared resource limits. For a fresh end-to-end comparison use [external Valkey](../runner/README.md#external-valkey) with independent server counters. The report command above requires no server.

For each point `intent_ns` and `delivered_ns` are equal to the sums of the call times for the corresponding operation across all groups. `elapsed_ns` equals the sum of these two consecutive intervals. The line is output after data validation. Time in milliseconds equals `elapsed_ns / 1 000 000`. Comparison should be made separately for each group size, matching engines within one round. For four rounds, the median equals the average of the two middle values in the sorted list.
