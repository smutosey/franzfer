# SQLite, Valkey, and sequential journal

## Recommendation

Leave SQLite in Franzfer's main path and reduce the number of consecutive checkpoints. Local Valkey showed an advantage during individual inserts. This advantage disappeared after grouping. On the [Kafka receiver](stages.md) the journal occupies approximately 36% of the interval. The remaining work remains even with another database. This conclusion applies to the tested setup.

## Experiment conditions

[Program](runner/journal_compare.py) in a separate container without network. Fresh directory on a local Docker volume for each point. Same 64 pairs, key 16 bytes and value 256 bytes. Six rounds, six combinations, cyclic shift of order. Time for preparation, base creation, server startup, and re-reading is excluded. All values are verified. [Original measurements](evidence/journal-test.json). The median of six values is equal to half the sum of the third and fourth in the sorted sequence, divided by 10⁶ to convert nanoseconds to milliseconds.

| Storage | 64 separate confirmations, ms | 8 confirmations of 8 records, ms |
|---|---:|---:|
| SQLite 3.40.1, WAL, FULL | 634.78 | 91.25 |
| Valkey 8.1.3, AOF, always | 386.71 | 130.83 |
| Sequential file, fsync | 768.31 | 92.35 |

Valkey is faster than SQLite with 64 separate confirmations in 5 out of 6 rounds. Grouping by 8 is faster in SQLite in 6 out of 6 runs. For SQLite itself the ratio 634.78 / 91.25 ≈ 6.96. Dispersion is great. For example, for individual operations Valkey batch time ranges from 282.83 to 1550.80 ms. Transferring these relationships to the entire service is not possible.

* SQLite through Python performs INSERT with a primary key and one commit per group. After closing the connection, re-opening is checked. In Franzfer, [rusqlite with bundled SQLite](../crates/franzfer-state/Cargo.toml) is used. Separate measurements were made for [real journal operations](performance.md).
* Valkey accepts one [MSETNX](https://valkey.io/commands/msetnx/) per group over a Unix socket. A response is expected until the next group. After the last response, the process is forcibly terminated and restarted with the same AOF. The test does not include network RTT, TLS, replication, transition checks, or indexes. User files were not provided to the server. Power loss was not modeled.
* The file receives one block record and fsync on the group followed by reading. There is no unique index, atomic update of related entities, broken tail recovery, or compaction. A standalone implementation of these functions will add overhead.

## What is required for replacement

The receiver [inbox and outbox](../crates/franzfer-state/src/inbox.rs) is linked to a verified file, permission to issue, delivery fact, and receipt. If the receiving application has already taken the file, the absence of the file does not prove it can be issued again. Kafka offset indicates up to which position reading can continue. It does not confirm external delivery. In case of journal loss, a safe solution for an undefined result requires verification with the receiver.

* Mode [SQLite WAL with synchronous=NORMAL](https://www.sqlite.org/pragma.html#pragma_synchronous) may lose a confirmed transaction in case of an OS or power failure. Similarly, [Valkey AOF everysec](https://valkey.io/topics/persistence/) allows a loss window. Therefore, FULL and always were used in the test. Guarantees also depend on how the volume handles synchronization requests.
* Atomic owner and version checks are required before data modification in general Valkey. [Valkey Transactions](https://valkey.io/topics/transactions/) do not provide rollback on error from a single command. [Asynchronous replication](https://valkey.io/topics/replication/) requires checking the consequences of switching to a lagging replica. Local files on another node will not appear automatically.
* If needed, I would first check Valkey as a recoverable receipt projection for search and monitoring. Projection unavailability should not block local delivery. Local delivery proof exclusion can be discussed for a separate mode with idempotent import by transfer_id and available verification in the final system.

## Historical scope

The [original probe](runner/journal_compare.py) launched and killed a private child process in the same container. The measurements above belong to that setup. New end-to-end comparisons use [external Valkey](runner/README.md#external-valkey) with independent resource limits.
