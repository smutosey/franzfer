# Franzfer state store and price of confirmed record

**Recommendation after stage two: For the batch receiver, continue testing Fjall and Valkey on the full set of operations.** Keep SQLite WAL FULL as the primary journal in Franzfer. In [client-proximate experience](journal-flow/README.md) at group size 32, Fjall won 4 out of 4, Valkey with AOF always — 3 out of 4. For single confirmations, redb is of interest. Switching to another engine within the client has not been performed. [Valkey experiment](valkey-modes.md) separately tests memory, pipeline, and AOF recovery.

In [Kafka measurements at 1000 × 1 MiB](evidence/scaling.md) the total duration of explicit sender transactions per quota was less than 0.12 s. A COMMIT call took between 38 and 42 s in total. This refines the optimization priorities. Besides engine selection, the number of individual fixes must be reduced without weakening recovery boundaries.

## Four engines with synchronous fixation

[Calculations and dispersion](evidence/storage-extended.md) · [All measurements](evidence/storage-extended.csv) · [Data validation and recalculation](storage/report.py) · [Program](storage/src/main.rs) · [Dependency versions](storage/Cargo.lock)

The new experiment was run separately from client measurements. Eight rounds × four group sizes × four engines = 128 measurements. For each group size, engine order cycled cyclically in the first four rounds and reversed in the remaining rounds with different starting positions. Each engine was first twice, second twice, third twice, and fourth twice. The order of group sizes also changed. Comparisons within a single round reduce the impact of long workload changes, but do not eliminate short-term disk delays.

One author adds 128 different 8-byte keys to two tables or key spaces. Each key requires 256 bytes of state and 128 bytes of event. One fixation covers all changes in both data sets. In SQLite, the key is integer-valued, its physical size may differ. Databases are created on a Linux temporary volume. Creation, closure, reopening, and verification of all values occur outside of any timer. Settings are fixed in [code](storage/src/main.rs).

* SQLite 3.55.0 via rusqlite 0.44.0, [WAL with synchronous=FULL](https://sqlite.org/pragma.html#pragma_synchronous), cached queries.
* [redb 5.0.1](https://github.com/cberner/redb) on Rust, B+ trees with copying on write. The project claims format stability. [Immediate](https://docs.rs/redb/latest/redb/enum.Durability.html) mode.
* LMDB via [heed 0.23.1](https://github.com/meilisearch/heed), mapping 32 MiB, native transaction without [weak synchronization flags](https://docs.rs/heed/latest/heed/struct.EnvFlags.html).
* [Fjall 3.1.13](https://github.com/fjall-rs/fjall) on Rust. Atomic package with [SyncAll](https://docs.rs/fjall/latest/fjall/enum.PersistMode.html), dependencies without standard library. In microtest unique keys are known. Additional logic is required for production updates with current state verification.

Time in ms = median of eight elapsed_ns / 10⁶. Number of fixes = 128 / group size. In the detailed report, the change is computed separately as 100 × (median of eight ratios of candidate time to SQLite time in the same round − 1). The indicator may have a different sign from the median difference. Wins include only rounds with shorter time. Two experiments with different start orders and different background load are not combined.

| Keys in a group | Fixation | SQLite, ms | redb, ms | LMDB, ms | Fjall, ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 128 | 1261.74 | 1013.15 | 1931.54 | 1859.34 |
| 16 | 8 | 52.94 | 56.33 | 78.75 | 58.86 |
| 32 | 4 | 30.71 | 40.26 | 29.29 | 39.39 |
| 64 | 2 | 15.28 | 20.21 | 22.25 | 22.33 |

**Single confirmations.** redb won against SQLite 6 out of 8 pairs. Pairwise median change: −36.48%. Excluding one round, median range is from −37.85% to −35.11%. With 16 keys it won only one round, with 32 and 64 keys it won three rounds each.

**Group of 32.** By median across all LMDB measurements, it saved 1.42 ms on 128 keys (30.71 − 29.29). Within a single round comparison, LMDB won only 2 out of 8 pairs. Fjall shows the opposite. In [paired measurements](evidence/storage-extended.md), it won 5 out of 8, median change −3.74%. If one round is sequentially removed, the median ranges from −5.26% to −2.21%. However, losses reached +77.48%, +85.01%, and +158.48%. This explains the interest in Fjall and the risk of switching on a single metric. Assuming it will accelerate file transfer by 3.74% has no basis.

**Groups of 16 and 64.** SQLite has the lowest median; each competitor lost most pairs to it. On these data, the primary experiment—combining fixes from independent files within a stage while measuring delays. On [1000 × 10 KiB](evidence/matched.md) increase in groups, the Kafka median total time dropped from 8.332 to 6.422 s, i.e., approximately a 22.9% reduction relative to the median. This change results from adjusting several settings together. Increasing groups raises the number of files to verify during a failure between intent and actual delivery.

Limitations are significant. In terms of measurement, there is no deletion or long-term accumulation of history, real foreign keys and indexes, duplicate checks, read-before-modify operations, receipt conflict detection, or post-power-failure comparison. A normal restart verifies stored values but does not prove stability during a failure. Microtesting does not measure file transfer times and does not determine how often single checkpoints are needed in a specific route.

Reproduction from PowerShell with a populated dependency cache. The temporary volume is deleted upon container termination. To recalculate the saved series, just run the second command.

```powershell
docker run --rm --network none -v "${PWD}/benchmarks/storage:/work:ro" -v franzfer-registry:/usr/local/cargo/registry -v /scratch -e TMPDIR=/scratch -e CARGO_TARGET_DIR=/scratch/build franzfer-dev:local cargo run --release --locked --offline -- --extended
python -X utf8 -B benchmarks/storage/report.py
```

## Pre-comparison of redb and SQLite

[Program](storage/src/main.rs) · [Fixed Dependencies](storage/Cargo.lock) · [All 48 Metrics](evidence/storage-probe.csv)

Each run has 128 unique keys. For each key, two tables were updated in one transaction, 256 bytes of state and 128 bytes of event. SQLite 3.55.0 via rusqlite 0.44.0, WAL FULL, prepared statements. redb 5.0.1 with Durability::Immediate. The database is created anew on a temporary Linux volume each time. Table creation, closure, and verification of all values upon reopening are excluded from the timer. The engine order alternates, and group sizes change cyclically. The median of six elapsed_ns values, divided by 10⁶, gives milliseconds per entire set.

| Keys in transaction | Fixation | SQLite, ms | redb, ms |
|---:|---:|---:|---:|
| 1 | 128 | 3542.73 | 1726.66 |
| 16 | 8 | 124.10 | 171.54 |
| 32 | 4 | 92.00 | 97.59 |
| 64 | 2 | 32.32 | 33.22 |

The spread is significant, especially on individual fixes. At this moment, the test environment was still waiting for a timeout from an incomplete JVM run. This is a microtest without Kafka, S3, full indexes, conflicts, duplicates, or failure recovery. The time to close the connection and the associated checkpoint also does not count in the final result. The difference of 32.32 versus 33.22 ms does not prove superiority of one engine. The data does not provide grounds to change SQLite in the current batch path.

Play command from project root in PowerShell with filled dependency cache.

```powershell
docker run --rm --network none -v "${PWD}/benchmarks/storage:/work:ro" -v franzfer-registry:/usr/local/cargo/registry -v /scratch -e TMPDIR=/scratch -e CARGO_TARGET_DIR=/scratch/build franzfer-dev:local cargo run --release --locked --offline
```

## Measurements

Each line — one build run 79c112cc. Time in seconds obtained by dividing elapsed_ns, timings.gateway.journal[1], timings.archive.journal[1], timings.archive.directory_sync[1] by 10⁹. Total time refers to file observation; cumulative process timers continue until receipt confirmation checks. Intervals overlap. Columns cannot be summed or subtracted from total time.

| 1000 files, one receiver | Check all files | Sender journal | Receiver journal | Receiver directories |
|---|---:|---:|---:|---:|
| [Kafka, 10 KiB, FULL](evidence/window-B-small-1k.json) | 24.192 | 13.348 | 10.321 | 6.829 |
| [Kafka, 10 KiB, process_durability](evidence/volatile-B-small-1k.json) | 1.681 | 0.715 | 0.638 | 0.000 |
| [S3, 10 KiB, FULL](evidence/window-C-small-1k.json) | 40.072 | 13.276 | 14.915 | 12.287 |
| [Kafka, 1 MiB, FULL](evidence/window-B-many.json) | 102.282 | 59.874 | 22.481 | 13.719 |
| [S3, 1 MiB, FULL](evidence/window-C-many.json) | 178.388 | 38.135 | 45.319 | 39.506 |

In [in reduced mode](../crates/franzfer-agent/src/main.rs), [SQLite mode](../crates/franzfer-state/src/writer.rs) and [file system synchronization](../crates/franzfer-agent/src/fs.rs) change simultaneously. SQLite remains in both cases. The ratio 24.192 / 1.681 ≈ 14.39 shows a gap between the two modes entirely. The gain from replacing one database while maintaining synchronization is not measured. [Breakdown of stages after grouping](grouped.md) and [previous profiles](costs.md).

In [micro-test](journal-choice.md) with 64 key-value pairs, the median time for six rounds of individual confirmations was 634.78 ms for SQLite and 386.71 ms for Valkey. With eight groups of eight records, the times were 91.25 ms and 130.83 ms respectively. [Comparison program](runner/journal_compare.py) used Python SQLite 3.40.1 and local Valkey 8.1.3 with AOF always via Unix socket. These are separate INSERT and MSETNX operations without full logic [Journal](../crates/franzfer-state/src). The coefficients cannot be transferred to the entire service. [Primary data](evidence/journal-test.json).

## The replacement is obliged to ensure the following:

* [Sender](../crates/franzfer-state/src/transfers.rs) binds the intent to capture, immutable plan, and S3 version with a transfer identifier. After an ambiguous response, the previously saved state must be recovered.
* [Receiver](../crates/franzfer-state/src/inbox.rs) atomically modifies the state and adds the corresponding event to outbox. [Receipt registration](../crates/franzfer-state/src/receipts.rs) checks repetition identity, order, and contradictions. [Positions](../crates/franzfer-state/src/positions.rs) rejects the outdated generation and prohibits confirming the position beyond the safe boundary.
* [Grouped publishing of publish_wave](../crates/franzfer-agent/src/receive.rs) preserves intentions in a single transaction, assigns names sequentially, synchronizes directories, and then confirms the group. If the process is interrupted between name assignments, reconciliations may require all group intentions, including files not yet delivered. The group must be limited by an acceptable volume of manual reconciliation. This protocol property will be preserved upon base change.
* File installation and downstream pickup happen outside the journal transaction. Without an independent pickup confirmation, the absence of the file after restart does not remove uncertainty. See details about [failures between operations](offsets.md).

## SQLite in the current architecture

1. **One record owner.** [Journal](../crates/franzfer-state/src/writer.rs) launches one stream with one connection and a limited queue of 64 tasks. [SQLite WAL](https://sqlite.org/wal.html) allows concurrent read and write, but only one writer. Adding write connections does not guarantee concurrent commits. For Kubernetes, check the actual filesystem volume. SQLite disables WAL on network file systems.
2. **Acknowledgement mode.** When [synchronous=FULL](https://sqlite.org/pragma.html#pragma_synchronous), the engine synchronizes WAL after each transaction. NORMAL may lose an acknowledged transaction in case of OS failure or power loss. EXTRA does not strengthen FULL in WAL. In Franzfer, such rollback may remove proof of already executed delivery. Protection also depends on device synchronization query execution.
3. **Combine operations within one confirmation boundary.** [packet methods](../crates/franzfer-state/src/inbox.rs) is already in place for intentions and results. For other operations, first count transactions on the file and verify that the entire group can be retried after rollback. Do not combine intention and actual delivery confirmation across an external action boundary. Do not hold a transaction during a network request.
4. **Measure checkpoint thresholds.** According to [WAL documentation](https://sqlite.org/wal.html), the default automatic checkpoint threshold is 1000 pages, and it can be performed by the commit stream. This may be a rare source of slow checkpoints. The actual impact on Franzfer is not established. Measure page_size, wal_autocheckpoint, and WAL size, delay distributions, queue volume, and read durations. When peaks coincide, inspect the dedicated stream with its connection and [wal_checkpoint(PASSIVE)](https://sqlite.org/pragma.html#pragma_wal_checkpoint), observe the number of processed and remaining pages. This call performs work and alters the measurable state. Do not disable automatic checkpoints without monitoring WAL growth and recovery in case of background stream failure.
5. **Check the version.** [Franzfer code](../crates/franzfer-state/src/writer.rs) requires SQLite 3.51.3 or higher. [SQLite describes a WAL reset error](https://sqlite.org/wal.html) during concurrent writing and checkpointing with multiple connections. The fix is included in 3.51.3 and some earlier releases. Before experimenting with background connections, preserve the current check and record the actual version of the linked library.

## Candidates with the same requirement for confirmation

| Candidate | How to compare | What to check in Franzfer |
|---|---|---|
| **redb** | [Durability::Immediate](https://docs.rs/redb/latest/redb/enum.Durability.html) records the entry for return on commit. [begin_write](https://docs.rs/redb/latest/redb/struct.Database.html#method.begin_write) waits for writer release. | Verify with the existing single writer. Implement equivalent indexes by delivery, receiver, queue, and receipt in a single transaction. Compare restart time and size after removing old events. |
| **Fjall** | For [change group](https://docs.rs/fjall/latest/fjall/struct.OwnedWriteBatch.html) select [PersistMode::SyncAll](https://docs.rs/fjall/latest/fjall/enum.PersistMode.html). The [project](https://github.com/fjall-rs/fjall) supports atomic changes across multiple key spaces. | On check before writing, exclude the second writer or use a transaction. Check the costs of background merging, history deletion, and long journal recovery. |
| **LMDB** | [LMDB header](https://raw.githubusercontent.com/LMDB/lmdb/mdb.master/libraries/liblmdb/lmdb.h) describes the risk of losing the last commit at MDB_NOMETASYNC and more serious risks at MDB_NOSYNC. Use the standard synchronous mode without these flags and without MDB_MAPASYNC. | Verify display growth and MDB_MAP_FULL handling until external actions. Evaluate the entire cycle: reading → uniqueness check → writing → commit. |
| **libmdbx** | Use MDBX_SYNC_DURABLE. According to [the description of libmdbx modes](https://raw.githubusercontent.com/erthink/libmdbx/master/mdbx.h), MDBX_SAFE_NOSYNC allows loss of the most recent changes after an OS failure. | A standalone candidate with its own API and modes. Check build availability on target Windows and Linux, recovery, behavior during volume filling. LMDB flag equivalence is not assumed. |
| **RocksDB** | [WriteBatch](https://github.com/meta/rocksdb/wiki/Basic-Operations) for atomic set of updates, sync=true and WAL enabled. When there is a single owner, also serialize reading and checking before writing. | Check first in cases of long history and intensive deletion. Run a sufficiently long series to assess [slowing due to flush and compaction](https://github.com/meta/rocksdb/wiki/Write-Stalls), the volume of overhead records and temporary space consumption. |
| **Valkey** | For local comparison [AOF always](https://valkey.io/topics/persistence/). At everysec approximately one second of data may be lost. [WAITAOF](https://valkey.io/commands/waitaof/) is called after writing on the same connection, outside of MULTI. Check both response counters, including during timeout. | Measure separately the TLS network path, recovery of interrupted responses, and replica switching. [Replication](https://valkey.io/topics/replication/) with copy waiting does not provide strict consistency during switching. The local inbox remains on the node. The preferred first scenario is a recoverable acknowledgment index outside the mandatory delivery path. |

The documentation specifies modes and limitations. Compatibility of specific Rust wrappers with Windows services, cross-compilation, and offline distribution was not verified in this study.

## Proposed sequence of checks

1. Save the binary, metadata about the transaction, library versions, and synchronization parameters. Individually measure queue wait, SQL execution until commit, the commit itself, and checkpoints. Compute p50, p95, p99, and maximum values per operation type. Compare them with transaction duration, file sync metrics, and the number of files requiring verification.
2. To localize costs on a synthetic isolated setup, compare FULL and NORMAL with identical file synchronization enabled. The current process_durability alters both factors; for a pure experience, separate experimental tuning is required. Use NORMAL only for diagnostics. Then compare the two checkpoint configurations under FULL. Do not change multiple factors simultaneously.
3. Replay Journal operations with the same group sizes and states. Run [transition checks and fault boundaries](../crates/franzfer-state/tests/journal.rs), [sender interruption](../crates/franzfer-state/tests/send_crash.rs), [issue and uncertainty](../crates/franzfer-state/tests/crash.rs), receipt duplicates, name conflicts, and space exhaustion. For a separate database process, add network loss and no response after successful write. Power-off check separately on an isolated volume, independent of SIGKILL.
4. For candidates with the same guarantees, alternate control and experience on existing [profiles](runner/scenarios.py). Start with smoke and small-1k, then many. The recommended minimum for assessing spread is five pairs per transport-profile combination. Compute the median of pairwise changes as 100 × (candidate time / control time − 1) and display the range. Decide on replacement based on the full path with hashes, receipts, and recovery, including migration and reverse transition costs.
