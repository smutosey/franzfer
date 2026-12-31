# Kafka and S3 after switching to direct Valkey

[All runs, CPU, RSS, disk, network, and delays](native-many-results.md) · [Source counters](evidence/native-many.jsonl) · [Calculation method](runner/native_many.py)

23 runs were conducted. Three rounds were performed for JVM and five Kafka variants, one round for each of five S3 Claim Check variants. Within each round, the order of Kafka launches was changed. One test client pair ran concurrently.

## What to choose

**Recommendation for durable file transfer — Kafka with SQLite FULL and move on delivery.** Median time was 25.460 s versus 36.799 s with JVM. CPU time for two clients 10.820 versus 47.111 s. Time reduction calculated as 100 × (1 − 25.460 / 36.799) = 30.8%, CPU as 100 × (1 − 10.820 / 47.111) = 77.0%. When selecting, also consider [recovery test](offsets.md). This is not proof of equal reliability across all modes in case of node loss.

* **Fjall** showed 25.305 s. The gain over SQLite is 0.155 s, approximately 0.6%. All three Fjall results fell within the range 23.605–25.999 s. SQLite's range is wider, 24.247–38.248 s. In the first round, SQLite was slower than JVM. The median difference is insufficient to justify switching the primary journal.
* **Valkey AOF** showed 27.832 s. This is on 24.4% less time than JVM. It can be considered if an external log is needed. By median both local constant logs on this test environment turned out to be faster. Valkey AOF server consumption by median 0.365 CPU-usage for extended interval, separately from clients.
* **Offsets** showed 21.169 s, **Valkey RAM** — 22.030 s. The median difference is 0.861 s. The intervals overlap. If the consumer can eliminate duplicates, offsets are easier to operate. Valkey RAM retains history upon client restart as long as the server is running. [Mode limitations](../docs/state-backends.md) differ during failures and state loss.
* **S3 Claim Check** took between 47.772 and 64.158 s. In each case, 1,000 PUT and GET operations were performed within the measured interval. Average PUT time per run ranged from 460 to 636 ms, GET from 27 to 32 ms. This is client-side parallel operation time. For further S3 optimization, I would start with object uploads. The order of five S3 storage systems over a single run cannot be considered stable.

## Why a single digit of time is insufficient

All 20 Franzfer runs passed strict verification. In three runs JVM subsequent checks matched all 3 × 1 000 SHA-256 hashes, but during early reading the observer saw incomplete data for 52, 33, and 48 names per round. The number of short reads is 53 + 47 + 60 = 160. For all 160 cases, SHA-256 matches with the beginning of the corresponding reference of the same length were verified. The observer reads only the target directory. 6 + 2 + 5 = 13 repeated observations of already verified names do not prove redelivery. JVM runtime is preserved independently of the strict verification result. [Events and recalculation](runner/native_many.py) · [Observation rules](../tests/acceptance/observer.py).

With SQLite FULL, during identical 130 sync directory calls, the duration per round was 14.834 / 1.377 / 2.865 s. The sender's access time to the journal was 12.442 / 14.588 / 13.773 s. In the slowest round, the journal took less time than in the other two. Between the first and second round, total time decreased by 14.001 s, and sync directory time decreased by 13.457 s. This justifies separately profiling the filesystem. Timers may overlap, and it is not possible to attribute the entire difference to a single operation.

## How were they compared

* [Test environment](runner/matched.py) is the same for all runs. In Docker on Linux, a working smokec is used, with one sender and one receiver in separate containers, one Kafka partition. Receivers are allocated 2 CPU cores and 2 GiB with swap disabled. In [JVM settings](runner/legacy.py), the part size is specified as 666 531 bytes and the archive is present on each side. Xmx is set to 1 024 MiB. The JAR has been verified by SHA-256, instrumentation is disabled.
* [Profile Franzfer](../crates/franzfer-agent/src/settings.rs) standard. Delivery by move, additional archive on receiver disabled. Part size 512 KiB. Capture limit is 32 files and 16 MiB, meaning up to 16 files can be processed at once with this part size. S3 retrieval and upload use 16 workers each. Fetch 4,160 KiB, queue fill delay is 10 ms. All variants use one release binary with S3 support. JVM configuration has a different archive and part organization. The comparison reflects service performance under the specified configurations.
* [Repositories](../docs/state-backends.md) includes SQLite WAL FULL, Fjall SyncAll, Valkey AOF always, Valkey RAM, and offsets. For offsets, the standard in-memory history is maintained until shutdown; there is no persistent journal. Both Valkey instances are external and connected via Unix sockets. Duplication time and archive TTL for Valkey are set to 86 400 seconds. Test duration is insufficient to start cleanup on these routes. TTL validity is verified by [separately](../docs/validation/valkey.md).
* In [Kafka mode](runner/run.py) file data is transmitted in messages, in S3 Claim Check via Kafka a reference to an object arrives. [Auto-selection](../crates/franzfer-agent/src/config.rs) for files of the same length directs the entire set to one of these paths. There is no separate load with mixed sizes here.
* All runs use one [synthetic set](runner/scenarios.py) with seed 41. Before each run, input SHA-256 and the route are warmed up with one file outside of transfer counters. The set length is 1 000 × 1 048 576 = 1 048 576 000 bytes. SHA-256 manifest hashes match across all lines.
* [The observer](runner/legacy_observe.py) counts time from the start of the first publication in the sender's directory to the last of the initial successful checks of length and SHA-256 at the receiver. Time for preparation, run, warm-up, and the following 0.5 s of observation is excluded. [Strict criterion](../tests/acceptance/observer.py) additionally excludes mismatches, repeated observations, and read errors. For Franzfer [receipts](runner/matched_worker.py) of all 1001 transmissions with warm-up have been checked. Expectation of final receipts outside the specified time.
* [Resources](runner/client_usage.py) — sum of CPU of two containers over the observation interval and individual RSS process maxima. CPU of clients does not include broker, S3, Valkey server, and monitor. Valkey server snapshots are excluded separately. Host load, cache, and background operations vary. A difference of several percent cannot be considered guaranteed.
* After checks, the data topics created for testing with unique names and [exact versions of test S3 objects](evidence/native-many-cleanup.json) were removed. Services, shared volumes, and input set were retained for subsequent tests.

## How to reverify

Reassemble [tables](native-many-results.md) from saved data from the project root without running stands.

```sh
python -B benchmarks/runner/native_many.py
```

Startup commands for the prepared environment are described in [instruction](runner/README.md). Parameters for each run, SHA-256 hashes of binary files, cgroup limits, primary counters, route numbers, and observer exceptions are stored in [JSONL](evidence/native-many.jsonl).
