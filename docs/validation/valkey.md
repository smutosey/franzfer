# R8.10 · External Valkey without SQLite

In Valkey configuration [opening the journal](../../crates/franzfer-state/src/backend/mod.rs) returns [Valkey engine](../../crates/franzfer-state/src/remote/mod.rs) before establishing an SQLite connection. The client maintains in memory indexes, record sizes, timestamps, and data for the current operation. Records v1 are located on an external server. [Parameters, access rights, and deadlines](../state-backends.md).

## How were they verified

1. [Compatibility test](../../crates/franzfer-state/src/backend/compatibility.rs) generates data with the old codec, reads it with the new engine, confirms publication, and loads changes back with the old codec. It uses a test repository. A separate test simulates a loss of response during archiving. The next operation fails; there is no retry for deletions.
2. [Tests with AOF and RAM servers](../../crates/franzfer-state/tests/backends.rs) pass through public journal operations. They check for package re-opening, package rollback, delivery order, confirmation, S3 version binding, protection against stale owners, and identifier mismatch.
3. [The test history](../../crates/franzfer-state/tests/remote_history.rs) in a separate test binary performs operations in both Valkey modes. It checks positions before and after commit, record ages, unconfirmed receipts, archive policy changes, and subscriber counts. At the end, `sqlite3_memory_highwater(0)` returns the peak memory allocation of SQLite for the process without resetting the counter. In both cases, 0 B. [Test logs](../../benchmarks/evidence/vn-tests.log) also contain results of tests for real archive key expiry.
4. [Sidecar with Kafka](../../tests/acceptance/sidecar.py) checks file hashes, metrics, traces, archive, completion, and restarts. On each of the five ports before and after restart there is a Valkey route; no SQLite memory series is present. Metric checking complements the independent allocator measurement from point 3.

| Test | Publications | Deliveries | Archival copies | Retries after restart | Excluded from working set until restart |
|---|---:|---:|---:|---:|---:|
| [AOF](../../benchmarks/evidence/vn-aof.json) | 30 | 45 | 15 | 0 | 10 per each of 5 roles |
| [RAM](../../benchmarks/evidence/vn-ram.json) | 30 | 45 | 15 | 0 | 10 per each of 5 roles |

Senders received 15 files each. One has two subscribers, the other has one. A total of 15 × 2 + 15 = 45 deliveries is expected. For one subscriber, 15 individual archived copies were verified. Client processes only stopped. Server RAM loss during verification is not included.

## Memory on a small scenario

In each cell, the field `idle.anon_kib` and the number of threads `idle.threads` from JSON are provided. The control process and five worker processes are included, Kafka and the Valkey server are excluded.

| Mode | SQLite, KiB / streams | Direct access, KiB / streams | Difference, KiB |
|---|---:|---:|---:|
| AOF | [26 800 / 78](../../benchmarks/evidence/r8-aof.json) | [23 216 / 73](../../benchmarks/evidence/vn-aof.json) | 26 800 − 23 216 = 3 584 |
| RAM | [25 848 / 78](../../benchmarks/evidence/r8-ram.json) | [22 536 / 73](../../benchmarks/evidence/vn-ram.json) | 25 848 − 22 536 = 3 312 |

This is one short run per combination. Index volume grows with the number of active records, and HMGET reading depends on network latency. The series does not specify throughput or maximum memory usage.

## External discovery

On 2026-12-31, [three lifecycle tests](../../crates/franzfer-state/tests/backends.rs) passed on isolated loopback Valkey 8.1.3 with AOF and `appendfsync always`. One primary served the standalone and Sentinel cases. A separate three-primary Cluster placed the test journal on port 7001 after a probe on 7000. The client reopened its state between operations. This test did not promote a replica or exercise remote TLS. [Protocol tests](../../crates/franzfer-state/src/backend/valkey/discovery/tests.rs) cover referral rejection, separate credentials, lost connections, ambiguous acknowledgments and history key placement.

To repeat against your own disposable local services, set `FRANZFER_TEST_VALKEY`, `FRANZFER_TEST_SENTINEL`, `FRANZFER_TEST_SENTINEL_SERVICE` and `FRANZFER_TEST_VALKEY_CLUSTER` (comma-separated loopback primary addresses). Discovery tests expect a trusted passwordless loopback lab.

```sh
cargo test --locked --all-features -p franzfer-state --test backends -- --ignored valkey_cluster_restores valkey_sentinel_restores valkey_aof_restores
```

## Repetition

Two isolated Valkey instances with configurations from [modes description](../state-backends.md) are required for testing. Specify addresses in `FRANZFER_TEST_VALKEY` and `FRANZFER_TEST_VALKEY_RAM`. Tests create separate spaces with unique identifiers. Commands for Linux without TLS in a trusted lab were executed via Unix sockets.

```sh
cargo test --locked -p franzfer-state --lib compatibility
cargo test --locked -p franzfer-state --lib --test backends --test remote_history -- --ignored --skip valkey_sentinel_restores --skip valkey_cluster_restores --skip tls_aof --nocapture
```

Prepare [sidecar environment](sidecar.md) for a separate Kafka test. In each command, specify the name of an existing test volume containing server.sock. The image must include a new client build. Hashes of the service and image are saved in JSON.

```sh
python tests/acceptance/sidecar.py --image franzfer:v-native --rounds 1 --valkey-volume "$AOF_VOLUME" --output .local/vn-aof.json
python tests/acceptance/sidecar.py --image franzfer:v-native --rounds 1 --valkey-volume "$RAM_VOLUME" --output .local/vn-ram.json
```
