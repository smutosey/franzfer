# Recovery check and constraints verification

[Operation modes](../docs/state-backends.md) · [Kafka and S3 Results](backend-results.md) · [Group Sizes](kafka-bulk.md)

## Process termination

[Scenario](runner/offset_restart.py) uses a running broker, a new route, one partition, and a fixed sample. The test compares content by size and SHA-256, verifies the position of the main and address topics through an independent Consumer. In the commit graph, the data position after stop, after restart, and after manual retrieval is indicated.

| Failure | Mode | commit | Observation |
|---|---|---|---|
| SIGKILL after the first fragment | [offsets](evidence/offset-restart.json) | 0 → 4 → 4 | 524288 bytes in the temporary file, after run 1048576 checked bytes in exchange |
| The same | [SQLite FULL](evidence/sqlite-restart.json) | 0 → 4 → 4 | All bytes restored |
| Two files have already been taken, commit has not yet been performed | [offsets](evidence/offset-pickup.json) | 0 → 8 → 8 | Both were issued again |
| The same | [SQLite FULL](evidence/sqlite-pickup.json) | 0 → 8 → 8 | No reissue was made |
| SIGKILL after the first fragment | [G, SQLite FULL](evidence/kafka-g-restart.json) | 0 → 4 → 4 | All bytes restored |
| Two files have already been taken | [G, SQLite FULL](evidence/kafka-g-pickup.json) | 0 → 8 → 8 | Both remained with the handler, no retry was performed |

In the second pair, one binary was used. The first test on offsets was performed earlier, and the SHA-256 of the binary is specified in each JSON. To reproduce the second scenario, the receiver's stdout is connected to the filled channel. Printing "delivered" stops it after recording the result, before "finish". The handler simulator moves files from the exchange directory. The test ends the process, restarts with the original directories and group, then additionally retrieves the first file via refetch. This checks a specific stop point. If the process is stopped immediately after renaming and before confirmation of delivery in the journal, a separate UNCERTAIN verification is required. Power loss and downstream processing were outside this test.

[Separate test S3](evidence/refetch-s3.json) restored one file based on an existing Claim with matching SHA-256. [Code](runner/refetch_probe.py) verifies the match against exactly one element of the saved manifest.

## Coordinator failure on the test environment

**Addendum after investigation.** [Network loss and NotCoordinator responses checked](coordinator.md). After updating the client on this test environment, independent recovery was observed upon coordinator loss before starting transmission of 3 × 1 GiB.

[The protocol](evidence/kafka-coordinator.json) contains broker and sender log fragments, observer summary, and intervention markers. During the second F run, the broker exported __consumer_offsets-0 metadata, reloaded it again after 50.050 s (07:02:45.313 minus 07:01:55.263 UTC). The sender recorded 6 NotCoordinator stops. The number of files in the receiver's exchange directory remained at 161; the status request timed out. Only the receiver container was restarted with the same volume. By the end of the verification, 1000 files, 1048576000 bytes, and 1001 receipts with warm-up were received. The run was excluded from speed measurements due to intervention and session retries.

The cause of the receiver's stop is not determined. To diagnose, a coordinator-controlled failure with tracing of uncompleted requests is needed. Check [live and ready](../crates/franzfer-agent/src/telemetry.rs) via external monitoring. The propagation timeout for the main cycle is 120 s. Orchestration triggering and automatic recovery after coordinator loss have not been verified here.

## Linux checks

[Summary and SHA-256 release](evidence/backend-checks.json) includes test numbers for binary files in the order of cargo test output (passed, errors, skipped). [check.sh](../tools/check/check.sh) — fmt, clippy, tests without main options and with all features, dependency tree. 83 and 100 tests passed respectively. These sets overlap. Separate runs include 6 library tests, 4 [storage opening scenarios](../crates/franzfer-state/tests/backends.rs) with running servers and one [TLS test](../tools/check/valkey-tls.sh) with name mismatch verification. Release build was performed with s3 and valkey-tls features. Results for new modes are missing: host crash recovery, AOF file loss, failover, and native Windows checks.
