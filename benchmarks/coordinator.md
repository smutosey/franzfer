# Why could the Kafka receiver have stopped?

[Incident in the test environment](evidence/kafka-coordinator.json) · [Observing a commit and re-reading](../crates/franzfer-agent/src/kafka/coordinator.rs) · [Connection to Reader](../crates/franzfer-agent/src/kafka.rs)

[New R4.7 check with connection loss, stop, and restart](../docs/validation/kafka-recovery.md). Below is the original investigation.

## What is set up

At the first [incident](backend-validation.md) the broker reloaded __consumer_offsets-0. The sender registered NotCoordinator and six session retries, the receiver stopped progressing and did not respond to status. After restarting only the receiver, all files passed verification. There is no stack dump or protocol trace for that process. The sender's timers and the statistics of the restarted receiver do not indicate where the old process was stuck. Exact coincidence of causes with the subsequent experiment is not proven.

In a separate test, the test uses the real BaseConsumer and the built-in librdkafka broker simulator. When manually assigning a partition, the test records 0, sets one NotCoordinator response for the next OffsetCommit at 4, and checks whether it is then possible to retrieve the position and advance it to 8. The network request timeout of 10 s did not limit the entire synchronous operation. [First test](evidence/commit-stall.log) had to be interrupted by an external timeout. The client issued a consumer observer message about waiting after 10 s.

1. In [librdkafka 2.16.0](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_offset.c#L385-L410) the synchronous call to rd_kafka_commit waits for the final result from the internal queue with RD_POLL_INFINITE.
2. In [the trace with diagnostic probing](evidence/commit-loop.log) the broker replied Not coordinator. The client re-searches for coordinator and retries the request every 100 ms. While the connection is being restored, the retry fails again in the local queue. In the log there are 46 lines with `Retrying OffsetCommitRequest`, `retry 1/2` and `prev CorrId 0`. For this diagnostic run additionally coordinator.query.interval.ms = 5000 and session.timeout.ms = 10000 were set. They did not stop the loop. They were not changed in release.
3. [rd_kafka_buf_retry](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_buf.c#L384-L409) increments the counter only if the buffer was sent. Therefore, the number of actual send attempts may remain unchanged, even though dozens of local retries occur. In this time, [the main loop](../crates/franzfer-agent/src/main.rs) waits for a return from flush and does not process control commands.

## What has been changed

* Retries are configured with retry.backoff.ms = 1500 and retry.backoff.max.ms = 3000 for failed requests, giving the coordinator time to recover. In [the next trace](evidence/commit-recovered.log) after NotCoordinator, one OffsetCommit retry with a 1500 ms pause is needed, position 4 is acknowledged. The parameter kafka_fetch_backoff_ms = 10 from [profile G](kafka-bulk.md) relates to the pre-read queue and addresses a different issue.
* On startup and on reopening Reader, it reads positions from the shared budget 10s with limited retries on three coordinator errors. The response is verified against the list and partition errors. For regular consumer requests, socket.timeout.ms = 10000. This is not a guarantee to complete the entire session within 10 s.
* Synchronous commit. The client does not consider an unknown result a success, does not initiate parallel position writing, and does not notify the consumer observer. A separate thread reports to stderr about a call that did not complete within 10 s, indicating the operation and the number of partitions. Settings do not provide a hard upper bound for waiting during arbitrary broker unavailability. For prolonged outages, external supervisor control [live and ready](../crates/franzfer-agent/src/telemetry.rs) is required. When restarting, consider [retries in offsets](../docs/state-backends.md).
* In [three runs](evidence/commit-tests.log) without diagnostic polling after one NotCoordinator on commit and five on OffsetFetch, the client received 4, then successfully wrote and read 8. The time for each cargo test was 5.33 / 5.62 / 5.22 s. Error injection checks are separated into a separate test with an external time limit to prevent the native library's hang from stopping the entire suite.

## Independent test with the current broker

On startup with 3 × 1 GiB using SQLite FULL and during the final build transfer, the test environment automatically repeated the loss of the coordinator. In [general launch protocol](evidence/coordinator-warmup.json), between the dump and the end of the metadata re-load, there was a 64.401 s gap (07:55:35.116 minus 07:54:30.715 UTC) at the broker. In the logs of each role, there were four pauses after OffsetFetch errors, followed by four transmissions along with warm-up. A manual restart was not required. This was a startup failure; the hang during commit on the working broker was intentionally not triggered. Measurement started at 07:55:42.982 UTC, after the coordinator's return. In [92.954 s of transfer](disk-results.md), the warm-up and failure period are not included.

[Scenario](runner/coordinator_recovery.py) routes only one one-time receiver through a local TCP proxy. TLS is preserved. The test blocks printing of the second delivery until the commit boundary, disables only its connections, and submits the third file while connections are absent. The data position remains 0 at the upper boundary of 12. After recovery, the same PID, content, and size of the three files are verified, the second delivery is absent, data = 12, and replay = 0. Neither the broker nor other clients have stopped.

| Client | No connection, with | After recovery to the third file, s | Until commit observation, s |
|---|---:|---:|---:|
| [To edits](evidence/outage-before.json) | 12.040 | 2.315 | 2.625 |
| [After edits](evidence/outage-final.json) | 12.026 | 1.936 | 2.219 |

Durations from online.outage_s, done.recovery_to_file_s and observed_commit_s. The last interval measures the host after the recovery signal. Both clients recovered by restarting their internal session. TCP disconnect and explicit NotCoordinator response provide different failure scenarios. From a single pair of runs, it cannot be concluded that reconnection became faster.

## Verification run

Sources from the working broker. In [original incident](evidence/coordinator-original.log) the RPC heartbeat timeout line precedes metadata dump. In [offset test](evidence/coordinator-offsets.json) another dump-and-load interval was recorded — 36.645 s (07:58:49.899 minus 07:58:13.254 UTC). Each role tripled transitioning to session reestablishment before warmup. Then three 1 GiB transfers completed without process restart. In the broker log other heartbeat timeouts are visible. A correlation between disk load and heartbeat delays from these data is not proven.

```powershell
./tools/check/linux.ps1 -Command 'timeout -k 3 26 cargo test --locked -p franzfer-agent --bin franzfer not_coordinator_on_commit_and_fetch -- --ignored --nocapture'
.local/lab-venv/Scripts/python.exe -B benchmarks/runner/coordinator_recovery.py --outage 12 --timeout 90
```

To enable trace output only on the local simulator, set `FRANZFER_TEST_COMMIT_TRACE=1` before the timeout command within Linux. It enables additional polling in the test for reading the diagnostic queue. In the standard build, tracing and diagnostic polling are disabled.
