# Franzfer · Kafka-only release decision with SQLite FULL

**0.1.0 is for lab evaluation.** See the [package checks](release-0.1.0.md) and [release notes](../../CHANGELOG.md) for the latest scope.

## Earlier evidence (R7.5)

The Linux amd64 candidate was tested on smokec. Production approval is pending. Before testing a new route read the [current review](rust-review.md) and [migration guide](../cli.md#kafka-namespace-migration). This review covers Kafka only. The S3 decision is deferred.

[K60 recovery and migration](../../benchmarks/k60.md) covers SQLite FULL sender spool retirement, live readiness during storage and connection failures, a consumer losing an assignment and a synthetic switch between two running clients. Evidence is split by binary hash. [Final local image checks](../../benchmarks/k60.md#final-local-image) cover SQLite FULL and offsets sidecars on the same build.

[K58 sender and disk results](../../benchmarks/k58.md) cover combined SQLite commits, recovery near filesystem moves and refusal on topic growth or missing records. The broker and clients still share a virtual disk. Independent storage and power-loss tests remain open.

[K57 optional receipt checks](../../benchmarks/k57.md) cover Kafka-only SQLite FULL, a sender archive, two recipients with no reverse topics, receipt replay when enabled, and an isolated performance comparison. [The example](../../deploy/examples/routes.toml) disables receipts explicitly. Existing manifests that omit the key keep receipts enabled.

[K54 acceptance and measurements](../../benchmarks/k54.md) include interruption during send and lost receipt acknowledgements. [K53 recovery](../../benchmarks/k53.md) covers lost commit requests and replies, live assignment loss and shutdown. [K54 checks](../../benchmarks/evidence/k54-checks.json) cover configurable sender concurrency, default 16 workers and 16 MiB per group. [The K52 comparison](../../benchmarks/k52.md) found a throughput and memory trade-off. Keep the 16 MiB limit unless local measurements justify a change. The builds are identified by their hashes in the respective reports.

[Earlier K51 acceptance results](../../benchmarks/k51.md) include [both zero-byte policies](../empty-files.md), controlled shutdown, quarantine, receipt permissions and a new load comparison. Time and receiver RSS were higher in that two-run comparison. Recheck on target storage before approval.

[Previous K49 measurements and reliability checks](../../benchmarks/k49.md) cover Kafka-only on smokec. See [offline drain](../../benchmarks/evidence/k49-drain.json), [assignment loss](../../benchmarks/evidence/k49-group.json), [first init interruption](../../benchmarks/evidence/k49-init.json), [manual pickup](../../benchmarks/evidence/k49-pickup.json) and [snapshot tests](../../benchmarks/evidence/k49-snapshot.log).

[In two series of 60 rounds](memory.md), anonymous memory grew by 1.82 and 1.71 MiB after the tenth round. On ef008422, five processes released memory while idle. These tests cannot rule out leaks under sustained load.

## Running the standard profile

Use [route examples](../../deploy/examples/routes.toml) and [directory rules](../routes.md). Set `mode="kafka_only"`, `journal_backend="sqlite"`, `process_durability=false`. For the receiver, set `move_on_delivery=true`, private inbox and exchange on the same volume. Each receiver has its own group and journal. Input files must appear ready via atomic renaming. [Archive](../archive.md) and [capture window](../scanning.md) are optional.

Static assignment remains the primary option. [Managed assignment](../kafka-options.md#partition-assignment) during route splitting halts delivery until the entire set of segments is returned. To enable simultaneous receipt by multiple recipients, specify separate recipient identifiers. Do not launch two independent owners of the same journal or two instances of the same group with different state copies.

## What has been verified

| Segment | Proofs | Check boundary |
|---|---|---|
| Rust, K49 | [Windows and Linux](../../benchmarks/evidence/k49-checks.json), [checks](../../tools/check/check.sh) | No default features, 188 and 191 passed with 11 ignored each. All features, 207 and 210 passed with 19 ignored each. These are sums of passed counts per profile. Profiles overlap. |
| Disk and speed | [Time, CPU, RSS, I/O, and traces](../../benchmarks/k48.md), [recalculation](../../benchmarks/report/build.py) | Four measurements of small files in order A–B–B–A, one run per observability profile. Earlier builds were measured. Tests do not establish SLA for the new build |
| Independent recipients | [Quota deficit before and after correction](tasks/R4.4.md), [quarantine implementation](../../crates/franzfer-agent/src/kafka.rs) | [Poll intervals and peak window durations are measured](../../benchmarks/k48.md). Under load, it remains necessary to verify several sections on a single receiver |
| Replay and local control | [Two recipients](../../benchmarks/evidence/k49-ipc.json), [overlapping assemblies](../../benchmarks/evidence/k49-race.json), [Linux user access](../../benchmarks/evidence/k49-access.json) | One replay for two identical requests. A different UID sharing the group was denied before IPC. No Windows ACL result. |
| Coordinator loss and revocation | [Kafka experiments](kafka-recovery.md), [loss model on delivery](../../crates/franzfer-agent/src/receive.rs) | A single broker was used. The coordinator transfer between brokers upon node failure was not reproduced. |
| OCI, K49 | [Image](../../benchmarks/evidence/k49-oci.json), [layers](../../benchmarks/evidence/k49-layers.json), [sidecar](../../benchmarks/evidence/k49-side.json) | df98764b. Includes restart and conflict exercises. 51 publications, 77 deliveries, 26 verified sender archives, zero repeat deliveries after restart. |
| Observability | [Collector](../../benchmarks/evidence/k48-side.json), [Prometheus and Grafana](../../benchmarks/evidence/k48-monitoring.json), [memory](memory.md) | Grafana checks use a snapshot of five sources. 16 panel queries were executed, panel 2 has zero rows, 7 rules passed tests. Graph dynamics upon owner change are not yet accepted |
| Services and backup | [systemd](tasks/R6.4.md), [Windows](tasks/R6.5.md), [Helm](tasks/R6.7.md), [backups](../../benchmarks/evidence/k48-release.log) | Without Windows SCM registration, system DEB installation, Kubernetes with CSI, and recovery in the second VM |
| Comparison and migration | [Previous JVM and Rust measurements](../../benchmarks/native-many.md), [startup check](../../benchmarks/startup.md), [independent observer](../../benchmarks/evidence/k48-acceptance.log), [replication](tasks/R7.3.md) | The [live lab rollback](../../benchmarks/evidence/k60-migration.json) used a simulated recipient application. JVM and Franzfer protocols and guarantees differ. There are no results of real switching and control series in the target network |

## Actions in case of failure

| Failure | Delivery and receipt | Position and recovery |
|---|---|---|
| [Not enough space](tasks/R4.4.md) | The affected route is blocked. Correct recording is not copied to quarantine | Free space and verify backup. Repeat from a safe offset |
| [Incorrect recording](../../crates/franzfer-agent/src/kafka.rs) | Coordinates, cause, and SHA-256 are preserved. Copy is limited by quota. Foreign ID is not verified | Do not skip recording. Save the journal and quarantine. Matching file name in quarantine is insufficient; content is checked. |
| [Failure until OUTPUT_INTENT](../../crates/franzfer-agent/src/receive.rs) | Ready recovery is permitted after revalidation | The broker may already have a saved position after a long-lasting READY. Restore the previous volume with the journal. |
| [Failure between OUTPUT_INTENT and DELIVERED](../cli.md) | UNCERTAIN blocks automatic assignment. Check status and inspect, preserve identifiers and SHA | Independent verification is required with the receiving system. The absence of a file at the output does not prove its loss. Blind retransmissions and offset resets are prohibited. |
| [Receipt sent, reply lost](../../crates/franzfer-state/tests/replay.rs) | Duplicate receipt with the same identifier. Receiving bytes separately via [refetch](../cli.md) | Do not clear the original copy upon disputed result. Delivery to directory does not confirm processing in the receiving application |

## Targeted retry after pickup

Running `python -B benchmarks/runner/replay_control.py` creates one temporary route with two receivers on smokec. In the [journal](../../benchmarks/evidence/k49-ipc.json) compare before and after. For archive the seq value increased from 2 to 3, for crypto it remained 2. The replay record contains a new publication ID, the same transfer ID, and only archive. In events.archive the third receipt has this new publication ID. The publication field in inspect points to the original inbox publication. No duplicate file appeared, although previous files were removed. Two identical requests left one pair of STARTED and OK. Using the same request ID for crypto resulted in exit code 1.

## What remains

Use the [development board](../../plan/board.md) for the current defects and the [site checklist](../../plan/optional-validation.md) for deployment decisions. Existing evidence does not establish a production guarantee. A targeted replay that completes normally is different from one interrupted mid-file. Check the [review](rust-review.md) before relying on manual retry. Keep disputed transfers quarantined. [External pickup](../pickup.md) requires operator evidence and [manual retirement](../retention.md) requires an independent archive and complete receipt history.

The command `python -B benchmarks/report/build.py --verify` compares the K48 tables with the recorded measurements.
