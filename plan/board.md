# Franzfer development board

**Main profile** · [Kafka only, SQLite FULL, move on delivery](../docs/validation/main.md). Use one owner per journal, a private inbox and exchange on the same volume, and atomic publication of ready inputs. [Archiving](../docs/archive.md) and [receipts](../docs/retention.md) are optional.

## Next changes

| Priority | Card | Status | Acceptance |
|---|---|---|---|
| Later | Q13 · Optional Helm dependency | ON HOLD | Use an external Valkey service by default for Valkey routes. Only install a chart dependency on explicit opt-in. Keep standalone, Sentinel and Cluster connection settings independent of provisioning. |

Keep each change small. For changes to batching, I/O, synchronization or allocation, compare elapsed time, CPU and peak RSS under the [same limits](../benchmarks/matched.md) and verify delivery. Use [the existing scenarios](../tests/README.md) for affected paths. Repeat a failure case when the contract changes or a defect reproduces.

## Current review

| Card | Status | Evidence |
|---|---|---|
| Q1 · Franzfer naming | DONE | [Namespace and journal migration](../docs/cli.md#kafka-namespace-migration), [wire and export checks](../benchmarks/k61.md). |
| Q2 · Rust review | DONE | [Review, corrections and limits](../docs/validation/rust-review.md). [Q4–Q7 verification](../benchmarks/q4-q7.md) completed locally. |
| Q3 · GitHub build and delivery | DONE | [Workflow](../.github/workflows/ci.yml), [local package verification](../benchmarks/k61.md). |
| Q4 · Interrupted targeted retry | DONE | [Durable SQLite FULL replay](../docs/validation/rust-review.md#targeted-retry), [journal and restart checks](../benchmarks/q4-q7.md#recovery-and-accounting). |
| Q5 · Interrupted multipart batch | DONE | [Bounded duplicate verification](../docs/validation/rust-review.md#batched-originals), [three-build comparison](../benchmarks/q4-q7.md#local-release-comparison). |
| Q6 · Spool capacity | DONE | [Private spool accounting and no-receipt policy](../docs/retention.md#routes-without-receipts), [restart checks](../crates/franzfer-agent/src/send/scan_tests.rs). |
| Q7 · Partition checkpoints | DONE | [Two-phase batching](../docs/validation/rust-review.md#partition-checkpoints), [16-partition count and rollback](../crates/franzfer-state/tests/positions.rs). |
| Q8 · First hosted run | DONE | [Original checks and downloaded packages](../docs/validation/release-0.1.0.md#github-actions). [Current workflow runs](https://github.com/smutosey/franzfer/actions/workflows/ci.yml). |
| Q9 · Local security review | DONE | [TLS init correction, dependencies, packaging and limits](../docs/validation/security-review.md). |
| Q10 · Local cleanup | DONE | [Build caches and Docker resources](../benchmarks/k61.md#workspace-maintenance). Superseded by Q11 for retained containers. |
| Q11 · Retained Docker lab and Kafbat | DONE | [Migration, counts, read-only message checks and certificate lifetime](../docs/validation/local-lab.md). |
| Q12 · External Valkey discovery | DONE | [Client configuration](../docs/state-backends.md#sentinel-and-cluster), [standalone, Sentinel and Cluster lifecycle checks](../docs/validation/valkey.md#external-discovery). Discovery occurs on open. Replica promotion was outside this check. |
| Q14 · Final Kafka code review | DONE | [Replay-first delivery, offline verification, CLI request IDs, reservation ownership and partition validation](../docs/validation/rust-review.md#final-kafka-review). |
| Q15 · JVM load comparison | DONE | [Three runs per binary, 1,000 × 1 MiB](../benchmarks/review-many.md), [resource and integrity evidence](../benchmarks/evidence/review-many.jsonl). |
| Q16 · Prepare 0.1.0 | DONE | [Release notes](../CHANGELOG.md), [native Windows and Linux checks](../docs/validation/release-0.1.0.md), [package hashes and cross-platform delivery](../docs/validation/release-0.1.0.json). Local unsigned artifacts. See Q8 for the hosted packages. |
| Q17 · Consolidate benchmark tooling | DONE | [Shared inputs](../benchmarks/runner/scenarios.py), [offline reports](../benchmarks/README.md#current-kafka-comparison) and [migration fixture](../tests/acceptance/migration.expected.json). Linux CI covers the shared tooling. [Linguist](../.gitattributes) excludes benchmark, lab and build tools from language statistics. |

## Completed locally

Each row closes the specific work described here. The [previous board](board-history.md) preserves the original 69 cards, dependencies and reports. Of those, 59 have local results below, one belongs to the deployment owner and nine are on hold. Several checks used different builds. The [release decision](../docs/validation/main.md) remains **lab only**.

| Original cards | Status | Result and evidence |
|---|---|---|
| D0.1–2, R1.1–4, R1.6, R2.1–4 | DONE | [Windows and Linux builds](../benchmarks/k60.md#local-verification), [Kafka stack](../docs/validation/compatibility.md), [independent wire vectors](../docs/validation/tasks/R2.md). |
| R3.1–12 | DONE | [Ownership and collision checks](../docs/validation/tasks/R3.3.md), [polling and capture](../docs/scanning.md), [bounded work and ordered restart](../docs/validation/tasks/R3.7.md), [durable delivery](../docs/validation/tasks/R3.9.md), [process interruption](../docs/validation/tasks/R3.12.md) and [manual retirement](../docs/retention.md). |
| R4.1–11, R7.2 | DONE | [Topic preflight](../docs/validation/tasks/R4.2.md), [producer limits](../docs/validation/tasks/R4.3.md), [assembly, rebalance, offsets and replay](../docs/validation/tasks/R4.11.md). [Quarantine](../docs/validation/tasks/R4.8.md) holds a failed record without skipping it. |
| R6.1–3, R6.9, R8.5 | DONE | [Operator controls](../docs/cli.md), [local audit identity](../deploy/windows/README.md#audit-identity), [health checks](../docs/validation/tasks/R6.3.md), [Grafana queries, alerts, traces and SQLite handoff](../docs/validation/tasks/R6.9.md). |
| R6.4–8, R8.4 | DONE | [Linux user service and DEB](../docs/validation/tasks/R6.4.md), [Windows package checks without installation](../docs/validation/tasks/R6.5.md), [OCI sidecar restart](../benchmarks/k60.md#final-local-image), [Helm render and probes](../docs/validation/tasks/R6.7.md), [offline snapshot tests](../benchmarks/evidence/k60-snapshot.log). |
| R7.1, R7.3–5, R8.8, R8.11–12 | DONE | [Observer](../tests/acceptance/observer.py), [simulated cutover and rollback](../docs/validation/tasks/R7.3.md), [JVM comparison](../benchmarks/native-many.md), [startup](../benchmarks/startup.md), [memory and reconnect samples](../docs/validation/memory.md) and [local decision](../docs/validation/main.md). |
| R8.1–3, R8.7, R8.9–10 | DONE | [Multiple senders and receivers](../deploy/examples/routes.toml), [Kafka options](../docs/kafka-options.md), [empty inputs](../docs/empty-files.md), [schedules](../docs/scanning.md) and [alternative state backends](../docs/state-backends.md). |

## Outside the development queue

- **R8.6 · Deployment owner.** [Optional validation and support limits](optional-validation.md) covers site-specific checks, including storage, authentication and service installation. A local kind or k3s smoke test is optional.
- **R1.5, R5.1–8 · ON HOLD.** [S3](s3.md) stays paused. Shared build checks may compile optional features without running an object store.
