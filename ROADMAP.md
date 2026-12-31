# Franzfer roadmap

[Quick start](README.md#try-a-route) · [Development board](plan/board.md) · [Rust workspace](crates/README.md) · [GitHub builds](docs/ci.md) · [Kafka protocol](protocol/README.md)

## Franzfer 0.1.0

The [main profile](README.md#what-counts-as-delivered) uses Kafka, SQLite FULL and move on delivery. The [local release decision](docs/validation/main.md) limits this version to lab evaluation. S3 work is paused.

| Area | Evidence and next step |
|---|---|
| Recovery | [Rust review](docs/validation/rust-review.md) and [regression checks](benchmarks/q4-q7.md) cover targeted retry, interrupted batches, spool limits and partition checkpoints. Recheck affected cases when changing these paths. |
| Build and packaging | [Local verification](benchmarks/k61.md) and [CI instructions](docs/ci.md) cover Linux and Windows. [GitHub Actions checks and package verification](docs/validation/release-0.1.0.md#github-actions) passed on both platforms. |
| Deployment | Follow the [security review](docs/validation/security-review.md) and [site checklist](plan/optional-validation.md) for the actual host, storage and Kafka configuration. |

## Original milestones

The [current board](plan/board.md) defines the development queue. The [original board](plan/board-history.md) preserves dependencies and evidence for the 69 original cards. The table below describes their planned scope. Some checks require an external environment.

| Stage | Cards | Planned scope |
|---|---:|---|
| [D0 · Environment](plan/start.md#d0-1) | 2 | Host profile and reproducible synthetic profile. Production environment inputs are separately specified |
| [R1 · Build](plan/start.md#r1-1) | 6 | Workspace, local checks, isolated test environment, Kafka, SQLite and S3 compatibility checks |
| [R2 · KFTP/1](plan/kafka.md#r2-1) | 4 | Two independent methods of format verification, reference bytes, failures on incorrect messages |
| [R3 · Core](plan/core.md#r3-1) | 12 | Capture, stable state, secure delivery and recovery with network adapter emulation |
| [R4 · Kafka](plan/kafka.md#r4-1) | 11 | First end-to-end delivery to two recipients via Kafka with position checks and targeted retry verification |
| [R5 · S3](plan/s3.md#r5-1) | 8 | Paused. Claim Check, multipart uploads, recovery, automatic transport selection and lifecycle policy |
| [R6 · Distribution](plan/release.md#r6-1) | 9 | CLI, diagnostics, Windows and Linux services, OCI, Helm, offline bundle, recovery and [route observability](plan/release.md#r6-9) |
| [R7 · Acceptance](plan/release.md#r7-1) | 5 | Independent observer, failure scenarios, migration rehearsal and comparison of Kotlin/JVM, Rust Kafka and Rust S3 |
| [R8 · Operation and compatibility with JVM](plan/operations.md) | 12 | Archive, multiple instances, sidecar, telemetry, schedules, long-duration load, Valkey, log comparison and pair readiness after startup |
