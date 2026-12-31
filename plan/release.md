# Franzfer · R6 and R7. Delivery, operation, and acceptance

JVM source references use file names and line numbers from the [separate client archive](../docs/legacy-analysis.md).

[Plan](../ROADMAP.md) · [Packages](../crates/README.md) · [Supply](../deploy/README.md) · [Architecture](../docs/architecture.md) · [Recovery](../docs/recovery.md) · [KFTP/1](../protocol/README.md)

[Card statuses](board.md). Access to R6 requires complete R4 and R5 targets, D0 results, and a list of verified profiles from [stack audit](../docs/stack.md). R7 accepts a specific R6 build with checksums. Denoting R6 or R7 without a task number means completion of all cards in the stage.

The commands below define the interface for future checks from the root of the repository. Each card executor creates the specified tests along with their implementation. Path `agent/` means `crates/franzfer-agent/`. Test scripts outside the agent package use Python 3 or the specified system shell. Run only on an isolated test environment with synthetic data. Files `.local/` contain local test environment profiles, their templates with field descriptions to be submitted without secrets.

For each card, transmit playback commands, build version, platform profile, and anonymized validation protocol. Empty test samples, unavailable environment, or missed validation do not count as success. When the binary changes, revalidate affected profiles. Do not carry over results from an old build to a new release.

## R6 · operation

<a id="r6-1"></a>

### R6.1 · Console and environment verification

Depends on R4, R5.

- **Input.** R4, R5, configuration rules and build profiles. **Files.** `agent/src/cli/`, `agent/tests/cli.rs`, `deploy/examples/`, `docs/cli.md`.
- **Work.** Extend `franzfer run` from R4.1 and `--version` from R1.1, add `check-config` and `doctor`. Version output includes KFTP and S3 support. Configuration check works offline and without logging. Diagnosis separately verifies journal availability, directories, certificates, Kafka, and selected storage without publishing or capturing. Distinguish between lack of capability, transient error, and inability to confirm permission. Document exit codes and machine format.
- **Verification.** `cargo test --locked -p franzfer-agent --no-default-features --test cli` and `cargo test --locked -p franzfer-agent --features s3 --test cli`. Without S3, reject the route requiring it for capture. In both profiles, reject an unknown field and directory intersection. Verify the absence of test secret in stdout and stderr.
- **Deliverables.** Command report, examples `franzfer.toml`, error codes table, and results of two builds with unchanged input directory.

<a id="r6-2"></a>

### R6.2 · Job management and auditing

Depends on R6.1.

- **Input.** R6.1, journal and address replay R4, object hold R5. **Files.** `agent/src/control/`, `agent/src/cli/`, `agent/tests/control.rs`, `docs/cli.md`.
- **Operate.** Link `status`, `inspect`, `retry`, `reconcile` and `drain` to the journal owner via local IPC with OS permissions. Do not open a second SQLite writer. For changes, verify permissions, request identifier, expected state, and justification. Repeating a request returns the previous result. Log the initiator, decision, and result. For `UNCERTAIN`, require proof from the receiver's journal. For address-based replay, store `transfer_id`, generate a new `publication_id`, and verify version retention. Terminate acquisition and delivery during drain, and conclude by deadline while preserving uncompleted tasks.
- **Check:** `cargo test --locked -p franzfer-agent --features s3 --test control`. Send one request twice, forbid changes from foreign account, reject retry on undefined response. For an already served recipient, verify a new receipt without redelivery. Check drain when external service is stuck.
- **Deliverables.** IPC contract and rights, test audit without secrets, trace identifier paths and confirmation of a single change for retry request.

<a id="r6-3"></a>

### R6.3 · Diagnosis and metrics

Depends on R6.1.

- **Inputs.** R6.1, events and stages R4–R5. **Files.** `agent/src/telemetry/`, `agent/tests/telemetry.rs`, `deploy/monitoring/`.
- **Operation.** Create one auxiliary HTTP listener with `/live`, `/ready`, `/metrics`. Bind and restrict permissions by profile. Independently verify dispatcher progress and route readiness. Aggregate `franzfer_*` from [architecture](../docs/architecture.md), separate delay until READY and DELIVERED, record disk quota and storage duration. Show unknown quota as unknown. Limit tags, exclude file names and IDs from rows, hide secrets from errors. Describe alert thresholds via D0 parameters.
- **Verification.** `cargo test --locked -p franzfer-agent --features s3 --test telemetry`. When Kafka is stopped and disk space is insufficient, readiness becomes unavailable in the test environment with a single affected route, liveness remains successful. The stopped dispatcher loses liveness. Iterating through different IDs of the same route does not increase the number of rows. Verify absence of HTTP control commands.
- **Deliverables.** Metrics directory with units and allowed labels, alerting rules, and degradation and recovery test results.

<a id="r6-4"></a>

### R6.4 · Linux and systemd

Depends on R6.2, R6.3.

- **Inputs.** R6.2, R6.3, distributions and file systems D0. **Files.** `agent/src/os/linux/`, `deploy/linux/`, `tests/platform/linux.sh`.
- **Operation.** Build a package for each declared distribution with `franzfer.service`. Run under a separate account with access restricted to required paths, configuration for reading, and persistent state. SIGTERM triggers a general drain until the service shutdown timeout expires. Updates preserve identity, journal, and spool. Separate the first run from recovery.
- **Verification.** On the test VM run `systemd-analyze verify deploy/linux/franzfer.service` and `bash tests/platform/linux.sh .local/linux.toml`. The script verifies installation, restart during receipt, permission revocation, filling a separate test volume, package recovery, and package update. Disk errors do not advance an unsafe state.
- **Deliverables.** The package, unit, update instruction, and service status, journal, and delivery logs before and after restart.

<a id="r6-5"></a>

### R6.5 · Windows Service

Depends on R6.2, R6.3.

- **Inputs.** R6.2, R6.3, MSVC matrix and native dependencies R1. ** Files. ** `agent/src/os/windows/`, `deploy/windows/`, `tests/platform/windows.ps1`.
- **Operation.** Build `franzfer.exe` installer with required libraries and `Franzfer` service. Configure ACL, configuration path independent of working directory, SCM Start/Stop with common drain, recovery after restart. Preserve user settings and data during updates. Sign only through authorized release process.
- **Verification.** In the test Windows VM, run `pwsh -File tests/platform/windows.ps1 -ProfilePath .local/windows.toml -Phase BeforeRestart`, then after reboot repeat with `-Phase AfterRestart`. Verify target name blocking, access denial, task recovery after SCM Stop, functionality without SDK development. No overwrite or double delivery.
- **Deliverables.** Installer, list of libraries, ACL table, and two reports associated with one test ID.

<a id="r6-6"></a>

### R6.6 · OCI-image

Depends on R6.2, R6.3.

- **Inputs.** R6.2, R6.3, Linux build R1. **Files.** `deploy/container/`, `tests/platform/container.py`.
- **Work.** Prepare a minimal runtime with a fixed base image, unprivileged user, and signal delivery to the `franzfer` process. Include only explicitly listed files. Mount configuration and certificates for reading, and separate state and working directories. Emit distinct profiles with and without S3.
- **Verification.** `python3 tests/platform/container.py --profile .local/container.toml --variants kafka,s3`. Run start, stop with active transfer, recovery with original volume, and failure upon volume loss on read-only rootfs. Verify layer contents against the allowed list.
- **Deliverables.** Description of the build, two OCI digests, manifest files, and run report without root.

<a id="r6-7"></a>

### R6.7 · Kubernetes and Helm

Depends on R6.6.

- **Input.** R6.6, CSI profile and method to exclude old owner D0. **Files.** `deploy/helm/franzfer/`, `deploy/examples/sidecar/`, `tests/platform/kubernetes.py`.
- **Operation.** Prepare a chart `franzfer` with value validation, persistent journaling and spooling, secrets via references, probes, and shutdown duration exceeding the drain deadline. Describe a separate instance and a sidecar example. Block concurrent delivery even during Pod overlap. Do not consider a single instance proof of exclusive access. Without confirmation of prior owner's access loss, do not trigger failover.
- **Verification.** `helm lint deploy/helm/franzfer` and `python3 tests/platform/kubernetes.py --profile .local/k8s.toml --suite ownership`. Verify rendering, pod replacement, inaccessible volume, incorrect volume ID, dual ownership, and Kafka unavailability. No dual active owners, re-import, or restart cycles when broker is disabled.
- **Deliverables.** Chart, sample values and sidecar, verified CSI matrix with proof of exclusion of second owner. Unverified modes to be marked separately.

<a id="r6-8"></a>

### R6.8 · Offline distribution and recovery

Depends on R6.4, R6.5, R6.6, R6.7.

- **Input.** R6.4–R6.7, dependency versions R1, recovery windows D0. **Files.** `deploy/release/`, `docs/operations.md`, `tests/platform/recovery.py`.
- **Operation.** Freeze Franzfer and KFTP versions, profiles, architectures, Cargo.lock, native dependencies, licenses, SBOM, and checksums. Perform build without external network. Describe failures of permissions, certificate rotation, disk space shortage, lag growth, retention expiry, recovery, and rollback. After drain and confirmed shutdown, preserve a coordinated journal, working files, and revision snapshot. On an isolated node, verify positions and actual deliveries prior to permitting write access. When schema incompatibility is detected, prohibit launching older versions over an updated database.
- **Verification: `python3 deploy/release/verify.py --manifest .local/release.json --offline` and `python3 tests/platform/recovery.py --profile .local/restore.toml`.** Artifact substitution or incomplete snapshot blocks release or recovery. Confirm zero-replay on a healthy snapshot, record actual recovery time.
- **Deliverables.** Local candidate release kit, directory of checksums, on-duty instructions, recovery rehearsal journal, limitations, and list of actually tested platforms.

<a id="r6-9"></a>

### R6.9 · Observability of each route and exchange map in Grafana

Depends on R6.3. Separate task for implementation after performance investigation.

- **Compare with JVM.** Create a correspondence table of old client metrics (`AppMetricsImpl.kt`) and send/receive logs (`core/filehandling/impl`). Preserve the ability to distinguish between multiple producers and consumers. Describe launching multiple routes on a single node, isolating their configurations, states, and failures, and instance identity after restart.
- **Build a map.** Export stable instance, route, logical source, producer, topic, group, consumer, and destination attributes from Prometheus. Export connection configuration even with zero traffic. Separate expected and active connections, multiple groups per topic and multiple instances per group. Provide Grafana Node Graph import panel, queries, and sample map. For S3, show link transfer and actual load separately.
- **Measure each segment.** File and byte counters, errors, duplicates, queue and its age, lag, time of last progress, waiting for coordinator and acknowledgments, disk and journal status. Histograms of capture, synchronization, publication, read, build, SHA, delivery, commit, and receipt latencies. Separate p50/p95/p99 panels, hang alerts, and on-call instructions.
- **Link traces and logs.** Trace one transfer through Kafka to each subscriber and receipt, including chunk, S3, retry, replay, and refetch. Design context migration from OpenTelemetry, event sampling, and volume limiting for large files. Enable transition from Grafana to trace and associated logs. Output modes — readable text for operator and structured JSON. For errors, specify role, stage, secure identifier, cause, affected delivery, next attempt, and operator action. Show incident start and end, suppress duplicate messages. Provide examples of normal transfer, coordinator failure, and recovery.
- **Boundaries.** Exclude content, secrets, and sensitive paths. Do not use file identifiers, transfers, and traces in metric labels. Set series and export queue limits. Collector failures should not block delivery. Compare CPU, memory, and time overhead when telemetry is disabled versus enabled.
- **Acceptance.** Two producers, two topics, two groups on one topic, and two members in one group. Verify edges, counter independence, absence of false links, visibility of downtime, lag, and missing instance. For one test failure, identify the path, operation, and recovery via map, trace, and log. Repeat with SQLite FULL and offsets. Attach configurations, graph screenshot, queries, anonymized traces, and tests for secret leakage, row count growth, and collector disablement.

## R7 · receipt and comparison

<a id="r7-1"></a>

### R7.1 · Independent observer

Actual check — `python -B -m unittest discover -s tests/acceptance -p "test_*.py"`. [Event format](../tests/acceptance/README.md), [saturation and seed check](../benchmarks/k48.md).

Depends on R6.8.

- **Input.** R6, [test matrix](../tests/README.md) and [measurement point](../benchmarks/README.md). **Files.** `tests/harness/`, `tests/fixtures/`, `tests/profiles/`.
- **Prepare a deterministic generator, an external observer, and an event format.** Before publication, record an independent manifest with size, hash, identity, and recipients. Mark the appearance of the final name or marker, immediately verify its content, account for late corrections, duplicates, and timeouts. Use unique names during testing of the old client. Store the seed, observation frequency, synchronization method, and clock drift.
- **Verification.** `python3 -m unittest discover -s tests/harness -p "test_*.py"`. Benchmark events include early visibility, repetition, missing to one recipient, and different transmissions with identical names. All intentional violations must be detected. Measure the observer's maximum speed and eliminate sequences with saturation.
- **Deliverables.** Data format, generator and observer outside Franzfer packages, reference report and method to reproduce it by seed.

<a id="r7-2"></a>

### R7.2 · Failures and acceptance of a candidate

Depends on R7.1.

- **Inputs.** R7.1, KFTP/1, failure points R3–R5, platform profiles R6. **Files.** `tests/acceptance/`, `tests/README.md`.
- **Operation.** Link W1–W4, F1–F3, K1–K2, S1–S3, A1–A2 and OS with automated scenarios, including stops before and after transitions from [recovery table](../docs/recovery.md). On each step, write independent outputs verified by broker positions and journal stages. Verify isolation between two recipients and rejection of retry on UNCERTAIN. Reject unknown or missing scenarios. Preserve random sequences for replay.
- **Verification.** `python3 tests/acceptance/run.py --matrix tests/acceptance/matrix.toml --profile .local/acceptance.toml --seed 41`. Zero corrupted outputs and unexplained skips. Zero automatic retries under unchanged logical identity and preserved journal. Match each expected error with the prescribed rejection or verification.
- **Deliverables.** Report by scenario ID and platform, limitations, reproducible sets for each failure. Do not run comparative series on a candidate violating criteria.

<a id="r7-3"></a>

### R7.3 · Preparation of the reference and migration rehearsal

Depends on R7.2.

- **Input.** R7.2, [original kafka-client](../docs/legacy-analysis.md), verified JAR or reproducible build from a synchronized archive. **Files.** `tests/migration/`, `docs/migration.md`. Do not modify the original copy.
- **Operation.** Record ZIP and JAR hashes, JDK version, and anonymized settings. Prepare new topics and groups `franzfer.v1.*`. Compare independent copies of the same set across different input and output directories. On the application blueprint, stop inflow, terminate the old queue, verify issued files against the registry, and mark the ownership change boundary. Start Franzfer only after disabling the old scanner. On rollback, stop Franzfer and re-present to the old system only those proven non-issued originals. Isolate contentious cases. Do not transfer offsets between different protocols.
- **Verification.** `python3 tests/migration/rehearse.py --profile .local/legacy.toml --cases shadow,cutover,rollback,uncertain`. Each file has exactly one responsible route and a confirmed outcome either explicitly recorded or explicitly registered uncertainty. No scanner deletes another's input.
- **Deliverables.** Passport A, route mapping table, switching boundary, rollback procedure, and distribution verification. Mark A and migration as blocked without verified JAR. Proceed only with independent series B/C.

<a id="r7-4"></a>

### R7.4 · Comparison of three variants

Depends on R7.1, R7.2. For A additionally R7.3.

- **Inputs.** R7.1–R7.2, plus the R7.3 environment record for A. **Files.** `benchmarks/runner/`, `benchmarks/profiles/` and local `benchmarks/results/`.
- **Work.** Implement [methodology](../benchmarks/README.md) without adding a generator to production dependencies. A — unchanged Kotlin/JVM, B and C — the same binary with S3, forcibly set to `kafka_only` and `s3_only`. Conduct a pilot, warm-up, series with order permutations by seed, separate standard and emergency runs. Track cost by role, including S3 and brokers. Measure all variants at a single external point. Do not compare Franzfer receipts with internal A counters.
- **Verification.** `python3 benchmarks/runner/run.py --profile .local/bench.toml --variants A,B,C --phase pilot`, then with `--phase main` and `--phase failures`. Explicitly omit A by passing `--variants B,C`. Perform at least five independent repetitions of the main series at the point, verify binary consistency between B/C, ensure no directory, topic, or prefix overlap, account for timeouts and duplicates.
- **Deliverables.** Local primary events and metrics by run_id, test environment profile, coverage matrix, and exception reasons. Do not publish internal addresses, secrets, or file contents.

<a id="r7-5"></a>

### R7.5 · Recommendations and decision on release

The current [Kafka-only solution](../docs/validation/main.md) is limited to the lab. The command `python -B benchmarks/report/build.py --verify` checks the [K48 tables](../benchmarks/k48.md) in the evidence directory. Full cross-profile report and acceptance in the target environment remain separate criteria.

Depends on R7.2, R7.4. For full output, additionally R7.3.

- **Input.** R7.2–R7.4, SLA, resource priority and topology D0. **Files.** `benchmarks/report/`, `benchmarks/summary.md`, `docs/release-checklist.md`.
- **Work.** Calculate useful speed and delays by [formulas](../benchmarks/README.md), verify aggregates with primary events, show jitter and gaps. Exclude invalid series from recommendations, retain reasons in the table. Check for possible thresholds on adjacent sizes and deferred mixed load with `auto`. Without stable gain, keep explicit mode selection. Indicate separately the limitations of language and protocol comparison.
- **Verification.** `python3 benchmarks/report/build.py --input benchmarks/results --verify` and `python3 benchmarks/runner/run.py --profile .local/bench.toml --variants auto --phase validate` when a candidate is at the threshold. Re-running the calculation on the same inputs yields the same tables. Without A, the result is marked as partial. Without a confirmed SLA, do not assign a numerical threshold.
- **Deliverables.** An anonymized summary and links to authorized data, decision per profile, migration status, list of obstacles, and recommendations for transport selection. Do not consider the absence of results as a successful completion. Publishing packages and switching the working context to this card are excluded.
