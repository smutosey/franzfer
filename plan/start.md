# D0 and R1. Environment and first working project

[Plan](../ROADMAP.md) · [Modules](../crates/README.md) · [Candidates in stack](../docs/stack.md)

All commands here and below — future checks. There is no Cargo workspace currently. Version numbers in the library overview are not copied automatically into the lock file. Agreements D0 below apply only for development on synthetic data. Production environment parameters are unknown presently.

<a id="d0-1"></a>

## D0.1 · Local development profile

Depends on — no. Can be assigned to one agent simultaneously with D0.2.

- Take the state of a clean working copy. Record in the future `docs/validation/toolchain.md` the OS version, architecture, available disks, filesystem types, container support, C toolchain, Rust, protoc. Do not output internal service addresses, entire environment variables, and key store contents.
- Check `rustc -Vv`, `cargo -V`, `rustup show active-toolchain`, `cmake --version`, `protoc --version`, `docker version`. List unavailable tools, preparation methods from agreed sources, and owner of missing infrastructure. For Windows, check MSVC and SDK; for Linux, check linker, pkg-config, and headers of the selected TLS library.
- Provide a table of «available / unavailable / not checked» by host and a list of actions. This card's readiness means inventory presence, not full software installation. Do not install global components on user PCs during inventory.

<a id="d0-2"></a>

## D0.2 · Synthetic test environment profile and open solutions

Depends on — no.

Fix named profiles local, windows, linux, kubernetes and target in `docs/validation/profiles.md`. Use the table as initial test conditions. These are educational values for reproducibility; they are not representative of production values.

| Parameter | Development kit |
|---|---|
| Scenario | Sample file route, revision 1, publisher gateway, mandatory recipients archive and crypto, different directories and journals. Both confirm DELIVERED |
| Source and destination | Logging to a temporary file, closing, renaming. One owner, separate directories on one local volume. Unique final names, no replacement allowed. Automatic deletion of the last copy is disabled |
| Kafka | Clean topics on the run. Basic profile with one partition and a separate one with three. For broker loss testing, three brokers, replication factor 3, min ISR 2. Disable compaction. Choose explicit initial positions |
| Sizes | Budget of serialized value 768 KiB, part 512 KiB. First check actual reserve against broker limits. In auto use 16 MiB as test boundary S3, multipart from 8 MiB. For large tests recalculate max_parts, quotas, and free space |
| Rules | Each file is independent. Signature and import result do not simulate agent receipt. Check separately disabled receipts, strict order, and name conflicts. In unconfirmed mode, automatic deletion of the last copy is forbidden |
| Time | For unit tests, virtual clocks. Deadlines, backoff, jitter seed, retry window, and retention must be explicitly set in each integration profile, then verify scenarios before and after the boundary |

For target, compose a registry "parameter → source of confirmation → which check is blocked". Broker and S3 versions, connection matrix, CA and authentication method, volumes and permissions, reverse channel, sizes and SLA, retention periods, mandatory kit requirements, order, marker scheme, the receiving application deduplication rules, RPO/RTO, right to reissue. Unknown values shall be marked as UNKNOWN. Separate signature as part of an indivisible kit and active delivery from multiple nodes exceed the current contract boundaries. If they are mandatory, open a review decision prior to pilot.

Ready when a new agent can select a local profile without production data, and every unknown parameter target has a consequence for access. The absence of a target does not hinder writing and testing code in the test environment.

<a id="r1-1"></a>

## R1.1 · Creating a Cargo workspace

Depends on D0.1. Start with preparing an available Rust toolchain in an isolated environment. If the compiler is missing, prepare manifests; leave the build status unverified until actual run.

- Create root `Cargo.toml`, `rust-toolchain.toml`, packages in `crates/franzfer-{core,wire,state,agent}/` by [module cards](../crates/README.md), common Cargo.lock. Set binary target franzfer for agent. Enable S3 only via flag `s3` in franzfer-agent, default empty. Isolate Windows dependencies through cfg. Do not include SDK in core. Prepare minimal startup with version output, without log creation and network.
- Fix edition, resolver, and minimal verified Rust version after dependency resolution. One integrator modifies the common manifest and lock. Dependencies for subsequent tasks are added as they are used.
- Check `cargo metadata --locked --format-version 1`, `cargo check --workspace --locked --all-targets`, `cargo run -p franzfer-agent --locked -- --version`. Submit the package tree and the version output. Do not add scripts that declare a skipped check as successful.

<a id="r1-2"></a>

## R1.2 · Build checks and dependency boundaries verification

Depends on R1.1.

Create `tools/check/` with a common sequence of checks for Windows and Linux and a launch instruction in `docs/validation/build.md`. Support running outside cloud CI. Check clean builds for both feature sets. Dependency check for S3 becomes substantive after R1.5.

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --locked --all-targets --no-default-features -- -D warnings`
- `cargo test --workspace --locked --no-default-features`
- `cargo clippy --workspace --locked --all-targets --all-features -- -D warnings`
- `cargo test --workspace --locked --all-features`
- `cargo tree -p franzfer-agent --locked --no-default-features -e normal` does not include aws-sdk-s3. For `cargo tree -p franzfer-agent --locked --features s3 -e normal`, it is required after R1.5.

On the test branch, verify that the intentionally red test truly interrupts the check. Submit only the corrected state, commands, and protocol. For network tests, perform a separate explicit launch with verification of the number of executed tests.

<a id="r1-3"></a>

## R1.3 · Isolated test environment and test data

Depends on D0.2. May be executed in parallel with R1.1.

Prepare a reproducible Kafka and S3 start in `tests/lab/` with versions and a local test CA. Lock in image versions and configuration. Resource names include run_id. Generate separate permissions for sender, receivers, and deletion, setting minimal rights. Create test topics, groups, and bucket outside the agent process. Do not use real certificates or accounts.

Submit commands start, probe, stop, cleanup to the README of the test environment and the generator of repeatable files with seed and reference ledger. Verify start from an empty environment, repeated run, and two independent run_id. Verify rejection by a foreign receiver during receipt writing and prohibition of version deletion by a regular reader. Cleanup is allowed only for resources of the current run and must list them prior to deletion. A single-node test environment does not confirm replication fault tolerance.

<a id="r1-4"></a>

## R1.4 · Native Kafka and SQLite chain verification

Depends on R1.1, R1.3.

In `crates/franzfer-agent/tests/probe_kafka.rs` verify producer creation, key and byte sending, group consumption, manual commit, and recovery after restart. Verify TLS with a test CA, failure on incorrect CA, and prohibition of writing to foreign topics. In `crates/franzfer-state/tests/probe_sqlite.rs` verify actual SQLite version under [stack conditions](../docs/stack.md), WAL, FULL, re-opening, and persistence of committed transactions. Verify presence of protoc on the build host.

Run `cargo test -p franzfer-agent --locked --test probe_kafka -- --ignored` in the test environment and `cargo test -p franzfer-state --locked --test probe_sqlite`. Provide exact build capabilities of librdkafka and list of DLL/so, versions, and results by OS. Authentication mechanism failure blocks the corresponding profile.

<a id="r1-5"></a>

## R1.5 · S3 Compatibility Check

Depends on R1.1, R1.3. Align changes to Cargo.lock with R1.4.

In `crates/franzfer-agent/tests/probe_s3.rs` verify endpoint, region, addressing, trusted CA, and absence of requests outside the test environment. Perform conditional PUT and Complete, create a competing entry, verify failure of overwrite, perform HEAD and GET by ID of the old version, list parts, abort, and delete a specific version by separate role. Enable incompatible profile without versions. Save only anonymized results.

Run `cargo test -p franzfer-agent --locked --features s3 --test probe_s3 -- --ignored`. Submit the feature matrix for the product and version. Success on one emulator does not justify claiming support for arbitrary S3. Do not use probe code in production paths.

<a id="r1-6"></a>

## R1.6 · Decision on the applicability of the stack

Depends on R1.2, R1.4, R1.5.

Repeat builds after merging dependencies. In `docs/validation/compatibility.md` record tested OSes, toolchain, C-dependency and TLS versions, test results, known limitations, and required changes to the [stack overview](../docs/stack.md). A reproducible run is required for at least one available Linux or Windows test environment. Untested hosts must be marked separately without claiming support. Full confirmation of each claimed platform is required before release.

If one of the integrations is blocked, open a separate decision on replacement with a reproducible error example. Continue independent wire and kernel checks according to [scheduling rules](../ROADMAP.md), without closing R1 entirely.
