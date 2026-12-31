# Franzfer · Integration build results

For 0.1.0, use the [release verification record](release-0.1.0.md). The following results refer to earlier builds.

## 30 December 2026 · renaming to Franzfer

Formatting completed, Clippy with warnings treated as errors and Cargo tests run with `--locked`. In the table, the sums of `passed` and `ignored` are presented per 24 lines of `test result` profile. In all four runs, the sum of `failed` is zero. Two profiles include shared tests.

| Platform | Kafka, passed / skipped | S3, passed / skipped | Local journals |
|---|---:|---:|---|
| Windows | 65 / 2 | 72 / 8 | `target/franzfer-kafka.log`, `target/franzfer-s3.log` |
| Linux | 63 / 2 | 70 / 8 | `target/franzfer-linux.log` |

Verified [configuration selection](../../crates/franzfer-agent/tests/cli.rs), [KFTP/1](../../tests/wire/README.md) on 65 vectors and 6 sequences, 7 snapshot checks and 5 Linux scenario tests. The Protobuf schema, vectors, and SQLite migrations match the version prior to renaming.

In [the test suite](../offline.md) checksums were verified. Images `franzfer:qa-kafka` and `franzfer:qa-s3` passed `--version` and `check-config` without network access, with read-only access to the root filesystem. Helm passed `lint` and rendering modes `stopped`, `init`, and `run`. In this run, services were not installed, Kubernetes deployments and end-to-end delivery to production environments were not performed.

## Franzfer Check Logs Archive

Earlier lab runs use normalized project labels. Recorded hashes refer to the original artifacts. See [current CI](../ci.md) for a fresh build.

## 30 December 2026 · group commit and Kafka window

[Comparison and test conditions](../../benchmarks/grouped.md) · [New parameters](../cli.md). Summarized in local logs, passed and ignored tests are grouped by 24 test lines per configuration. Test errors are absent. Skipped tests are not counted as passed.

| Log | Basic, passed / skipped | S3, passed / skipped |
|---|---:|---:|
| Linux `.local/window-ci.log` | 62 / 2 | 69 / 8 |
| Windows `.local/windows-grouped.log` | 64 / 2 | 71 / 8 |

Linux passed [formatting, Clippy, and tests](../../tools/check/check.sh), a release was built from S3. In Windows [both configurations were verified](../../tools/check/windows.ps1), the artifacts from this verification are located in `target/windows-grouped`. Bootload measurements were conducted on Linux. Previous release archives were not rebuilt.

## 30 December 2026 · parallel reception and S3

The local logs `.local/parallel-ci.log` and `.local/windows-parallel.log` summarize passed and ignored test results by configuration across 24 reports. No test errors are present.

| Platform | Basic, passed / skipped | S3, passed / skipped |
|---|---:|---:|
| Linux | 57 / 2 | 62 / 8 |
| Windows | 59 / 2 | 64 / 8 |

Both Windows builds passed configuration check. In `.local/check-small-1k.log` five test scenarios were run, the observer checked 1000 × 10 240 bytes and detected a control duplicate without transport. [Delivery results in Linux, binary hashes and SIGKILL](../../benchmarks/parallel.md). Archives of previous builds were not updated.

## Previous checks

[Board](../../plan/board.md) · [Agent Commands](../cli.md) · [Scenarios](../../benchmarks/runner/README.md)

In the local environment, we use Rust, librdkafka, SQLite, and optionally the AWS SDK S3. Both transports have passed testing on synthetic files. Exact versions are fixed in [Cargo.lock](../../Cargo.lock). For the target environment, open questions remain at [open questions](profiles.md).

| Verification | Without S3 | S3 |
|---|---:|---:|
| Linux x86_64 in Docker Desktop on WSL2 | 31 successfully, 2 skipped | 34 successfully, 7 skipped |
| [Windows x64 MSVC](../../deploy/windows/validation.md) | 33 successfully, 2 skipped | 36 successfully, 7 skipped |

For Linux, the [check script](../../tools/check/check.sh) is used. In PowerShell from the root of the project with Docker Linux, commands are executed

```powershell
docker build -t franzfer-dev:local -f tools/check/Dockerfile .
./tools/check/linux.ps1 -Command 'bash tools/check/check.sh && cargo build --locked -p franzfer-agent --features s3'
```

Images are built once. In the local log `.local/final-ci.log`, passed and ignored test results are summarized separately for each profile. Both profiles include common tests. No errors occur. Standalone checks are disabled in regular CI. Separate checks were performed for [S3](tasks/R5.3.md) and [delivery to two groups](../../crates/franzfer-agent/tests/kafka_e2e.rs). Local logs `.local/final-e2e.log` and `.local/win-e2e2.log` show 4 files × 2 receivers = 8 deliveries and restarts without redelivery. Metrics from a single run do not guarantee the absence of duplicates during all failures.

For operation, a single route owner with fixed Kafka partitions is still required. Inter-node locking is provided by the environment. There is no confirmation of operation on target S3, under real SCM and systemd, or on Kubernetes with volume migration. Test packages and images may lag behind sources. Before release, candidate reassembly, recovery testing, and [failure matrix](../../tests/README.md) are required.


## Validation of combined transaction READY and OUTPUT_INTENT

Sum of passed tests across two profiles in [Linux](../../tools/check/check.sh) is 52 without S3 and 55 with S3. In [Windows](../../tools/check/windows.ps1) it is respectively 54 and 57. In each environment, 2 and 8 tests requiring external stands were skipped. Local logs .local/ready-ci.log and .local/windows-ready.log. Windows builds are placed in target/windows-ready. The previous perf suite was not updated. [Release tests on two engines](../../benchmarks/engines.md).

## Check directories after general run

After these series, early directory compatibility checks and replacement prohibition during moves in Windows were added to the [file adapter](../../crates/franzfer-agent/src/fs.rs). In Windows, after `. ./tools/dev.ps1`, all three tests `cargo test --locked -p franzfer-agent --bin franzfer fs::tests` passed (local journal `.local/win-fs.log`). For Linux, three fs::tests were run with S3, clippy, and the [separate test of different volumes](../../tools/check/storage.sh). Both init variants on different devices refused before journal creation. The control file remained intact. Reproduction in a one-time build container without a running broker

```powershell
./tools/check/linux.ps1 -Command 'cargo build --locked -p franzfer-agent --features s3 && bash tools/check/storage.sh'
python -B benchmarks/runner/test_scenarios.py
```

[Scenario tests](../../benchmarks/runner/test_scenarios.py) verify the mandatory load flag, sizes without generating large files, independence of the working copy, and failure upon cache corruption. Both checks passed. After changes to the file adapter, the repeated A/B/C series was not conducted.



## Checks after optimization

In journal `.local/series-ci.log`, the Linux test results by the same lines show 41 successful and 2 missed without S3, 44 successful and 7 missed with S3. Both profiles passed fmt and Clippy. [journal and ACK rollback](../../crates/franzfer-state/tests/journal.rs), [a unified transaction of snapshot and plan](../../crates/franzfer-state/tests/captured_plan.rs), [five sender stops](tasks/R3.12.md), and [archiving](tasks/R3.9.md) are included. Four tests from [scenarios](../../benchmarks/runner/test_scenarios.py) passed in Linux. Commands for retry check

```powershell
./tools/check/linux.ps1 -Command 'python3 -B benchmarks/runner/test_scenarios.py && bash tools/check/check.sh && cargo build --release --locked -p franzfer-agent --features s3'
```

[Performance profile](../../benchmarks/performance.md) divides pilot, load testing, and re-run. Detailed reports contain the SHA-256 of a specific binary file that participated in this measurement.



With group file capture in `.local/group-ci.log`, 43 tests were run without S3 and 46 with S3, 2 and 7 standalone checks were skipped respectively. In [four plan tests](../../crates/franzfer-state/tests/captured_plan.rs) collisions and recovery were verified, including batch recording. On Windows, prior to group capture, 15 binary file tests were run separately with flags `--bin franzfer` without S3 and with `--features s3` (re-run after source version synchronization, `.local/perf-win-s3-final.log`).



After adding metrics and verifying missing parts, the final build passed `tools/check/check.sh` and the Linux release build with S3. In `.local/integrity-ci.log` there were 44 successful tests without S3 and 47 with S3, skipping respectively 2 and 7 integration checks. In Windows, the binary tests `cargo test --locked -p franzfer-agent --bin franzfer` with `--no-default-features` and `--all-features` each passed 16 checks (local logs `.local/integrity-windows--*.log`). In each of the four variants, test [skipped 58 parts](../../benchmarks/integrity.md) passed.



## perf integration artifacts

On Windows, the full [check script](../../tools/check/windows.ps1) was run in offline mode with packaging. The sum of passed entries in `.local/windows-perf.log` was 46 without S3 and 49 with S3, skipped 2 and 7 respectively. Debug Windows builds are placed in target/windows-perf. The Linux release with S3 support for [checking two subscribers](tasks/R3.9.md) has SHA-256 `9aa288eac31307964fa45f74360dee90f9b8a88ec32162827c249287fa7d9a3c`. Both Linux builds are packaged into DEB. Each DEB is extracted into a temporary directory, the binary is matched against the original via cmp, and the check-config command is executed. [Test suite and manifest](../offline.md). Installation of these packages into the target system was not verified.



Final Windows CI for the perf suite used parameters from [the previous MSVC profile](../../deploy/windows/validation.md), output directory target/windows-perf. The old client is not included in the packages for Linux and Windows. To reverify [journal calibration](../../benchmarks/evidence/journal.csv), use [instructions](../../benchmarks/performance.md).
