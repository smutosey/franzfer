# Archive check of Franzfer on Windows x64

Here are the file names and variables as of the test run. For a new build, use [Franzfer instructions](README.md) and [current test environment parameters](../../crates/franzfer-agent/tests/support/README.md).

## Local CI

Build environment — PowerShell 7.6.1, Rust 1.101.0 x86_64-pc-windows-msvc, MSVC 14.29, CMake 3.20 with Visual Studio 16 2019 generator. Rebuild commands from the project root in Developer PowerShell x64 with accessible dumpbin and cached Cargo. A new directory is required for re-packaging.

```powershell
. ./tools/dev.ps1
$env:CARGO_TARGET_DIR = 'target/r2'
$env:OPENSSL_DIR = (Resolve-Path 'target/debug/build/openssl-sys/3302670bb44baf3e/out/openssl-build/install/Program Files/OpenSSL').Path
$env:OPENSSL_ROOT_DIR = $env:OPENSSL_DIR
$env:CMAKE_PREFIX_PATH = $env:OPENSSL_DIR
$env:OPENSSL_NO_VENDOR = '1'
$env:OPENSSL_STATIC = '1'
./tools/check/windows.ps1 -Offline -ArtifactDirectory target/windows
```

The build identifier path applies only to this host. The run previously used a statically built OpenSSL. To verify from scratch in a new process without OpenSSL overrides, execute `./tools/check/windows.ps1 -Fresh`. A clean build was not verified in this run.

[The scenario](../../tools/check/windows.ps1) runs fmt, Clippy with warnings disabled, tests the workspace, and builds for both variants, then verifies the dependency tree. For `check-config` it substitutes the absolute Windows directory into [the template](../examples/franzfer.toml). The journal of the current host is `.local/windows-ci-final.log`.

The scenario ended with code 0. Results are obtained by summing the passed and ignored counters in the `test result` lines of each variant before version output. In both cases, 0 errors, both SCM tests passed. No LNK4098 in the journal.

| Debug package | Have passed | Skipped | Version | check-config |
|---|---:|---:|---|---|
| `target/windows/franzfer-kafka` | 33 | 2 | franzfer 0.1.0 | configuration OK |
| `target/windows/franzfer-s3` | 36 | 7 | franzfer 0.1.0 | configuration OK |

After packaging, the version and configuration from both directories were rechecked, all SHA256SUMS were verified via Get-FileHash. VCRUNTIME140.dll is present in the imports of dependencies.txt in both files. Verification on a clean VM without development tools remains a separate task.

## Linking and stack

`dumpbin /directives` showed MSVCRTD in the original debug build of rdkafka.lib and MSVCRT in sqlite3.lib. After configuring opt-level for rdkafka-sys in [Cargo.toml](../../Cargo.toml), the rebuilt library uses MSVCRT. Warnings LNK4098 were not suppressed.

First hybrid test run ended with code 0xc00000fd upon gateway delivery in debug profile, see `.local/win-e2e.log`. [MSVC Build](../../crates/franzfer-agent/build.rs) reserves 8 MiB stack for the binary. Header check `dumpbin /headers target/r2/debug/franzfer.exe` showed 800000 in hexadecimal (8 × 1024 × 1024 bytes). [SCM Working Flow](../../crates/franzfer-agent/src/windows.rs) explicitly receives the same reservation.

## Hybrid delivery

On the isolated winqa test environment after the first failure, seven records remained in topic data section 0. For test groups archive and crypto, before re-running manually, the boundary 7 was confirmed. Both receipt boundaries remained zero. [Test](../../crates/franzfer-agent/tests/support/README.md) checked alignment of upper positions and confirmed boundaries prior to sending. This was a test of a new transmission from a known position. Recovery of a broken transmission was not verified by this run.

```powershell
$env:FRANZFER_LAB = (Resolve-Path .local/lab/winqa/profile.json).Path
$env:FRANZFER_E2E_S3 = '1'
$env:FRANZFER_E2E_STARTS = '{"franzfer.v1.data.packages":[7]}'
cargo test --locked --offline -p franzfer-agent --features s3 --test kafka_e2e -- --ignored --test-threads=1 --nocapture
```

The command records the parameters of a completed run. Remove FRANZFER_E2E_STARTS for an empty profile. After a successful run, previous positions are no longer applicable.

One successful test is recorded in `.local/win-e2e2.log` lasting 34.51 s. Four files for two receivers yielded eight deliveries. [Scenario](../../crates/franzfer-agent/tests/kafka_e2e.rs) includes a retry run and address-based replay of the S3 archive link with receipt verification and absence of duplicate delivery.

## Check boundaries

Tests `windows::tests` verify SCM transitions and failure on relative path configuration. The installer was verified only with `-WhatIf`. Host service registration, ACL application, stop-and-reboot under load, signing, and release build were not performed.
