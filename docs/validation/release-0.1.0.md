# Franzfer 0.1.0 verification

Local evaluation on 31 December 2026. Use the [release notes](../../CHANGELOG.md) for setup and upgrade guidance. This is a Kafka build with SQLite FULL by default. Both native packages enable the external Valkey TLS client and disable S3. The [CI scripts](../ci.md) were run locally with tag inputs `GITHUB_REF_TYPE=tag` and `GITHUB_REF_NAME=v0.1.0`.

## Local checks

The [results and package hashes](release-0.1.0.json) record local runs of the [Windows checks](../../tools/check/windows.ps1) and [Linux checks](../../tools/check/check.sh) using Rust 1.101.0. Formatting and Clippy with warnings denied passed. Each table cell sums **passed / failed / ignored** from 27 Cargo result lines. Profiles overlap. The all-features build checks compilation and tests for optional features. Only the Kafka profile was packaged.

| Platform | No default features | All features |
|---|---:|---:|
| Windows x64 | 265 / 0 / 13 | 284 / 0 / 21 |
| Linux x64 | 268 / 0 / 13 | 287 / 0 / 21 |

A clean source export passed the [wire fixture check](../../tests/wire/generate.py) and all 19 [snapshot tests](../../tools/release/test_snapshot.py). Linux checks ran in the local Docker builder on Debian 12.15. Windows checks used native MSVC. Both used local dependency caches. Packaging used `--release --locked --no-default-features --features valkey-tls`.

## Installation and delivery

1. **Debian.** Installed the [DEB](../../deploy/linux/build-deb.sh) in a disposable container with networking disabled. Checked the system user, directory permissions, service unit, installed version and example with `check-config` as `franzfer`. The installed executable SHA-256 matches the final build in the [JVM run data](../../benchmarks/evidence/review-many.jsonl).
2. **Windows.** Extracted the ZIP, verified the package manifest and ran the included receiver configuration through `check-config`. All 19 [installer checks](../../deploy/windows/test-offline.ps1) passed in an unelevated PowerShell session with `-WhatIf`, including Unicode paths, DLL validation, ACL planning, invalid journals and overlapping directories. The ZIP requires the x64 Visual C++ runtime (`VCRUNTIME140.dll`).
3. **Windows to Windows, receipts on.** Ran the [Kafka integration test](../../crates/franzfer-agent/tests/kafka_e2e.rs) separately with a new three-partition route on the local mTLS broker. The release executable matched the ZIP by SHA-256. Two subscribers each received three files. The test inspected Kafka records, verified targeted replay and found no duplicate after restart.
4. **Debian to Windows, receipts off.** Adapted the bundled [sender](../../deploy/linux/franzfer.toml.example) and [receiver](../../deploy/windows/franzfer.toml.example) to a fresh route with three partitions, local certificates, broker and paths. Ran `init` and `run --once` on each side. The Linux service user sent files of 0, 257 and 1,048,593 bytes. Byte `i` was `i % 256` starting at zero. The extracted Windows receiver delivered all three with matching SHA-256. After pickup and restart the only directory entry was the ownership marker `.franzfer.lock`. The initial check for a completely empty directory flagged this marker. Rechecking for payloads confirmed zero repeated files.

The packages were refreshed after the local CI runs to include the final Debian sender example and Windows instructions. Version and configuration checks passed on the final packages. Package refreshes preserved the executable hashes.

## Scope

- [Windows](../../deploy/windows/README.md) has no verified directory flush barrier for power loss. An installer dry run does not exercise the Service Control Manager. Check runtime DLLs, permissions, service startup and shutdown on the destination system.
- [Debian](../../deploy/linux/README.md) installation was tested in a disposable Debian 12.15 build container with dependencies already installed. Systemd boot and automatic restarts were outside this test.
- Offline configuration checks cover syntax and feature availability. They do not authenticate to an external Valkey server or verify broker ACLs. See [separate Valkey results](valkey.md).
- The [JVM comparison](../../benchmarks/review-many.md) is historical performance evidence for the Linux executable. It does not measure Windows performance.
- Local packages are unsigned. SHA-256 checks detect differences from the supplied manifest. Verify the origin of the manifest separately. Hosted checks are recorded below.

## GitHub Actions

The original 0.1.0 evaluation build passed branch push checks and manual packaging on 31 December 2026 UTC. The per-profile totals above matched the hosted logs on Ubuntu 24.04 and Windows Server 2022. These historical artifacts predate the public source snapshot. The original runs are private. For the current revision, see [Franzfer Actions](https://github.com/smutosey/franzfer/actions/workflows/ci.yml).

Both downloaded ZIP digests matched GitHub's artifact metadata. All members listed in each `SHA256SUMS` matched. The workflow retains artifacts for 14 days. The hosted archives and the local distribution have separate checksums.

| Runner | ZIP SHA-256 | Checked file | File SHA-256 |
|---|---|---|---|
| Linux | `832246062838c0e21db2900e536679e23cbe132d7ade3fc955b4e22dffc75947` | `franzfer_0.1.0_amd64.deb` | `5b5f89dcbe92884e5a063d4b705ca37883681424eb2f96cbac970f28a597a690` |
| Windows | `71992357f01e5db193890a53d134ae289bc740c4c178506f494f2f60da67e022` | `franzfer.exe` | `10742c87c9cac7af0127fe873f771a527acfd1f87b4b4675766cc35e0448e9e0` |

- Extracted the DEB in Ubuntu on WSL2. Its files, modes and installation scripts matched the locally installed and tested DEB. Ran the binary and validated its packaged example without installing it on the host.
- Ran the extracted Windows executable and validated the receiver example. Both platforms reported `franzfer 0.1.0 (KFTP/1, s3=off)`. These smoke checks did not register a service or contact a broker.
