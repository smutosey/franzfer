# Building Franzfer on GitHub

The [Franzfer workflow](../.github/workflows/ci.yml) runs on GitHub-hosted Linux and Windows x64 runners. It uses read-only repository access. [Checkout](https://github.com/actions/checkout/tree/3d3c42e5aac5ba805825da76410c181273ba90b1) does not retain Git credentials. Both actions are pinned to commit IDs.

| Event | Checks | Retained output |
|---|---|---|
| Branch push or pull request | Both platforms | Job logs |
| Manual run on a branch | Both platforms and Kafka release builds | Debian and Windows artifacts |
| Push of a `v*` tag or manual run on a tag | Same as manual branch run, plus exact tag validation against `franzfer --version` | One artifact per successful platform |

Use **Actions → Franzfer → Run workflow** on a branch to rehearse packaging. For a version such as `0.1.0`, the tag must be `v0.1.0`. Require both checks to pass on the same commit before using any artifact. Each platform uploads independently through [upload-artifact](https://github.com/actions/upload-artifact/tree/cf430e030ddbb5b0abf93d22962f4752f3646cd9) with 14-day retention. The workflow never publishes a GitHub Release, pushes an image, signs files or deploys a service.

See [current runs](https://github.com/smutosey/franzfer/actions/workflows/ci.yml) and [historical 0.1.0 verification](validation/release-0.1.0.md#github-actions) for package checksums and test coverage.

## What the checks cover

Both platforms use [the pinned Rust toolchain](../rust-toolchain.toml) and the committed dependency graph in [Cargo.lock](../Cargo.lock). They check formatting, reject Clippy warnings, run workspace tests with no default features and all features, and check the optional SDK dependency boundary. Linux also checks the generated wire fixtures, snapshot recovery, the migration rehearsal, the delivery observer and offline benchmark reports. These checks use synthetic files or recorded measurements and do not start a broker. Windows builds both debug binaries and validates a sample configuration. External services, secrets, live Kafka tests and production storage are outside the workflow. A clean runner needs network access to download build tools and dependencies.

The 0.1.0 packaging steps build Kafka with `--no-default-features --features valkey-tls`. They require `s3=off` in the release binary's version output and run `check-config` with an external Valkey TLS endpoint and CA path. This tests offline configuration support. It does not open a TLS connection, validate certificates or change the default SQLite FULL journal. The Windows package includes a [single receiver example](../deploy/windows/franzfer.toml.example) checked with the packaged executable. The Windows service installer still requires an initialized SQLite journal.

## Reproduce the checks

On Linux with Python 3.11+ and Docker, run from the repository root. The [builder](../tools/check/Dockerfile) uses Debian Bookworm. Keep its Rust version aligned with `rust-toolchain.toml`.

```bash
python3 tests/wire/generate.py --check
python3 -B -m unittest discover -s tools/release -p test_snapshot.py
docker build -f tools/check/Dockerfile -t franzfer-ci .
out=$(mktemp -d)
docker run --rm -v "$PWD:/work:ro" -v "$out:/out" -e PACKAGE=true \
  -e GITHUB_REF_TYPE=branch -e GITHUB_REF_NAME=local \
  franzfer-ci bash .github/ci/linux.sh
(cd "$out" && sha256sum --check SHA256SUMS)
```

On Windows x64, use PowerShell 7.3+, rustup, Visual Studio C++ build tools, CMake and Perl. Run in a new shell at the repository root.

```powershell
./tools/check/windows.ps1
$env:RUNNER_TEMP = (New-Item -ItemType Directory -Path (Join-Path $env:TEMP (New-Guid))).FullName
$env:GITHUB_REF_TYPE = 'branch'
./.github/ci/windows.ps1
Get-Content "$env:RUNNER_TEMP/package/SHA256SUMS"
```

The [Linux job](../.github/ci/linux.sh) packages a [Debian 12 amd64 DEB](../deploy/linux/README.md). The [Windows job](../.github/ci/windows.ps1) packages the [MSVC executable, installation script, instructions and DLL inventory](../deploy/windows/README.md). Both Kafka packages enable the `valkey-tls` client feature for optional external journals and verify SHA-256 manifests. Neither package installs a Valkey server. A manifest in the same archive can detect corruption but does not authenticate the publisher.
