# Check KFTP/1

[Schema](../../protocol/kftp/v1/kftp.proto) · [Rust](../../crates/franzfer-wire/tests/golden.rs) · [R2 Results](../../docs/validation/tasks/R2.md)

[The generator](generate.py) creates synthetic records manually by tag numbers, without Protobuf. [The Python decoder](check_vectors.py) compiles the schema via grpcio-tools, validates the structure before parsing and uses Python Protobuf. It does not invoke Rust code. Both decoders read [the same set](vectors.json). Each record specifies a Kafka topic, a binary key and a value in hex, the result, and, for correct recording, an example serialization with expected values of known fields. Field order and presence of optional extensions may vary.

## Setup

In Windows, from the repository root prepare an isolated Python 3.12 environment. For a closed test environment, download packages in advance in the approved environment with the same platform and interpreter version. Example for a local directory `.local/wheels`:

```powershell
python -m pip download --only-binary=:all: --dest .local/wheels -r tests/wire/requirements.txt
python -m venv tests/wire/.venv
tests/wire/.venv/Scripts/python -m pip install --no-index --find-links .local/wheels -r tests/wire/requirements.txt
```

The load command requires access to the configured index. For the following steps, a local Rust toolchain and all dependencies from Cargo.lock must be available.

## Recheck without network

```powershell
. ./tools/dev.ps1
$python = 'tests/wire/.venv/Scripts/python.exe'
$env:FRANZFER_WIRE_EXPORT = Join-Path $PWD 'target/r2/export'
& $python tests/wire/generate.py --check
cargo test --locked --offline -p franzfer-core --test transfer_bounds
cargo test --locked --offline -p franzfer-wire
& $python tests/wire/check_vectors.py --rust $env:FRANZFER_WIRE_EXPORT
Remove-Item Env:FRANZFER_WIRE_EXPORT
```

On Linux use `tests/wire/.venv/bin/python` and pass the Cargo absolute path to `FRANZFER_WIRE_EXPORT`. Without `--rust` Python checks the original payload. With the flag it additionally reads all valid messages written in Rust. The test compares the field contents after decoding. To regenerate in case of synchronized contract changes, run `python tests/wire/generate.py` without the check flag and review the payload changes.

Individual vectors do not constitute a single stream. The set `sequences` defines the order of parts for build verification. `large_begin` checks arithmetic in declaring a large file without creating its content.
