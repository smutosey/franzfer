# Kafka-only platform decision

[Board](../../plan/board.md) · [Native probe results and dependency lists](../../benchmarks/evidence/k59-native.json) · [Workspace checks](../../benchmarks/evidence/k59-checks.json)

## R1.4 · Native Kafka and SQLite

The [Kafka probe](../../crates/franzfer-agent/tests/probe_kafka.rs) used a fresh topic per OS on the existing smokec broker. Both systems produced a keyed record over mutual TLS, checked the bytes, committed manually and read back the next offset using a new consumer. Both rejected a write by the reader identity. Fetching metadata with the wrong trust file failed. This last assertion checks failure, without distinguishing the TLS library's detailed reason.

The [SQLite probe](../../crates/franzfer-state/tests/probe_sqlite.rs) verified WAL, synchronous FULL, foreign keys and a committed claim after reopening. The [build script](../../crates/franzfer-wire/build.rs) uses vendored protoc. Each platform passed the two explicit probes separately from the workspace suite.

| Component | Windows x86_64 MSVC | Linux x86_64 GNU on Docker Desktop WSL2 |
|---|---|---|
| Rust / protoc | 1.101.0 / 36.2 | 1.101.0 / 36.2 |
| CMake | 3.20.21032501-MSVC_2 | 3.25.1 |
| librdkafka / SQLite | 2.16.0 / 3.55.0 | 2.16.0 / 3.55.0 |
| OpenSSL evidence | 4.1.1 vendored build header | 3.0.22 builder library |
| Binary inventory | dumpbin /dependents on Kafka debug executable | ldd on Kafka release executable |

[Native output](../../benchmarks/evidence/k59-native.json) lists all reported librdkafka features and dynamic dependencies. The Linux probe reported Snappy and the Windows probe did not. The Kafka tests used TLS only. A SASL capability flag does not verify authentication against an external identity provider. The listed builds do not validate enterprise certificate policy, Windows installer prerequisites or a production Linux image.

## Reproduction

Use an isolated test topic and group per platform, a sender identity with write access, a reader identity with read and group access and no write access. Set FRANZFER_LAB to the local JSON profile with the appropriate certificate paths. Use [the test lab](../../tests/lab) and [the Linux builder](../../tools/check/linux.ps1) or [Windows build environment](../../tools/dev.ps1).

```sh
cargo test --locked --offline --no-default-features -p franzfer-state --test probe_sqlite -- --nocapture
cargo test --locked --offline --no-default-features -p franzfer-agent --test probe_kafka -- --ignored --nocapture
```

## R1.6 · Scope of the decision

Keep the [locked stack](../../Cargo.lock) for local Kafka-only development on both tested platforms. A separate [target profile](profiles.md) must still validate required authentication, service ownership, storage and packaging before release. S3 acceptance is deferred. This decision covers local Kafka development only.
