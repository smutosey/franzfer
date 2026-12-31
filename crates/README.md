# Franzfer · Cargo workspace structure

[Overview](../README.md) · [Architecture](../docs/architecture.md) · [Rust Stack](../docs/stack.md)

Workspace includes three libraries and [the executable file franzfer](franzfer-agent/src/main.rs). Commands are provided in [the instructions](../docs/cli.md).

| Package | Contents | Depends on |
|---|---|---|
| `franzfer-core` | Identifiers, routes, policy selection, state transitions, range validation, recovery plans, and receipt decisions | Standard library and value types. Without Tokio, SDK, and SQL |
| `franzfer-wire` | Conversion between [KFTP/1](../protocol/README.md) and verified types, decoding limits, key and version validation | `franzfer-core`, `prost` |
| `franzfer-state` | Migrations, inbox/outbox transactions, deduplication, safe partition position, [recovery](../docs/recovery.md) | `franzfer-core`, `rusqlite` |
| `franzfer-agent` | CLI and service, task dispatcher, reading `franzfer.toml`, file system adapters, Kafka, S3, telemetry and OS, sending and receiving | All three libraries |

Internal boundaries are defined by operations. The sender captures an immutable snapshot. Transport publishes and returns confirmation. The object store creates a version, reads a version, and clears versions by role. The output publishes the prepared file without replacement. The journal accepts an atomic transition with an expected previous state. The kernel returns decisions, and side effects are executed by the agent. Network request does not hold the DB transaction.

## Build rules

- The `s3` flag enables the AWS SDK. A build without it rejects S3 route configurations to file capture. Silent transport switching is disallowed.
- Adapters remain modules `franzfer-agent` until independent usage appears. Metrics and logging are shared. Platform code is isolated in the `os` module.
- Generated Protobuf types remain inside `franzfer-wire`. Schema location — [protocol/](../protocol/README.md), for reference vectors — [tests/](../tests/README.md). [Load generator](../benchmarks/README.md) is not part of the agent dependency.
