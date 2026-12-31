# Franzfer release notes

## 0.1.0 · Kafka evaluation build

Use the [Windows x64 ZIP](deploy/windows/README.md) or the [Debian 12 amd64 package](deploy/linux/README.md) to evaluate file delivery on a private Kafka route. Both packages include the external Valkey TLS client. S3 is disabled. See the [verification record](docs/validation/release-0.1.0.md) for the scope of local testing.

### What ships

- [KFTP/1](protocol/README.md) transfers empty, inline and multipart files. Each subscriber has its own delivery history. The receiver verifies content before exposing a complete file.
- The [main profile](docs/validation/main.md) uses Kafka, SQLite FULL and a same-volume move. [Archiving](docs/archive.md), [empty-file filtering](docs/empty-files.md) and [receipts](docs/retention.md) are configurable.
- [Multiple senders and receivers](docs/routes.md) can share one configuration. Each instance owns its directories and state. [Metrics, logs and traces](docs/observability.md) identify routes and instances.
- [Recovery](docs/recovery.md) covers interrupted transfers and resumable targeted retries on Kafka with SQLite FULL. Keep the sender spool with the journal. [Offsets mode](docs/state-backends.md) can deliver a file again after a crash.

### Before first use

The [Debian sender](deploy/linux/franzfer.toml.example) and [Windows receiver](deploy/windows/franzfer.toml.example) use the same sample route. For multiple instances, start with the [route example](deploy/examples/routes.toml). Replace the broker, certificates, identities and paths. Publish inputs with an atomic rename. Run `check-config` before `init`. Initialize only fresh state. Leave `.franzfer.lock` in the exchange directory when collecting received files.

The example sets `receipts = false`. Omitting the setting preserves the compatibility default of enabled receipts. Without receipts, plan for [retained sender files](docs/retention.md#routes-without-receipts) and monitor the quota. A Kafka acknowledgement alone cannot prove that a downstream application picked up the file.

### Upgrading an evaluation route

Stop all owners and back up the complete instance before opening existing state. Opening a supported older SQLite journal upgrades it to schema 5, even during diagnostics. Follow the [upgrade and rollback procedure](docs/recovery.md#upgrading-an-existing-sqlite-route). A [namespace change](docs/cli.md#kafka-namespace-migration) or [move from the JVM client](docs/migration.md) needs a separate cutover.
