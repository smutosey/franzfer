<h1>
  <picture>
    <source media="(max-width: 700px)" srcset="brand/cover-compact.svg">
    <img src="brand/cover.svg" width="100%" alt="Franzfer — Moves files. Travels light.">
  </picture>
</h1>

<p align="center">
  <a href="docs/validation/main.md"><img src="docs/images/build.svg" alt="Test build"></a>
  <a href="Cargo.toml"><img src="docs/images/rust.svg" alt="Rust 2024 edition"></a>
  <a href="protocol/README.md"><img src="docs/images/protocol.svg" alt="Kafka File Transfer Protocol (KFTP/1)"></a>
  <a href="docs/state-backends.md"><img src="docs/images/journal.svg" alt="SQLite FULL journal"></a>
  <a href="docs/validation/build.md"><img src="docs/images/platforms.svg" alt="Tested on Linux and Windows"></a>
</p>

<p align="center"><strong>Low-memory file transfer over Kafka</strong></p>
<p align="center">
  <a href="#try-a-route">Quick start</a> ·
  <a href="#how-files-move">How it works</a> ·
  <a href="#performance">Benchmarks</a> ·
  <a href="#kubernetes-sidecar">Sidecar</a> ·
  <a href="deploy/README.md">Deploy</a> ·
  <a href="#project-guide">Docs</a>
</p>

Publish a file once. One Franzfer client can archive it while another hands it to a processing application. Each reads at its own pace, using a separate Kafka consumer group. Your application only needs a directory.

**A final filename means the file is complete.** With the standard move profile, Franzfer assembles and verifies the file privately before making its name visible. A directory watcher can open it immediately.

[**1,000 × 1 MiB in 23.19 s**](#performance) · **20.9 MiB** sender peak RSS · **51.4 MiB** receiver peak RSS. One local Kafka run with mutual TLS, SQLite FULL and one receiver.

> [!IMPORTANT]
> **Franzfer 0.1.0 · Lab evaluation.** Start with Kafka, SQLite FULL and move on delivery. Read the [0.1.0 release notes](CHANGELOG.md) and [local and hosted verification report](docs/validation/release-0.1.0.md). Review [recovery limits](docs/validation/rust-review.md), [security notes](docs/validation/security-review.md) and [site checks](plan/optional-validation.md) before deployment. S3 work is paused.

Franzfer [connects to Kafka over TLS](crates/franzfer-agent/src/kafka.rs) with a CA certificate, client certificate and private key. Configure the broker to require client authentication and restrict each identity to its [topics and consumer groups](protocol/README.md). File size and SHA-256 checks protect transfer integrity. If required, the source application encrypts files for confidentiality and signs them for origin verification before handing them to Franzfer.

## How files move

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/images/kafka.svg">
  <img src="docs/images/kafka.gif" width="100%" alt="One Franzfer client sends a file through Kafka. Two Franzfer clients verify independent copies for archiving and processing.">
</picture>

### From a file to Kafka records and back

Franzfer implements the [Kafka File Transfer Protocol (KFTP)](protocol/README.md). Version 1 (KFTP/1) defines how the sender encodes a file as Kafka records and how each receiver reconstructs and verifies it.

1. **Capture.** Close the file and rename it into the input directory. The sender moves it into [private storage](crates/franzfer-agent/src/fs.rs#L406-L411) and computes its size and SHA-256.
2. **Split.** If the encoded file and its metadata fit in `max_record_bytes` (768 KiB by default), the sender writes one `Inline` record. Otherwise it sends `Begin` with the manifest, numbered `Chunk` records in order, then `End` with the count and digest. Each chunk carries up to `chunk_bytes` (512 KiB by default). Only the last can be shorter.
3. **Reassemble.** Each receiver tracks the parts for that publication in private storage. It checks that every part is present and verifies the total length and SHA-256. An incomplete transfer stays out of the final directory.
4. **Publish the filename.** On the same filesystem, [Linux renames without replacement and Windows creates a hard link](crates/franzfer-agent/src/fs.rs#L251-L270) to the finished file before removing its private name. An existing destination blocks publication. This handoff applies to one file at a time. It does not confirm that an application processed it.

For example, **1 MiB becomes four records on one partition** with the [standard settings](crates/franzfer-agent/src/settings.rs#L140-L141).

```text
Begin (size, SHA-256, 2 parts) → Chunk 0 (512 KiB) → Chunk 1 (512 KiB) → End
```

[Sender](crates/franzfer-agent/src/send.rs) · [Receiver](crates/franzfer-agent/src/assembly.rs) · [Recovery and duplicate handling](docs/recovery.md)

### Kubernetes sidecar

Run Franzfer alongside an application that already watches a folder. The [example Pod](deploy/sidecar/pod.yaml) gives the application access to the exchange directory while the sidecar owns the private state and Kafka credentials. Use one active owner per route and keep state and exchange on the same persistent filesystem. [Sidecar setup and storage checks](deploy/sidecar/README.md)

<details>
<summary>Optional S3 storage · development paused</summary>

The [optional `s3` feature](crates/franzfer-agent/Cargo.toml) adds a separate path. For a route with versioned storage, the sender uploads the file to S3. Kafka carries a manifest pointing to that exact object version, shown here as **v17**. Each receiver downloads the specified version and verifies it locally.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/images/s3.svg">
  <img src="docs/images/s3.gif" width="100%" alt="The sender uploads a file to S3 and sends its version reference through Kafka. The receiver fetches version v17 from S3 and verifies the file before delivery.">
</picture>

[S3 diagram (still)](docs/images/s3.svg) · [Validation limits](docs/validation/tasks/R5.3.md)

The [Kafka package](deploy/container/build.sh) uses `kafka_only`. The optional build also supports `s3_only` and `auto`. All three modes use Kafka.

</details>

[Kafka diagram (still)](docs/images/kafka.svg) · [Route policy](docs/architecture.md) · [Wire format](protocol/README.md)

### What counts as delivered?

The [route example](deploy/examples/routes.toml) sets `receipts = false` for Kafka-only SQLite FULL. The sender records `PUBLISHED` after Kafka confirms publication. Each receiver still records its own file handoff locally. **Omitting `receipts` enables it.** Choose the same [receipt policy](docs/routes.md#optional-delivery-receipts) for all participants before initialization.

**Plan for retained files.** With receipts off, the [sender keeps its private copies](docs/retention.md#routes-without-receipts) for the lifetime of the route. Monitor the spool quota. At capacity, new files stay in the input directory.

With receipts enabled, each receiver sends the sender a [receipt](protocol/kftp/v1/kftp.proto) through its own [Kafka topic](crates/franzfer-core/src/protocol.rs). The sender can track the same file separately for each subscriber. The group offset records where reading can resume. A receipt records what happened to a particular file.

| Receipt | What the receiver has done |
|---|---|
| `READY` | Verified and saved the file and recorded the pending delivery task. The Kafka offset can now advance. |
| `DELIVERED` | Placed the file in the application’s exchange directory. |
| `ARCHIVED` | Confirmed the receiver's optional [archive copy](docs/archive.md) and delivery. |
| `UNCERTAIN` | Could not establish whether the application already picked up the file. Check the [pickup evidence](docs/pickup.md) before retrying. |

For example, one subscriber may report `DELIVERED` while a second still reports `READY`. Neither state confirms processing by the application. In [SQLite FULL recovery tests](benchmarks/k53.md), the receiver resumed a pending delivery even when Kafka already held the position after the last part.

Leave the [ownership file](crates/franzfer-agent/src/fs.rs) `.franzfer.lock` in place when collecting outputs. A zero-byte payload can be valid.

The receiving application handles any required decryption, signature verification and subsequent processing. If it picks up a file during a crash, [reconcile the pickup](docs/pickup.md) before attempting a retry. See [recovery](docs/recovery.md) and [sender retention](docs/retention.md).

## Try a route

### Build and check offline

Use the [pinned Rust toolchain](rust-toolchain.toml) and the [Linux build dependencies](tools/check/Dockerfile). From the repository root on Linux, build the Kafka binary and validate the sample manifest without connecting to a broker.

```sh
cargo build --locked --release --no-default-features --features valkey-tls -p franzfer-agent
./target/release/franzfer --version
./target/release/franzfer --config deploy/examples/routes.toml check-config --json
```

The [package builds](docs/ci.md) include TLS support for [external Valkey](docs/state-backends.md). SQLite remains the default. See the [Windows build instructions](docs/ci.md#reproduce-the-checks) and [packaging workflow](.github/workflows/ci.yml) for platform checks and artifact verification.

### Transfer a file

1. Put `franzfer` on your `PATH` or use the full binary path. Prepare a test Kafka broker and TLS credentials. For both `packages` and `reports`, provision the [data and replay topics, consumer groups and permissions](protocol/README.md) for the `archive` subscriber. The sample uses one partition per topic.
2. Copy the [two-route example](deploy/examples/routes.toml) to `routes.toml`. Set the broker address and absolute paths. Create separate exchange and state directories for each of the four instances, plus the receiver archive directory. Keep each instance’s state and exchange on the same volume and mount credentials outside all [managed directories](docs/routes.md).
3. Check the configuration. Run `init` **once, only for new state**. A partial initialization can leave some instances ready. In that case select only the missing instances with `--instance`. Run [`doctor`](docs/cli.md#automation-and-diagnosis) while the route is stopped. A successful metadata check still leaves write access unverified.

```sh
franzfer --config routes.toml check-config
franzfer --config routes.toml init
franzfer --config routes.toml doctor
franzfer --config routes.toml run
```

4. In the `send_packages` instance’s `exchange` directory, write a nonempty test file as `sample.enc.part`. Close it and rename it to `sample.enc`. Check the `receive_packages` exchange directory for `sample.enc` and compare the SHA-256 digest with the source. This receiver also makes an [archive copy](docs/archive.md) before handoff. The [scanner](docs/scanning.md) ignores names ending in `.part` or `.tmp`. The `send_packages` example also [skips empty files](docs/empty-files.md). The `.enc` filter checks the name only.

[Kafka tuning](docs/kafka-options.md) · [Archiving](docs/archive.md) · [Metrics and traces](docs/observability.md) · [Kubernetes sidecar](deploy/sidecar/README.md)

## Performance

One warmed run per configuration, **1,000 files of 1 MiB**, one sender and one receiver. The pair and observer shared 2 CPUs and 2 GiB. Every final file matched the source. Times include reading and hashing the output.

| Client | Kafka link | Seconds | MiB/s | Pair CPU s | Peak RSS MiB, send / receive | Early reads¹ |
|---|---|---:|---:|---:|---:|---:|
| Franzfer 0.1.0 | mTLS | 23.19 | 43.13 | 9.97 | 20.9 / 51.4 | 0 |
| OpenMSIStream 1.8.8 | mTLS | 72.84 | 13.73 | 18.98 | 82.0 / 73.2 | 959 |
| OpenMSIStream 1.8.8 | Plaintext | 70.84 | 14.12 | 17.66 | 66.9 / 65.9 | 934 |
| StreamSend 2025-08-15 | Plaintext | 38.54 | 25.95 | 7.14 | 35.8 / 161.6 | 0 |

¹ Number of distinct final paths where a read returned an unexpected length or digest before a successful read. Some tools expose work in progress. This measures what a directory watcher could observe. **No files were lost in these runs.**

Compare rows within the same transport. Franzfer finished the mTLS batch sooner, while OpenMSIStream produced the first verified file sooner (0.21 s vs 1.80 s). StreamSend used the least client CPU in the plaintext pair. Client defaults, publication semantics and packaging differ. A single run cannot establish typical performance or a container memory limit.

[Method, versions and limitations](benchmarks/clients.md) · [Raw samples](benchmarks/evidence/clients.jsonl) · [Container memory and page cache](benchmarks/k51.md#matched-load-check)

## Names and compatibility

| Component | Name |
|---|---|
| Product | **Franzfer** |
| CLI | `franzfer`, `franzfer.exe` |
| Configuration | `franzfer.toml` |
| Rust crates | `franzfer-core`, `franzfer-wire`, `franzfer-state`, `franzfer-agent` |
| Protocol | [Kafka File Transfer Protocol (KFTP/1)](protocol/README.md), Protobuf `kftp.v1` |
| Kafka topics and consumer groups | `franzfer.v1.*` |
| Prometheus metrics | `franzfer_*` |
| Windows service and systemd unit | `Franzfer`, `franzfer.service` |
| OCI image and Helm chart | `franzfer` |

**Upgrading an earlier test route?** Compare actual topic and group names against the [Kafka namespace migration guide](docs/cli.md#kafka-namespace-migration). A changed namespace requires fresh state and separate offsets. For a compatible namespace, stop the owner and [back up its state](docs/offline.md) before opening the journal. [SQLite migrations](crates/franzfer-state/migrations) run on open. Keep the backup for rollback.

## Project guide

| Document | Scope |
|---|---|
| [Roadmap](ROADMAP.md) · [Task board](plan/board.md) · [CI and packages](docs/ci.md) | Development order and completion criteria |
| [Architecture](docs/architecture.md) | Route ownership, transport selection and resource limits |
| [KFTP/1](protocol/README.md) | Messages, identifiers, topics and receipts |
| [Recovery](docs/recovery.md) | Safe Kafka offsets, deduplication and reconciliation |
| [Rust stack](docs/stack.md) · [Crate map](crates/README.md) | Dependencies and module boundaries |
| [Deployment](deploy/README.md) · [Test packages](docs/offline.md) | Windows, Linux and Kubernetes |
| [Acceptance tests](tests/README.md) | Protocol, integrity and failure recovery |
| [Benchmarks](benchmarks/README.md) | Transfer times, CPU and memory use |

[Brand kit and design notes](DESIGN.md)
