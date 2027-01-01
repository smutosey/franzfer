# Franzfer architecture · First release design

[Overview](../README.md) · [KFTP/1 Protocol](../protocol/README.md) · [Recovery](recovery.md) · [Modules](../crates/README.md)

Franzfer delivers files between directories. Each route uses Kafka to carry either file bytes or a reference to a specific S3 object version. Both paths use version 1 of the [Kafka File Transfer Protocol (KFTP/1)](../protocol/README.md) and the Kafka namespace `franzfer.v1.*`.

## Scope and responsibilities

The unit of transfer is an immutable sequence of bytes from a single file. The agent never decrypts, unpacks or logs the contents. The publisher preserves and distributes the original. Each receiver verifies and delivers its copy locally. Downstream applications report their own processing results. A DELIVERED receipt confirms the file handoff only.

The [optional receipt channel](routes.md#optional-delivery-receipts) lets the sender observe delivery at each subscriber. With `receipts = false` on a Kafka-only SQLite FULL route, the sender stops at PUBLISHED. The receiver recovers from its local journal and Kafka group position in either mode. A separate [sender archive](archive.md) is optional in both modes.

The proposed guarantee — reliable delivery at least once within the agreed storage period, provided the original is available, the journal is intact and consistent, and communication can be re-established. Redelivery is suppressed by logical receiver and transmission. A pause between delivery and result fixation may require verification. Exactly-once processing requires participation from the receiving application. See [transaction boundaries Kafka](https://kafka.apache.org/41/design/design/).

## Data path

```mermaid
flowchart LR
  I[Completed file] --> S[Capture and local spool]
  S --> J[Sender journal]
  J --> P{Route policy}
  P -->|Kafka| K[Data topic]
  P -->|S3| O[Object version]
  O -->|Version confirmed| T[Reference in outbox]
  T -->|Claim| K
  K --> A[Archive group]
  K --> C[Crypto gateway group]
  O -. GET version .-> A
  O -. GET version .-> C
  A -.-> R[Optional receipts by recipient]
  C --> R
  R --> J
  C --> V[Policy checks]
  V -->|Only on success| B[Verified application input]
```

A [multi-instance manifest](routes.md) can serve incoming and outgoing routes simultaneously. The [supervisor](../crates/franzfer-agent/src/supervisor.rs) runs each instance in its own process with separate Kafka clients, directories and journal. Each consumer has a single owner for polling, partition assignment, pause/resume and commits.

## Route configuration in `franzfer.toml`

Use the [sample manifest](../deploy/examples/routes.toml) and the [configuration reference](routes.md). The [parser](../crates/franzfer-agent/src/config.rs) rejects unknown keys. In a single-instance file, set these fields at the top level.

| Parameter | Contract |
|---|---|
| `route`, `revision`, `sender`, `storage_id` | Stable logical identifiers and local storage identity. Keep these values unchanged across restarts |
| `exchange`, `state` | Separate absolute directories on one local volume. The sender reads `exchange` and the receiver writes to its own `exchange`. The agent manages private spool, inbox and quarantine directories under `state` |
| `recipients`, `recipient`, `receipts` | List every recipient and its supported transports. Set `recipient` only on the receiver. Select the same [receipt policy](routes.md#optional-delivery-receipts) across the route |
| `mode` | `kafka_only`, `s3_only`, or `auto`. In `s3_only` mode, Kafka transfers the object description. A broker is required for all modes |
| `max_file_bytes`, `max_record_bytes`, `chunk_bytes`, `max_parts`, `spool_quota`, `reserve_free_bytes` | File, record, chunk and storage limits. Set [batch and worker limits](cli.md#concurrency) separately |
| `storage_profile` | Allowed S3 address, bucket, prefix, region, addressing method, trusted root certificates, and source credentials link. Address is set locally |
| `move_on_delivery`, `archive_dir`, `sender_archive_dir` | Choose receiver handoff and optional [archive copies](archive.md) before initialization |

TOML configuration is strictly validated, including unknown fields. On startup, validate directory overlaps, volume types, journal availability, limits, and subscriber compatibility. Distinguish invalid configuration from temporary infrastructure unavailability. An unfinished job continues using the saved revision. Credential rotation does not alter the receiver's identity.

## Decision on transport

1. Capture the file and compute its length and SHA-256 over the exact bytes supplied by the source. For v1, prefer a preliminary pass over the local snapshot. Account for pass cost in benchmarks. When copying a snapshot, compute the hash simultaneously with copying.
2. Compute the intersection of route permissions, build capabilities, and all recipients' capabilities. If the intersection is empty, halt the route. For different trust zones, assign different routes with different topics and permissions.
3. In forced mode, use only the selected path. In auto mode, if both paths are available, choose S3 if the size exceeds the specified threshold, otherwise choose Kafka. If only one path is allowed, use it as long as its limits are not exceeded. If limits are exceeded, stop transmission with a specific reason. The threshold is mandatory when two paths are available; its value must be determined by benchmarking.
4. In Kafka, choose Inline based on the actual size of the encoded message with a buffer for framing. Otherwise, use segments. Preserve the choice, partition, version, and segment geometry **until the first network operation**. After an undefined result, repeat the same plan. Automatic switching to another path on failure is prohibited.
5. If recipients of a single delivery have different S3 permissions, work on separate routes. The recipient ID in the message does not ensure access control to Kafka bytes.

## Sender and receiver

**Input.** Write under a `.part` name, close the file and atomically rename it to a unique final name. Leave it immutable. The [scanner](scanning.md) polls the directory and the sender moves accepted inputs into the private spool on the same volume. See [empty files](empty-files.md) for the Kafka sender policy.

**Output.** One owner writes to the receiver's exchange. The [receiver](../crates/franzfer-agent/src/receive.rs) uses the transfer ID internally and delivers the verified file under its validated base name. It preserves any existing destination file. Resolve naming conflicts with the downstream application. Keep the SQLite journal on [local storage](recovery.md#durability-boundary).

**Order.** By default, files are independent. For strict ordering in v1, use one partition, one sender, one active delivery, and block subsequent tasks until error resolution. Concurrent readiness of archive, signature, and receipt requires a separate contract package. In v1, file-level guarantees are provided.

## Resources and operation

Plan byte allocations across all queues, including librdkafka and HTTP buffers. For reception, reserve space for the full declared size before build or load starts. Account for a second copy on the delivery volume. When the reserve is exhausted, do not acquire new files; use pause for affected segments and continue polling. Never allow the reserved space for the journal and emergency recovery to fill up. Separate budgets for S3, disk, and Kafka delivery. Prioritize receipts over new transfers. Store retry timers in the journal, and increase delays to the ceiling with random jitter.

The transport profile requires authentication, server verification, and minimal ACL. Write access to receipts is granted only to the owner of the corresponding topic, with matching ID checked against topic binding. Trusted domains do not separate producer credentials. Hash protects against undetected corruption during a trusted manifest. If the broker cannot be trusted, separate manifest authentication is required. Do not issue such a profile as supported. Secrets and full file names must not be included in metrics.

## Unpacking and management

| Environment | Planned delivery |
|---|---|
| Windows | `franzfer.exe` in console or as a service `Franzfer` |
| Linux | `franzfer` in the console or under `franzfer.service` |
| Kubernetes | Image and Helm chart `franzfer`. Sidecar with shared application volume or separate instance with [persistent storage](https://kubernetes.io/docs/concepts/storage/persistent-volumes/) |

Before starting a new owner, confirm that the previous one has lost write access. A single `replicas=1` parameter is insufficient. If exclusive access cannot be confirmed, automatic failover is disabled. SQLite and spool are preserved across restarts. Loss of the journal transitions the route into manual recovery.

**CLI.** Run `franzfer check-config` before initialization and `franzfer doctor` on a stopped, initialized route. Use `franzfer status` and `franzfer inspect --transfer HEX` for diagnostics. See [operator commands](cli.md) and [recovery](recovery.md) before issuing a targeted retry.

**Service HTTP.** Access is restricted by health checks and metrics. Liveness checks the dispatcher's operation. Readiness indicates the ability to serve routes. Disabling Kafka should not trigger restart cycles. Upon shutdown, the agent stops task acquisition and distribution, waits for acknowledgments within the specified time, retains state, and closes clients.

**Metrics `franzfer_*`.** See [observability](observability.md) for exported metrics, logging options, trace sampling and the limits of each signal.
