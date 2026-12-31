# Configuring multiple routes

The names in the [sample configuration](../deploy/examples/routes.toml) are examples. Keep existing route IDs, storage IDs, directories, topics and consumer groups when upgrading a live installation. The journal binds to its route. Renaming a sample does not migrate an existing deployment.

Start with the [two-pair manifest](../deploy/examples/routes.toml) or [a single receiver](../deploy/sidecar/franzfer.toml). The first example uses a supervisor to launch four Franzfer processes. Each has a separate Kafka client, journal, exchange directory and monitoring port. A single instance can run without a supervisor. [Startup](../crates/franzfer-agent/src/main.rs) · [Process management](../crates/franzfer-agent/src/supervisor.rs).

## Optional delivery receipts

Choose the same policy for all participants **before init**. In the [new example](../deploy/examples/routes.toml), this setting sits under `[defaults]`. Use a top-level key for a single instance.

```toml
receipts = false
```

| Behavior | `false` | `true` or key omitted |
|---|---|---|
| Sender | Publishes to Kafka. Inspect shows PUBLISHED once confirmed | Also tracks each subscriber's stages |
| Receiver | Verifies and installs the file with a local recovery record | Also publishes per-file events |
| Kafka resources | Data and targeted replay topics, recipient groups | Also one receipt topic per recipient and a receipt group for the sender |
| Sender retention review | Disabled, no remote evidence of pickup | Requires all configured confirmations and the [archive checks](retention.md) |

Use `FRANZFER__RECEIPTS=false` for a whole process or set `FRANZFER__INSTANCES__SEND_PACKAGES__RECEIPTS=false` and the matching receiver override. In one manifest, [peer validation](../crates/franzfer-agent/src/config.rs) rejects inconsistent settings. Across hosts, coordinate the manifests explicitly. There is no negotiation on the wire.

* Disabling receipts requires Kafka-only, SQLite FULL and no `receipt_batch_files` override. The [compatibility default](../crates/franzfer-agent/src/config.rs) is enabled, so existing manifests remain valid. Existing journals bind to the selected policy. Changing a live journal's policy is unsupported. Do not remove the journal to force the change.
* The [publisher](../crates/franzfer-agent/src/session.rs) can run without a receipt consumer. The receiver still consumes data and targeted replay. Status reports `receipts_enabled` separately from the count `receipts`. An empty sender delivery list with receipts disabled means that individual outcomes are unknown. Check the recipient's `inspect` instead.
* In SQLite the receiver keeps local stage history with `ack=2` for recovery, pickup reconciliation, archive dates and duplicate checks. It is never queued for Kafka. The [outbox](../crates/franzfer-state/src/inbox.rs) uses 0 for pending network events and 1 for confirmed events. Local history still takes disk space.
* The [sender archive](archive.md) is independent and optional. Configure `sender_archive_dir` for a separate copy. A Kafka acknowledgement depends on [in-sync replication](https://kafka.apache.org/41/configuration/producer-configs/) and the [topic retention policy](https://kafka.apache.org/41/configuration/topic-configs/) limits replay availability. A sender archive does not automatically republish data. The current targeted retry reads the sender spool.

## TLS files and startup

Keep the Kafka CA, certificate and private key outside **every** exchange, state and archive directory. Use absolute paths and mount the files read-only. Protect the entire directory tree against writes by untrusted accounts. The [loader](../crates/franzfer-agent/src/settings.rs) checks configured paths offline. Before `init`, `run`, `doctor`, `retry` and `refetch`, the [CLI](../crates/franzfer-agent/src/main.rs) also resolves the mounts and checks the actual file locations. A Kubernetes Secret can use a symlink to its mounted version. Create every managed root, including external archive directories, and mount TLS files for all instances even with `--instance`. Use a separate manifest if the service only has access to a subset. Startup checks cannot detect later replacement of a mounted file or a separate hard link.

## What to set

1. Specify common `cluster`, `bootstrap`, `ca`, `sender`, and array `recipients` in `[defaults]`. For different recipients, override the array in corresponding instances. All participants in one route must agree on recipients, transport, number of partitions, and limits. Prepare topics and permissions according to [startup instructions](cli.md).
2. Create one `[instances.name]` section for each source or subscriber. Use between 1 and 64 sections, with names of 1–64 characters long consisting of lowercase Latin letters, digits, and single underscores. Specify the route identifier `route`, the permanent `storage_id`, certificate, and key. For a receiver, set `recipient` to an entry in the recipient list. Each subscriber tracks its own offset. The loader will reject a second owner of the same role on the same route.
3. Prepare separate absolute paths `exchange` and `state` with service account permissions. Sender retrieves files from its `exchange`, receiver delivers them to its own. For processing, use one volume for state and exchange. If needed, specify the [archive](archive.md) via `sender_archive_dir` at the sender or `archive_dir` at the receiver. It can be located on a different volume. Assign each process a separate `monitor` address on loopback and a stable observability [identifier](observability.md).
4. Write the original file named with a `.part` suffix on the same volume, close it, and rename it to the final file. The [scanner](../crates/franzfer-agent/src/send.rs) skips names starting with a dot or ending in `.tmp` or `.part`. The `send_packages` example uses `include_suffixes = [".enc"]`. Matching is case-sensitive. This is a filename filter and does not check whether a file is encrypted. An empty list removes the additional filter. Final files must not be modified.
5. Check the configuration. The `check-config` command validates the entire manifest locally. `doctor` requires a prepared state and access to Kafka. Run `init` once on a new state. In case of partial success, use `--instance` only for missing instances. There is no cross-directory initialization transaction.

```sh
franzfer --config routes.toml check-config
franzfer --config routes.toml init
franzfer --config routes.toml doctor
franzfer --config routes.toml run
```

Operator commands from another terminal

```sh
franzfer --config routes.toml --instance receive_packages status
franzfer --config routes.toml --instance receive_packages drain
franzfer --config routes.toml drain
```

When the manifest contains multiple instances, select `--instance name` for `refetch`, `inspect`, `retry`, `review-inbox`, `confirm-pickup`, `retention-dry-run`, `retire-spool` and `reconcile`. If any instance sets `process_durability = true`, also select one instance for `doctor`, `status` and `drain`. For `refetch`, specify a new directory outside all working trees.

A normal child exit leaves the others running. Restart an individual route with `--instance name run`. A session error triggers a local retry after a delay. An abnormal child exit stops the group. For independent restarts, use separate services or Pods. With `run --once`, each instance exits after its own idle period.

## Profiles and environment settings

[Loader](../crates/franzfer-agent/src/settings.rs) applies in order global TOML settings, instance fields, global variables, and instance variables. Tables are merged by key. Arrays are completely replaced. Then missing profile values are filled in and [Check](../crates/franzfer-agent/src/config.rs) is executed. Changes take effect on the next run. Pass identical variables to the service and its service commands.

For a new manifest and `--config '@env'`, the default is `standard`. By default, this is Kafka, SQLite FULL, delivery to receiver without separate archive, Fetch 4160 KiB with queue delay of 10 ms, one partition and fragments of 512 KiB. Values can be overridden. Old single files without the `profile` field retain their previous behavior. For a new single configuration, add `profile = "standard"` at the beginning of the file. The existing journal is tied to route parameters. Changes to directories, delivery mode, or recipients should be planned as a migration with remainder and position verification. Do not delete the journal to bypass binding errors.

### Kafka revision check

After applying the profile and environment variables, [loader](../crates/franzfer-agent/src/settings.rs) matches instances of the same route if they have the same `cluster` or string `bootstrap`. For transmission only via Kafka, [compatibility rules](../crates/franzfer-agent/src/config.rs) require identical `revision`, `sender`, `partitions`, and sets of receiver identifiers. When comparing different roles, the order of recipients is irrelevant. Repeating a field within a recipient object in the JSON environment is considered an error.

If both sides are present in the manifest, the receiver's `max_file_bytes` and `max_record_bytes` must cover the sender's limits. For `max_parts`, the smaller of the sender's `max_parts` and the ceiling of `max_file_bytes / chunk_bytes` is sufficient. The receiver's part size is derived from Begin. Its own `chunk_bytes`, directories, certificates, and queue sizes may differ. The loader does not compare manifests against each other.

The `check-config` check works with configuration settings. On the first [init](../crates/franzfer-agent/src/storage.rs) the agent writes to the journal SQLite the hash of the local configuration. On subsequent [opening](../crates/franzfer-agent/src/main.rs) it verifies the owner and [compares the saved hash](../crates/franzfer-state/src/transfers.rs). Absence of a record or mismatch stops the startup. The local hash still takes into account the order of the `recipients` array. Keep it intact upon restarting each instance.

Key rotation can replace the file content at the same path. The path participates in the hash. Changing `revision` in TOML does not move the existing journal to another revision. On mismatch, restore previous parameters or perform [verification](recovery.md). [R3.2 Checks](validation/tasks/R3.2.md).

Example for Bash with [manifest](../deploy/examples/routes.toml)

```sh
export FRANZFER__SCAN_INTERVAL_MS=250
export FRANZFER__CONSUMER__FETCH_WAIT_MAX_MS=100
export FRANZFER__PRODUCER__LINGER_MS=2
export FRANZFER__INSTANCES__RECEIVE_PACKAGES__RECEIVE_WORKERS=8
export FRANZFER__INSTANCES__SEND_REPORTS__INCLUDE_SUFFIXES='[".zip",".enc"]'
export FRANZFER__INSTANCES__RECEIVE_PACKAGES__OBSERVABILITY__LOG_FORMAT=json
franzfer --config routes.toml check-config
```

In PowerShell, for example, use `$env:FRANZFER__INSTANCES__SEND_REPORTS__EXCHANGE = 'D:\Reports\out'`. All paths in the manifest must match the operating system. To operate without a file, pass all required fields according to the same rules and perform `franzfer --config '@env' check-config`. For multiple instances in this mode, each name is created as a variable `FRANZFER__INSTANCES__NAME__FIELD`. An unfamiliar name in the manifest file is considered an error.

| Field | Representation |
|---|---|
| `recipient`, `exchange`, `archive_dir`, `sender_archive_dir`, `state` | A line without additional quotes inside the value |
| `recipients` | JSON, for example `[{"id":"archive","kafka":true,"s3":false}]` |
| `move_on_delivery`, `observability.histograms` | `true` or `false` |
| `scan_recursive`, `include_regex` | [Bypassing subdirectories and filtering by full file name](scanning.md). In the environment `FRANZFER__SCAN_RECURSIVE` and `FRANZFER__INCLUDE_REGEX` |
| `sqlite_cache_kib`, `memory_idle_release_secs` | Budget for SQLite cache: 128–65 536 KiB per process and pause until memory release: 1–86 400 seconds. [Example and measurements](validation/memory.md) |
| `offsets_history_files`, `valkey_active_retention_secs`, `valkey_history_ttl_secs` | [Storage periods and restrictions by mode](state-backends.md) |
| `scan_interval_ms`, `poll_timeout_ms` | 1–3 600 000 and 1–1 000 ms respectively. Both default to 100 ms |
| `[consumer]`, `[producer]` | In env, property names are replaced with underscores. The list of allowed parameters and commit, TLS, and receipt verification are described [here](kafka-options.md) |
| `[store]` | For example, `FRANZFER__STORE__BUCKET`. In `access_env` and `secret_env` the names of individual variables with credentials are specified |

## Switch from JVM

The [legacy client comparison](legacy-analysis.md) covers `ProducerProperty`, `ConsumerProperty` and `ApplicationProperty` in the original JVM distribution.

| JVM | Franzfer |
|---|---|
| list-producer, list-consumer | Named instances, separate directories and subscriber groups |
| pathToDirForMonitoring, pathFromCopyFile | `exchange` corresponding role |
| pathFromTmpFile | Private build inside `state` |
| pathTemplateArchiveDirectory | `sender_archive_dir` and `archive_dir` select archive roots. Kafka-only SQLite FULL supports [UTC date directories](archive.md) with `archive_layout = "utc_ymd"`. Arbitrary templates are unsupported |
| topicName, property | Topics are extracted from `route` via the protocol. librdkafka parameters are set separately. |
| chunkSize, fileProcessingQueueSize | `chunk_bytes`, `capture_batch_files`, `capture_batch_bytes`, and parallelism limits |
| timeoutPool, cronStrForListener, cronStrForMonitoring | `poll_timeout_ms`, `scan_interval_ms` and one [daily UTC capture window](scanning.md#daily-capture-window-by-utc) on a Kafka-only sender. Cron schedules are unsupported |
| regexToFindFilesInDir, viewSubFolders | [Filters and recursion](scanning.md). Check expression compatibility with the Rust regex syntax |
| overrideFiles | The receiver preserves an existing destination file. Resolve conflicting names before resuming delivery |
