# State storage and recovery in Franzfer

[Configuration](../crates/franzfer-agent/src/config.rs) · [Mounting a directory](../crates/franzfer-agent/src/storage.rs) · [Recording changes](../crates/franzfer-state/src/backend/mod.rs) · [Testing restart](../benchmarks/evidence/offset-restart.json) · [Comparison](../benchmarks/backends.md)

## Mode selection

Specify the top-level TOML parameters before `init`. Existing routes without additional parameters use SQLite WAL FULL. New modes are experimental. For durable transfers, retain the default journal and keep a separate archive of originals. The full failure matrix for new modes has not been verified yet.

| Configuration | After client restart | What needs to be preserved |
|---|---|---|
| `journal_backend = "sqlite"` | Local journal | Full directory of the state, including WAL |
| `journal_backend = "fjall"` | Local entries [Fjall](../crates/franzfer-state/src/backend/fjall_store.rs), atomic groups with SyncAll | Directory of state with fjall and backend.v1 |
| `journal_backend = "valkey"` | Data from the server, by default from AOF | Client space, AOF, local files and backend.v1 |
| Valkey with `valkey_aof = false` | The data is available as long as the server holds it | Space loss causes opening to stop; manual verification is required |
| `journal_backend = "offsets"` | Partition positions from Kafka, client history in memory lost | Group, Kafka records, for S3 as well as object version, local files and backend.v1 |

Each mode requires separate state and exchange directories owned by the owner. Switching the engine on the working directory and importing an old journal are not implemented. Do not remove the marker or reset offsets for mode switching. For testing, create a new route, groups, and empty directories. `process_durability = true` is allowed only with SQLite.

SQLite, Fjall and offsets use [relational transition schema](../crates/franzfer-state/src/writer.rs). For Fjall and offsets, the working tables are by default in memory. In Fjall, changes are written to disk only upon successful response. In offsets, changes are not flushed. For Valkey, a separate [Rust engine](../crates/franzfer-state/src/remote/mod.rs) with direct server access is used.

## Memory limit for Fjall and offsets

With a large number of files, the working copy grows along with the history. You can move tables and indexes to disk. Enable the parameter at the top level of the TOML file or set `FRANZFER__PROJECTION_DISK_MIB=256`. This is an example limit; adjust it based on the size of the history and available space.

```toml
journal_backend = "fjall"
projection_disk_mib = 256
```

* [Configuration](../crates/franzfer-agent/src/config.rs) allows 16–65536 MiB for `fjall` and `offsets`. The parameter is disabled for SQLite and external Valkey. Changing it does not affect the route checksum. Restart the client after modification. For offsets, all risks associated with restarts listed below remain.
* [The agent](../crates/franzfer-agent/src/storage.rs) performs `init` in memory. When opening an existing route [temporary store](../crates/franzfer-state/src/backend/scratch.rs) is recreated anew in `state/control/.projection-v1`. Upon normal closure the file is deleted. After an unexpected shutdown the agent under lock removes only the file named by the marker `backend.v1`. Upon detecting foreign files the run is terminated. The directory and empty `owner.lock` remain for reuse. Content of the old store is never used for recovery.
* On Unix, closed permissions on directories and files are required, using 0700 and 0600 respectively. On Windows, limit the ACL of the state directory to the service account. A working copy may contain file names and auxiliary data. After a failure, they may remain on disk. Upon disabling the option after a failure, verify the remaining file before changing the storage policy.
* Before opening, free space is checked for the entire limit plus `reserve_free_bytes`. Space is not allocated in advance. Disk or limit exhaustion may result in write errors. Increase the limit or free up space before restarting. For 256 MiB, the limit equals 256 × 1024 × 1024 / 4096 = 65536 pages. The page cache size is set approximately to 4096 KiB. In memory, rollbacks of the current transaction, temporary tables, Kafka buffers, and working data remain. The parameter does not set an RSS process limit.

[Command inspect](../crates/franzfer-state/src/receipts.rs) selects current receipts only for the specified transfer. The full `status` still returns all current receipts and may require significant memory volume.

## Kafka recovery by position

For offsets you can set `offsets_history_files = 0` or `FRANZFER__OFFSETS_HISTORY_FILES=0`. After position confirmation, the Kafka client removes completed transfers from the active set, which have passed [checks](../crates/franzfer-state/src/history.rs). A value from 1 to 1 000 000 protects the last N records in insertion order, including incomplete ones. This is not a strict limit. Without this parameter, records persist until the process stops. After deletion, the client no longer recognizes duplicates even after restart. The receiver must move the record to the target directory. Use this mode when deduplication is required in the receiving system or when duplicates are acceptable.

```toml
journal_backend = "offsets"
allow_volatile_state = true
```

[Kafka stores for a group the position of the next read](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html). One such boundary per partition. [Reader](../crates/franzfer-agent/src/kafka.rs) on init requires a new group, records the lowest accessible position for each partition, and verifies the result. On the next run, the absence of a position or exceeding the accessible range stops reading. Within the process, the local boundary is considered upon re-opening the session.

If the connection drops during the **first** `init` with `offsets`, retry `init` with the same directory and configuration. Before its first Kafka write, the agent [saves a plan](../crates/franzfer-agent/src/kafka.rs) in `state/offsets-init.v1`. On retry it checks route identity and partition low watermarks, fills only missing offsets and reads them back from the broker. An advanced offset, a changed low watermark or a corrupt plan requires manual reconciliation. Once the [storage marker](../crates/franzfer-agent/src/storage.rs) `backend.v1` exists, use `run`. The plan records initialization only. It contains no delivery history. Older incomplete initializations without a plan cannot resume automatically.

1. The receiver holds the commit boundary at the start of the earliest unfinished publication in the partition. Fragments may interleave with other files.
2. On [session](../crates/franzfer-agent/src/main.rs) break, it clears unfinished temporary files and re-reads from the saved position. The entire available file is reconstructed again. The map of already verified fragments is not preserved.
3. In the non-persistent mode, the receiver completes delivery of the verified file before advancing the boundary. A match in exchange does not grant permission to overwrite an existing file. In other modes, for a large file it is sufficient to have the preserved READY state and the file in the internal inbox, from which [delivery is restored](../crates/franzfer-agent/src/receive.rs).
4. A failure between delivery and commit is possible. If an external system has already removed the file, a subsequent read may cause a second delivery. For irreversible processing, own deduplication by operation identifier is required. If the file is still in exchange, a name conflict is possible. A delivery receipt does not establish that the receiving application processed the file.

[Testing SIGKILL](../benchmarks/runner/offset_restart.py) holds the second fragment and End of the sender until receiver stops. In [the journal](../benchmarks/evidence/offset-restart.json) after receiver stop, the temporary file has 524288 bytes, high is 2, commit is 0. Before run, high is already 4, commit is still 0. After delivering 1048576 bytes, commit becomes 4. SHA-256 of delivery and re-downloaded copy match. This is a test of process stop, without disk, broker, or external handler failures.

The sender-client may also operate in offsets. In case of a failure between capture and publication, the source may remain in spool without association with the task. Kafka will not recover unpublishe data. The history of deliveries, retries, and receipts is lost after restart. An unknown late receipt does not confirm delivery. Manually inspect the spool and original archive. These limitations are important even during a shutdown of the sender only.

## Redelivery

In [the experiment with SQLite FULL](../benchmarks/evidence/sqlite-restart.json) the same stop was observed after the first fragment. In the second scenario the test fills the stdout channel to stop the receiver on the string "delivered" before commit. At this moment the external handler takes both files. After SIGKILL the group offset remains at 0 with an upper bound of 8. After restart in [offsets](../benchmarks/evidence/offset-pickup.json) both files reappear. In [SQLite](../benchmarks/evidence/sqlite-pickup.json) the journal already contains the DELIVERED result, no redelivery occurred. Both receivers reach position 8 and save it upon refetch. This checks a specific failure window. Previously, between name setup and DELIVERED recording, there remains a separate UNCERTAIN state for manual verification.

Also verified [S3 copy](../benchmarks/evidence/refetch-s3.json) from already completed test; size and SHA-256 matched one line of input manifest. [Verification script](../benchmarks/runner/refetch_probe.py).

```sh
franzfer --config receiver.toml refetch --transfer 2aa8e466c2d245b3a861d811746d8524 --directory /srv/recovery/case-01
```

Insert the receiver's delivery journal ID and a new absolute path outside state and exchange with the existing trusted parent. [Command](../crates/franzfer-agent/src/refetch.rs) saves a verified copy as `<transfer>.bin`. It does not call init, does not modify history, does not send receipts, and does not change group offset. This is a separate copy for the operator; automatic delivery in the receiving application does not occur.

Search proceeds in the computed partition from the lower to the fixed upper boundary, first data, then address replay. Manual assignment with current receiver privileges is used. Wait budget is 300 s. Available messages and full publication are required, and for Claim Check, a saved object version is retained. Bytes skipped due to retention from one offset cannot be recovered. For a long history, partition inspection may become expensive.

## General Valkey

Franzfer connects only to the external Valkey server. [Engine selection](../crates/franzfer-state/src/backend/mod.rs) occurs before opening SQLite. When `journal_backend = "valkey"`, the process does not create an SQLite connection, in-memory database, local journal, or its disk copy. The state directory with owner identifier and working files is still required. The universal binary contains SQLite for all other modes.

**Grant the client HMGET permission** on the active hash when upgrading. The record format and v1 keys are unchanged. Stop the previous owner first, then start the new version with the same settings and state directory. No further `init` is needed. The [compatibility test](../crates/franzfer-state/src/backend/compatibility.rs) reads the old plan and restores modified rows with the previous codec.

* On startup, the client reads the working hash once via HGETALL, checks types, uniqueness, and relationships. During the process, [search indexes](../crates/franzfer-state/src/remote/index.rs), record sizes, identifiers, timestamps, and revisions are retained. Their volume depends on the number of active records. Archive keys do not enter these indexes.
* [The journal](../crates/franzfer-state/src/remote/mod.rs) requests required lines via HMGET in groups of up to 256, verifying revision and mode within the same response. Retrieved values and changes exist within the operation scope. A request for the full history may temporarily load all associated records.
* [Sender](../crates/franzfer-state/src/remote/transfers.rs), [receiver](../crates/franzfer-state/src/remote/inbox.rs) and [processing receipts and positions](../crates/franzfer-state/src/remote/receipts.rs) perform checks in Rust. Within the operation owner, the changes are serialized. Upon package rejection, index modifications are rolled back. The server applies the entire package in one HSET command within a script with a revision check. After an undefined result, the journal must be reopened.
* [Checks on two servers](validation/valkey.md) cover AOF, RAM, recovery and TTL. The speed of the old version with a working SQLite copy cannot be directly transferred to this engine.

Fragment for profile `standard`. For example, 7 days are selected in the working set and an additional 1 day for archiving key storage. This is 7 × 86 400 and 1 × 86 400 seconds. Adjust the durations to match your route.

```toml
journal_backend = "valkey"
valkey_address = "tls://journal.example.org:6380"
valkey_ca = "/etc/franzfer/valkey-ca.pem"
valkey_password_env = "FRANZFER_VALKEY_PASSWORD"
valkey_aof = true
valkey_active_retention_secs = 604800
valkey_history_ttl_secs = 86400
```

Remote TLS requires a build with `--features valkey-tls` or `--features s3,valkey-tls`. The client verifies the server and name against the specified PEM CA, without mTLS. On a single host, either an absolute path to a Unix socket or loopback is possible, for example `127.0.0.1:6379`. Do not pass a password in the address. AUTH is used for the default user. [Connection module and list of commands](../crates/franzfer-state/src/backend/valkey.rs) · [External TLS test](../tools/check/valkey-tls.sh).

One server can serve a sender and multiple receivers. Separate servers are allowed. In DB 0, one hash on [owner](../crates/franzfer-agent/src/main.rs) is created with key `franzfer:state:v1:<storage_id>:<route>:<revision>:<sender>:<recipient or ->`. The prefix prevents accidental state mixing. It does not isolate clients from each other by permissions. Use separate instances for different trusted zones. Revision check in Lua protects the record from outdated versions. It does not prevent concurrent file deliveries on two nodes. Run one active owner per journal, including with Sentinel or Cluster.

* For AOF, check `appendonly yes`, `appendfsync always`, `no-appendfsync-on-rewrite no`, `maxmemory-policy noeviction`. After writing, require [WAITAOF 1 0 5000](https://valkey.io/commands/waitaof/), without waiting for replicas.
* For memory mode, set `valkey_aof = false` and `allow_volatile_state = true`. Specify `appendonly no`, `save ""`, and `maxmemory-policy noeviction`. This is a separate [server profile](https://valkey.io/topics/persistence/). If both profiles are needed simultaneously, use two instances. Client restart and Valkey process loss have different consequences.
* HGETALL workload loading is limited to 128 MiB and 500000 fields. The group is limited to 2048 changes and 16 MiB, key to 64 KiB, value to 8 MiB. When calculating server memory usage, also account for archived groups until their TTL expires and memory consumption during script execution.

### Sentinel and Cluster

Franzfer ships only the client. Configure an existing service. Keep the TLS CA, password variable, AOF and retention settings above. **Remove `valkey_address`** when using discovery. Select one of these alternatives.

For [Sentinel](https://valkey.io/topics/sentinel-clients/), list monitors as seeds and allow every potential data primary in `valkey_nodes`. The two password variables can refer to distinct secrets.

```toml
valkey_seeds = ["tls://mon1.example.org:26379", "tls://mon2.example.org:26379"]
valkey_nodes = ["tls://db1.example.org:6380", "tls://db2.example.org:6380"]
valkey_sentinel_master = "journal"
valkey_sentinel_password_env = "SENTINEL_PASSWORD"
```

For [Cluster](https://valkey.io/topics/cluster-spec/), use data nodes as seeds and omit both Sentinel fields.

```toml
valkey_seeds = ["tls://db1.example.org:6380", "tls://db2.example.org:6380"]
valkey_nodes = ["tls://db1.example.org:6380", "tls://db2.example.org:6380", "tls://db3.example.org:6380"]
```

* Override lists as JSON arrays, for example `FRANZFER__VALKEY_SEEDS='["tls://mon1.example.org:26379"]'`. Use `FRANZFER__VALKEY_NODES` and `FRANZFER__VALKEY_SENTINEL_MASTER` for the other settings. Keep actual password variables outside the reserved `FRANZFER__` prefix.
* [Discovery](../crates/franzfer-state/src/backend/valkey/discovery.rs) accepts 1–16 seeds and 1–256 allowed data nodes. Use one trusted PEM CA at an absolute path outside managed directories. All remote endpoints must use TLS. Advertised hosts and ports must match allowed addresses and certificates, including IP addresses returned by Sentinel. Plaintext discovery accepts only loopback sockets over TCP. AUTH uses the default user and DB 0.
* Permit `SENTINEL get-master-addr-by-name` on monitors. Data nodes need `ROLE` and `CONFIG GET` including `cluster-enabled` alongside journal commands. Cluster probes use `PTTL` on the owner key and follow at most one allowed `MOVED`. A migration returning `ASK` requires a later reopen. The live key stays unchanged. Cluster history uses `franzfer:history:v2:{<entire live key>}:<revision>` to share its slot. Include these keys in ACLs.
* The client discovers a primary at journal open. It does not retry an uncertain write. After loss of the primary, restart the failed worker through its service supervisor and verify the journal before resuming if the promoted node may be stale. Local AOF confirmation does not wait for replicas. Missing state requires investigation. Never run `init` automatically on reconnect.

### Valkey history archive

In [standard profile](../crates/franzfer-agent/src/settings.rs) both retention periods are required. In the old flat config without these fields, automatic cleanup is disabled for compatibility. When enabled, previously accumulated records are also checked. Each retention period must be in the range [1–315 360 000 seconds](../crates/franzfer-agent/src/config.rs). Set these via environment variables: `FRANZFER__VALKEY_ACTIVE_RETENTION_SECS` and `FRANZFER__VALKEY_HISTORY_TTL_SECS`. The receiver must have `move_on_delivery = true`.

1. `valkey_active_retention_secs` sets the minimum age of receipt timestamps to exclude entries from the active set. Choose a retention period with buffer for possible Kafka re-reads, outages, and clock drift. Deduplication by the consumer is required for reprocessing outside this window.
2. At a secure Kafka position [running client](../crates/franzfer-agent/src/history.rs), the sender retrieves completed transfers. The sender requires successful receipts from all receivers. Uncompleted and contested records are protected, audit operations, targeted retrys, and sender-S3 uploads are secured. Positions and owner identifiers do not expire. Files in directories and S3 objects are not deleted during cleanup.
3. `valkey_history_ttl_secs` is counted from the metadata migration to a separate key. Valkey removes it by TTL and upon client shutdown. While migration has not succeeded, client shutdown delays cleanup. Client commands operate on active entries. The archive key is intended for operator inspection.

After the deduplication period ends [transmission selection completed](../crates/franzfer-state/src/remote/history.rs), it sends the deleted strings [to the Valkey adapter](../crates/franzfer-state/src/backend/valkey.rs). One operation archives one transmission with associated records. The archive contains metadata. It does not restore deduplication and does not participate in recovery. Redeliveries after a record is removed from the working set are possible even if the archival key still exists.

* The working hash retains no TTL. The script checks mode `m`, revision `v`, absence of TTL, and presence of each line. Then it creates a single string key via [SET NX EX](https://valkey.io/commands/set/), updates the revision, and removes only transferred fields from the hash via HDEL. The storage duration begins upon creation of the archive record. In AOF mode, the client separately waits for WAITAOF. On ambiguous responses, further operations on the current copy are blocked.
* In addition to standard ACLs, HDEL is required on the working hash and SET, and DEL on archived keys. DEL is used to remove the just-created copy in case a subsequent write command fails. [ACL check in Lua](https://valkey.io/topics/lua-api/) is performed before hash modification. For reading content, the operator needs GET.
* For standalone and Sentinel, the archive key has the form `franzfer:history:v1:<hex-namespace>:<hex-revision>`. The first part after `v1` is a string of hex bytes representing the full UTF-8 owner name, without the prefix `franzfer:state:v1:`. The second part is 32 lowercase hex characters representing the new revision. To select one owner, use the template `franzfer:history:v1:<hex-namespace>:*` with a colon before the asterisk.
* The value format — four ASCII bytes `FFH1`, previous and current revisions each consisting of 16 binary bytes, the number of lines in decimal ASCII digits, and a byte `:`. Then, for each line consecutively, 10 bytes [of the line key](../crates/franzfer-state/src/backend/mod.rs) without prefix `d`, the value length in decimal ASCII digits, a byte `:`, and exactly the specified number of bytes of the original value hash, including the leading version byte `0x01`. Zeros, moves, and colons may occur within the value.

### Kafka check

[The sidecar scenario](../tests/acceptance/sidecar.py) uses two routes. Three batches of 10 files are evenly divided among senders. The first has two subscribers and one archive, the second has one subscriber. All output file SHA-256 hashes and archive copies are verified. After the second batch, the test waits until each of the five processes reaches a counter of 10 transmitted files from the working set. In Valkey, this test has a 2-second window and a 5-second TTL. For offsets, the preserved tail is zero. After client restart, the third batch is sent.

| Result | Publications | Deliveries | Archival copies | Retries after restart |
|---|---:|---:|---:|---:|
| [External Valkey AOF](../benchmarks/evidence/vn-aof.json) | 30 | 45 | 15 | 0 |
| [External Valkey RAM](../benchmarks/evidence/vn-ram.json) | 30 | 45 | 15 | 0 |
| [Offsets](../benchmarks/evidence/r8-offsets.json) | 30 | 45 | 15 | 0 |

Individual [adapter tests](../crates/franzfer-state/src/backend/valkey.rs) verify failure of an outdated revision, archive key content, PTTL, its subsequent disappearance, and secure string availability upon new connection. [Both tests passed](../benchmarks/evidence/r89-ttl.log). In the sidecar scenario, server Valkey failure or a failure between delivery and commit is not simulated.
