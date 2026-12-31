# Franzfer · Test packages and backups

## Franzfer 0.1.0

The local ZIP archive `target/franzfer/franzfer-qa-0.1.0.zip` contains debug builds for Windows x64 and Debian 12 amd64. For each platform, Kafka and Kafka with S3 support are available. This is an unsigned bundle for testing. Service installation, working data, and secrets are not included in the verification. [Composition and SHA-256 of files](../tools/release/franzfer-0.1.0.sha256) are fixed for this build.

From the project root, run the check with the explicit profile `franzfer`.

```powershell
python -I tools/release/bundle.py self-test target/franzfer/franzfer-qa-0.1.0.zip --profile franzfer
```

For the verified ZIP, obtained SHA-256 `13d50d02e05c42256a04a0cf623827977585db6677fa282af5d2f61fd105697e`. The control copy with a modified byte is rejected. Store the ZIP separately from the build directory, if it will be needed after `cargo clean`.

Older QA manifests and their matching verification tool are archived locally. Do not use the test bundle to verify a new CI artifact.

## Moving a stopped Franzfer instance

[snapshot.py](../tools/release/snapshot.py) supports SQLite journals with schema versions 1 through 5. It requires a local root containing sibling directories named `state` and `exchange`. For a different layout, take a consistent offline backup of all managed directories together. The snapshot contains **working data and journal**. Store it separately from the release package on an encrypted volume with restricted access. The script does not encrypt files or transfer system ACLs. Back up the configuration, certificates, keys and any external archive separately.

1. Stop file ingestion, related applications, and Franzfer; disable automatic restart. Prevent the old owner from reissuing. The tool checks both [Franzfer locks](../crates/franzfer-agent/src/fs.rs), but it may not terminate external processes.
2. Pass the full [journal owner](../crates/franzfer-agent/src/main.rs) to `--storage-id`. The format is `storage_id:route:revision:sender:recipient`. Use `-` for the sender's final field. For the [sample sender](../deploy/examples/franzfer.toml) the value is `gateway_local:packages:1:gateway:-`. The target directory must be new and its parent must exist. Replace the example paths and identity for your deployment. Keep the printed manifest SHA-256 separately and provide that trusted value as `$trustedHash` for verification and restore.

```powershell
$owner = 'gateway_local:packages:1:gateway:-'
python -I tools/release/snapshot.py backup D:/franzfer E:/vault/copy-01 --storage-id $owner
$trustedHash = Read-Host 'Trusted manifest SHA-256'
python -I tools/release/snapshot.py verify E:/vault/copy-01 --storage-id $owner --sha256 $trustedHash
python -I tools/release/snapshot.py restore E:/vault/copy-01 D:/restore/new-root --storage-id $owner --sha256 $trustedHash
```

3. The verifier checks file hashes, directory structure, SQLite integrity, foreign keys, owner identity and spool/inbox file references. It checks pending replay plans starting with schema 4 and conflicting verified original publications starting with schema 5. An incomplete capture or a SQLite WAL, SHM or rollback journal file blocks backup. Do not manually remove these files. Restore consistent state on the original node before retrying.
4. Non-zero code means failure. An incomplete copy may remain in case of space shortage or interruption. Do not start a service from it. Repeat in a new directory. Locks from the original copy are not transferred; the agent creates them upon startup.
5. After PASS restore permissions. The previous configuration revision and absolute paths in the journal are preserved unchanged. On the new node, connect the restored directory using the same path. Do not call init. Before enabling delivery, verify the journal, Kafka offsets, and actual processing at the receiver according to [recovery rules](recovery.md). Undetermined deliveries require verification. The restore command does not start the agent and does not change the broker position.

Check of `python -B tools/release/test_snapshot.py -v` on Windows passed 7 out of 7 [tests](../tools/release/test_snapshot.py) with temporary files and synthetic journal from [migrations](../crates/franzfer-state/migrations/). Recovery of copy, failure on locked lock, mismatched ID or hash, data change, presence of WAL, and existing target were confirmed. Live stands, service, and working data were not used in the tests.



For records ARCHIVED, the file state/archive/<transfer_hex>.bin is verified against the SHA-256 of the inbox record. Absence or modification of the archive interrupts backup.

## Restoring a sender after spool retirement

The [snapshot verifier](../tools/release/snapshot.py) accepts a missing Kafka spool when it can validate completed [retirement](retention.md#retire-one-verified-copy), positive receipts and partition acknowledgements in the journal. An unfinished intent or a remaining file after recorded success requires investigation. Reconcile on the original stopped node before backup. The verifier derives the recipient set from stored receipt positions. Back up the configuration and external archive separately and check them against the restored route before starting. Neither is included in this state snapshot.

[Round trip and negative tests](../benchmarks/evidence/k60-snapshot.log)
