# Reconciling delivery after a crash

A crash can occur after a move makes a file visible in exchange and before the journal records DELIVERED. If the application has already picked up the file, the local disk alone cannot establish what happened. [On recovery](../crates/franzfer-agent/src/receive.rs), an unresolved intent becomes UNCERTAIN. Normal delivery pauses. Do not retry or edit offsets manually.

## Proof of receipt

Use `confirm-pickup` only on a stopped Kafka-only receiver with SQLite FULL and move on delivery. Require **an independent record from the application confirming pickup** that identifies this transfer unambiguously. The operator verifies the source, authority to reconcile and content of the record. Franzfer checks that fields match, the local history is intact and the directories are in the expected state. It does not authenticate the external record or verify its signature. If the application cannot confirm this pickup, leave the transfer in UNCERTAIN and escalate it to the person responsible for reconciliation.

1. Through [status and inspect](cli.md) identify the disputed transfer. If OUTPUT_INTENT is visible, wait for recovery to complete. Do not use inspect output as proof of pickup.
2. Verify the independent statement with the transfer. Save the original JSON in a secured separate directory outside state, exchange, and archive. Size up to 4096 bytes. Fields route, revision, sender, recipient, transfer, publication, seq, size, sha256 are mandatory. For move delivery, READY with seq=1 and UNCERTAIN with seq=2 are expected. The value of result must be picked_up. The case_id number starts with a lowercase Latin letter, followed by lowercase Latin letters, digits, hyphen, and underscore. Total length from 1 to 63 characters. [File structure](../crates/franzfer-agent/src/pickup.rs).
3. Perform drain and wait for the process to complete. When multiple instances are present, specify `--instance` and verify how the supervisor handles shutdown. Disable automatic restart during comparison period. The command takes standard locks and does not accept proof via IPC.
4. Run the command on behalf of an account authorized to the journal. Verify the result against the audit. Launch the receiver with the previous volume and configuration.

```sh
franzfer --config receiver.toml confirm-pickup --transfer "$TRANSFER_ID" --evidence /secure/cases/transfer.json
franzfer --config receiver.toml inspect --transfer "$TRANSFER_ID"
```

[Implementation](../crates/franzfer-state/src/pickup.rs) in one transaction preserves the author, timestamp, transfer ID, SHA-256 of the original bytes of the extract, and case number. The local stage becomes EXTERNAL_PICKUP. On first access, both transfer paths must be absent. When an external archive is configured, its size and SHA-256 must match. Repeated execution by the same operator with the same bytes results in changed=false. Another document or operator cannot override the accepted decision. The original extract and external archive are stored separately; [backup](offline.md) does not contain their bytes.

Local delivery lock is only released. Positive receipt is not generated. Sender remains UNCERTAIN; retry and cleanup are disabled. Separate verification is required at sender. Result does not certify import into the receiving application. [Test scenario](../benchmarks/runner/pickup_recovery.py) and [log](../benchmarks/evidence/k49-pickup.json) demonstrate failure due to incorrect hash and audit loss, command retry, and delivery of the next file.
