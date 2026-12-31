# Migration from kafka-client to Franzfer

The [K60 rehearsal](validation/tasks/R7.3.md) used the original JVM client and Franzfer on separate Kafka routes. It covered a shadow copy, a change of ownership, a rollback and a missing application confirmation. The [event log](../benchmarks/evidence/k60-migration.json) records the source and JAR hashes, delivery results, owner registry and group positions. The recipient application was simulated. In the Windows experiment, all three final names could be read before recording completed. In the control run on Linux, early reading was not observed. Verification requires the full size and SHA-256 from an independent registry. The appearance of a name is insufficient.

## Mockup alignment

| Object | A, tested route | Franzfer, proposed route |
|---|---|---|
| Publisher and receiver | gateway → archive | gateway → archive, route synthetic |
| Topic of data | legacy.synthetic.files | franzfer.v1.data.synthetic |
| Group | legacy.synthetic.archive | franzfer.v1.synthetic.archive |
| Receipts and retries | The verification uses an external registry | franzfer.v1.receipt.synthetic.archive and franzfer.v1.replay.synthetic.archive |
| Test environment directories | gateway/exchange → archive/exchange | individual synthetic/in → synthetic/out/archive |

Franzfer names follow [KFTP/1](../protocol/README.md). Old records and offsets are not transferred. Preserve positions of the old group separately for auditing. Select the transfer mode and freeze the revision before the run begins. In the shadow pass, create an independent set of directories, journals, and topics for each mode.

## Replication order

1. **Shadow verification.** Prepare new topics, groups, rights, and independent copies of one corpus. Disable integration with the handler for shadow receivers. For each pair "original identifier, receiver", record the name, size, SHA-256, owner, attempts, and application confirmation. Treat two identical contents with different identifiers separately.
2. **Stop ingestion.** Pause intake on the source side and hold new originals outside both scanners. Wait for emptying of the old sender's queues and completion of reading by the old receiver group. Check temporary directories and errors. Verify outputs against the application journal per recipient. Zero lag in Kafka does not itself confirm delivery.
3. **Owner change.** Disable the old scanner, disable automatic restart, freeze stop of old handlers. Save a registry snapshot with the last source receipt number, UTC time, positions of old groups, and list of disputed pairs. Assign Franzfer as owner of the next batch, start it and open the entry. For new pairs, record transfer_id and publication_id. Do not connect both scanners to the same directory.
4. **Rollback.** Stop delivery again, disable Franzfer, wait for cessation of distribution and preserve the journal, files, and receipts. Verify them against the external registry. For confirmed recipients, exclude retransmission. Upon proven absence of delivery, forward the original copy to the previous route only after ownership change in the registry. If the old route sends to all and part of the recipients already received the file, block general retransmission.
5. **Uncertainty.** If a file has disappeared from the directory, the hash diverges, or the handler does not confirm the result, isolate the pair and preserve evidence. Check the application journal and operator's decision prior to status change or retry. Lack of receipt does not prove lack of delivery.

Acceptance requires one accountable route per file and recipient, with a verified outcome or recorded uncertainty. In K60 the operator returned only the unissued original to the JVM scanner. The disputed original stayed out of both queues. Repeat the rehearsal against the actual recipient registry and its pickup semantics before a production cutover.
