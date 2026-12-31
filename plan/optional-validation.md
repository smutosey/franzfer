# Validation outside the local queue

[Development board](board.md) · [Original acceptance criteria](release.md) · [Local release decision](../docs/validation/main.md)

R8.6 belongs to the deployment owner. Use only checks relevant to the intended installation. A local build, a passing test or a packaged service gives no production approval. Record the exact artifact hash, environment, independent observations and rollback result when qualifying a site.

## Local support limits

- **Input and storage.** [Polling](../docs/scanning.md) expects ready files published by atomic rename. Do not rely on a watcher or cross-volume capture. Keep parent directories private. [Ownership tests](../docs/validation/tasks/R3.3.md) do not cover active replacement of ancestors. Windows directory sync currently performs no OS operation.
- **Recovery.** [Route revisions](../docs/validation/tasks/R3.2.md) are bound to state. Automatic migration of pending transfers to another policy is outside the profile. [Quarantine](../docs/validation/tasks/R4.8.md) preserves an incident and blocks progress. Trusted terminal rejection and audited disposal remain unsupported. Preserve the journal and evidence. Never skip the failed offset or fabricate a receipt. Use [pickup reconciliation](../docs/pickup.md) only for uncertain handoff.
- **Evidence.** [Reconnect and RSS samples](../docs/validation/memory.md) cannot exclude slow leaks. [Kafka cases](../docs/validation/tasks/R4.11.md) span multiple builds. [Offsets](../docs/state-backends.md) can repeat a delivery after pickup before commit. No result from those runs establishes a throughput guarantee.

## Checks when a deployment requires them

| Area | Scope |
|---|---|
| Kafka | [Target authentication](../docs/validation/compatibility.md), [ACL and replication policy](../docs/validation/tasks/R4.2.md), [broker queue saturation and replica loss](../docs/validation/tasks/R4.3.md). Exercise coordinator migration only on a suitable multi-broker installation. |
| Services and storage | [System-wide Linux installation](../docs/validation/tasks/R6.4.md), [Windows SCM and account ACLs](../docs/validation/tasks/R6.5.md), reboot, power failure and [restore on a clean host](../docs/offline.md). |
| Kubernetes | [Chart and probes](../docs/validation/tasks/R6.7.md) have local results. An optional isolated kind or k3s run can check Pod startup and restart. Real CSI fencing, volume reattachment and loss of the previous writer require the intended storage and cluster. |
| Operations | [Alert delivery, incident logs and trace correlation](../docs/validation/tasks/R6.9.md), sequential offsets handover, sustained memory and resource limits under representative load. Never run two offsets owners against the same output. |
| Rollout | [Switch and rollback](../docs/validation/tasks/R7.3.md) with the actual application, representative performance on the chosen host and an explicit site decision before deployment. |
