# Moving a route to Franzfer

1. Provision [new Kafka topics and groups](../protocol/README.md) and separate state and exchange directories. Never import offsets across wire formats.
2. Run a shadow copy outside the application intake. Compare file IDs, lengths and SHA-256 with an independent manifest.
3. Stop intake, drain pending work and record the last confirmed handoff. Ensure only one scanner owns the live input before resuming.
4. For rollback, stop Franzfer and reconcile the manifest with the application. Resubmit only files known to be undelivered. Isolate uncertain handoffs for review.

The [local rehearsal](validation/tasks/R7.3.md) used a simulated recipient. For a change within Franzfer see [namespace migration](cli.md#kafka-namespace-migration).
