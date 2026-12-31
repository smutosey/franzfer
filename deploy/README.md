# Deploying Franzfer

[Manifest for multiple routes](examples/routes.toml) · [Environment Variables](../docs/routes.md) · [Sidecar with PVC](sidecar/README.md) · [Grafana and Prometheus](monitoring/README.md)

[Overview](../README.md) · [Stage R6](../ROADMAP.md) · [Testing](../tests/README.md)

The [0.1.0 packages](../CHANGELOG.md) include a [Debian sender](linux/franzfer.toml.example) and [Windows receiver](windows/franzfer.toml.example) example for the same Kafka route. Either platform can send or receive. Replace the sample identities, Kafka endpoint, keys and paths before initialization. See [checks and limitations](../docs/validation/release-0.1.0.md).

| Objective | Artifacts | Pre-release check |
|---|---|---|
| Windows | [windows/](windows/README.md) — installer, `franzfer.exe`, service `Franzfer` | Account permissions, stop via SCM, file locking, restart after reboot |
| Linux | [linux/](linux/README.md) — package and unit `franzfer.service` | Unprivileged user access, termination by SIGTERM, recovery after restart |
| Container | [container/](container/README.md) — build of OCI image `franzfer` | Works without root, configuration readable only, state on a separate volume |
| Kubernetes | `helm/franzfer/` — Helm chart `franzfer` | Pod migration with journal preservation, exception of simultaneous delivery by two instances, stop on volume loss |

For each delivery, record the Franzfer version, supported [KFTP](../protocol/README.md) version, processor architecture, presence of S3, native dependencies, and checksums. A variant without S3 must reject configurations requiring access to objects.

When moving the agent, preserve the receiver's identity, the journal, and files from the working area together. Before starting on the new node, confirm the shutdown of the old owner. Details in [recovery procedure](../docs/recovery.md). Do not include working secrets, archives, or internal addresses in the image, package, or configuration example.
