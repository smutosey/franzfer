# Helm for one Kafka route owner

By default [chart](franzfer/values.yaml) creates a paused Deployment. Assign a separate PVC for each role. **If the previous process can still write to it, pause the switch.** In [local testing](../../docs/validation/tasks/R6.7.md) the cluster and CSI were not involved.

## Setup

1. Check the CSI driver and [ReadWriteOncePod](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes) on the selected storage class. ReadWriteOnce mode allows multiple Pods on a single node. Specify a pre-created PVC in `claim`. For SQLite FULL, stable locks, file and directory synchronization, volume copy, and hard links on the same volume are required. Do not use a shared network directory. [Agent checks](../../crates/franzfer-agent/src/fs.rs)
2. On PVC prepare directories `state` and `exchange`, accessible to UID/GID 10001. On remounting, `state/control` must retain owner and mode 0700. Chart specifies [OnRootMismatch](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/#configure-volume-permission-and-ownership-change-policy-for-pods). When delegating permissions to the CSI driver, verify its behavior separately. [Permission check](../../crates/franzfer-agent/src/control.rs)
3. For a new receiver, adapt [franzfer.toml](franzfer.toml). Agree on the route, revision, sender, subscribers, sections, initial positions, and ACL. Specify a constant `storage_id`. In the SQLite example, FULL and `move_on_delivery = true`. After delivery, the agent does not save an additional copy in inbox. [Delivery order](../../docs/cli.md)
4. Prepare a ConfigMap with key `franzfer.toml` and a Secret with TLS files for the role. In `values.local.yaml`, specify the names via `configMap`, `certSecret`, and `claim`, as well as a verified image by digest via `image`. Do not include key contents in values. The image needs Bash with TCP support. [Container paths and permissions](../container/README.md)
5. Verify `monitor = "127.0.0.1:9090"` with `monitorPort: 9090`. The chart parameter changes only the probe port. For an existing journal, preserve the configured agent address. The `monitor` field is part of [configuration fingerprint](../../crates/franzfer-agent/src/config.rs). If monitoring was previously disabled, the probe will not pass. Before updating, coordinate journal binding migration. Do not run a new `init` to fix readiness.

## Render and startup order

The following commands from the project root check and display only manifests.

```sh
helm lint --strict deploy/helm/franzfer -f values.local.yaml
helm template packages deploy/helm/franzfer -f values.local.yaml --set workload=stopped
helm template packages-bootstrap deploy/helm/franzfer -f values.local.yaml --set workload=init
helm template packages deploy/helm/franzfer -f values.local.yaml --set workload=run
```

For a new volume, after verifying initial positions, separately launch the Job through the accepted deployment process. It has its own label, `parallelism: 1`, `completions: 1`, `restartPolicy: Never`, and `backoffLimit: 0`. [Kubernetes allows program restart](https://kubernetes.io/docs/concepts/workloads/controllers/job/#handling-pod-and-container-failures). Upon failure, first check the journal, the volume, and the positions. After successful completion of the Job, wait for PVC release. Only then authorize `run`.

To update, first transition the current release to `stopped`. Confirm termination of the old process and loss of access to the previous node via CSI and storage. Verify PVC, PV, and `storage_id` identifiers. Preserve the same journal. Then transition the release to `run`. When manually deleting a Pod [Recreate](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#recreate-deployment), replacement may start before the old Pod completes. In case of lost journal, use [recovery](../../docs/recovery.md).

## Readiness and stop

[The probe](franzfer/templates/workload.yaml) is performed in the container. It checks for a non-empty journal or storage marker and an HTTP 200 response from the local `/ready`. [The agent](../../crates/franzfer-agent/src/telemetry.rs) takes into account session readiness, activity within the last 120 seconds, and free space beyond the reserve. This is the state of the last agent check. There is no individual request to the broker for each probe.

Checks run every 10 seconds with a 4-second timeout and a threshold of two errors. [Loss of readiness](https://kubernetes.io/docs/concepts/workloads/pods/probes/) does not restart the container on its own. The chart does not link restarts to Kafka availability. When `UNCERTAIN`, use [status and inspect](../../docs/cli.md#reconciling-uncertain-delivery-at-the-receiver). The default grace period is 300 seconds. Tune it longer than the measured duration of the longest operation with a margin. [SIGTERM handling](../../crates/franzfer-agent/src/main.rs)

To run jointly with the application, use [sidecar example](../sidecar/README.md) with its own paths and configurations. Provide the application with only the `exchange` subdirectory. Do not run the sidecar and a separate Deployment simultaneously for the same role.
