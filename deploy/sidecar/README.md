# Running Franzfer as a sidecar

[Pod](pod.yaml) starts receiver `archive` of route `packages` as [native sidecar Kubernetes](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/). The container `franzfer` remains running after the application starts. It reads from Kafka and transfers validated files to directory `/data/exchange`. Container `application` sees only this [subdirectory of a volume](https://kubernetes.io/docs/concepts/storage/volumes/#using-subpath) along path `/incoming`. A placeholder checks directory availability and does not modify files. To enable real processing, replace it with an application that accounts for the possibility of redelivery. If it retrieves files with deletion, provide records only to this subdirectory.

## Conditions

* Cluster with support for `SidecarContainers` and CSI driver with [ReadWriteOncePod](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes). For [PVC](claim.yaml), volume of 32 GiB is selected. Choose class and size based on actual queue, file retention, and archive volume. Verify locks, synchronization, and transfer between inbox and exchange on the same volume. The receiver must have a single active route owner.
* In [Job](provision.yaml) and [Pod](pod.yaml), a local [image](../container/README.md) `franzfer:kafka` with policy `Never` is used. Upload the same image to appropriate nodes or specify your registry, verified digest, and pull policy in both files. For example, Bash and its TCP support are required. Configuration and keys are provided from separate ConfigMap and Secret. Use an isolated namespace and a certificate for the receiver role only.
* The mounted volume should provide access with UID/GID 10001. [Agent checks](../../crates/franzfer-agent/src/control.rs) the owner and closed permissions `state/control`, expecting mode 0700. With support for [fsGroupChangePolicy](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/#configure-volume-permission-and-ownership-change-policy-for-pods), the `OnRootMismatch` setting allows avoiding recursive permission changes on reconnection. If the CSI itself assigns permissions, verify the driver's behavior when the Pod is replaced.
* Configure [TOML](franzfer.toml) for your broker and sender. In the example, one section, profile `standard`, SQLite FULL, and moves. Before the first run, prepare topics, permissions, and initial group offsets according to [Kafka rules](../../plan/kafka.md). The receiver declaration and route parameters must match on both sides.

## Initialization of a new route

Commands are executed from the project root in Bash for the specified test namespace. Set `TLS_DIR` to the local directory of certificates. **Do not apply the entire manifests directory with a single command.** Jobs and the work Pod require exclusive access to a single PVC.

```bash
set -eu
: "${NS:?Set NS}" "${TLS_DIR:?Set TLS_DIR}"
kubectl -n "$NS" create configmap packages-archive-config-v1 \
  --from-file=deploy/sidecar/franzfer.toml --from-file=deploy/sidecar/probe.sh
kubectl -n "$NS" create secret generic packages-archive-tls \
  --from-file="$TLS_DIR/ca.pem" --from-file="$TLS_DIR/archive.pem" --from-file="$TLS_DIR/archive.key"
kubectl -n "$NS" create -f deploy/sidecar/claim.yaml
kubectl -n "$NS" create -f deploy/sidecar/provision.yaml
kubectl -n "$NS" wait --for=condition=complete --timeout=10m job/packages-archive-provision
kubectl -n "$NS" logs job/packages-archive-provision
```

For a new volume Job, it checks the configuration, creates both directories without `mkdir -p`, and calls `init`. A retry with existing directories will result in an error. `backoffLimit: 0` and `restartPolicy: Never` are specified. [Even with a single Kubernetes specification, the program may be restarted](https://kubernetes.io/docs/concepts/workloads/controllers/job/#handling-pod-and-container-failures). In case of failure, check the volume, journal, and Kafka offsets before taking any further actions. Automatic reinitialization is not provided.

## Working run

Ensure that the Job completes successfully and releases the volume, and that the previous owner is stopped. The work Pod invokes only `run`. When replacing, use the same PVC and route configuration. Upon loss of the journal, restore the consistent snapshot according to [recovery instructions](../../docs/recovery.md). Re-running the Job on a fresh volume may break the journal's link to committed positions.

```bash
kubectl -n "$NS" create -f deploy/sidecar/pod.yaml
kubectl -n "$NS" wait --for=condition=Ready --timeout=10m pod/packages-archive
kubectl -n "$NS" logs packages-archive -c franzfer
kubectl -n "$NS" exec packages-archive -c franzfer -- /bin/bash /etc/franzfer/probe.sh ready
kubectl -n "$NS" exec packages-archive -c application -- /bin/bash -ec 'test -r /incoming && test ! -e /data/state && test ! -e /etc/franzfer-tls/archive.key'
```

The environment values `FRANZFER__EXCHANGE`, `FRANZFER__STATE`, and `FRANZFER__BOOTSTRAP` override the corresponding TOML keys. When changing paths to initialization, update both manifests simultaneously, `mkdir`, `subPath` and [the validation script](probe.sh). The port `FRANZFER__MONITOR` must also match the validation. For [additional archival copy](../../docs/archive.md), mount the agent-only directory and set `FRANZFER__ARCHIVE_DIR` in Job and sidecar to `init`.

## Checks and completion

* [Execution probes](https://kubernetes.io/docs/concepts/workloads/pods/probes/) inside the agent check that the SQLite file is not empty and read the [HTTP response](../../crates/franzfer-agent/src/telemetry.rs) from `127.0.0.1:9090`. The external port is not published. Pods share a common network address, so the application can also access local metrics. Do not place untrusted containers in such a Pod.
* `startupProbe` waits for `/live`. The application may start before Kafka connectivity is established. `readinessProbe` requires `/ready`, including disk space availability. A readiness failure leaves processes running. `livenessProbe` uses `/live` with a 30-check threshold every 20 seconds, providing grace time for long-running operations. Tune intervals for the slowest disk and largest file.
* To stop, remove the Pod properly with waiting for completion. When [native sidecar shutdown](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/#sidecar-containers-and-pod-lifecycle) Kubernetes first stops the main application. The Pod is allocated 300 seconds, part of which is taken by the application. [Franzfer handles SIGTERM](../../crates/franzfer-agent/src/main.rs). Ensure the agent completes the current operation. Do not rely on this interval as a guarantee of delivery.
* In the isolated environment, before acceptance, verify the SHA-256 of the test file in `/incoming`, pod replacement with PVC preservation, absence of duplication after external disassembly, and failure to start on a separate empty test volume. To check the empty volume, do not remove the working journal. Pod build, CSI reattachment, and recovery must be verified specifically on the target cluster.
