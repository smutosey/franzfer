# Franzfer sidecar validation

[Scenario](../../tests/acceptance/sidecar.py) · [Final build results](../../benchmarks/evidence/sidecar-final.json) · [Kubernetes template and constraints](../../deploy/sidecar/README.md)

## Build and tests

[Cargo results](../../benchmarks/evidence/r8-checks.json) are obtained by summing test result lines for each profile [Linux](../../tools/check/check.sh) and [Windows](../../tools/check/windows.ps1). Profiles contain overlapping tests. Both platforms underwent formatting and Clippy. The table does not contain separate Docker scenarios from this report.

| Platform | Profile | Have passed | Errors | Skipped |
|---|---|---:|---:|---:|
| Linux | --no-default-features | 123 | 0 | 7 |
| Linux | --all-features | 141 | 0 | 15 |
| Windows | --no-default-features | 124 | 0 | 7 |
| Windows | --all-features | 142 | 0 | 15 |

## Functional run

Docker Desktop, Linux, Kafka with TLS on existing smokec setup. Two containers share network space. External application mounts only the exchange subtree. For Franzfer, the image filesystem is accessible only for read, UID/GID 10001, capabilities stripped. Allocated 2 CPU and 1 GiB without additional swap. Five instances run under a common process manager, each with its own SQLite FULL journal and loopback port. One receiver has an archive before delivery. Parameters are passed via TOML and environment.

| What was checked | Result and calculation |
|---|---|
| Source data | Warm up 10 × 1 MiB, then 98 × 10 files of 10 KiB and another 10 files of 10 KiB after restart. Total 1 000 files |
| Subscribers and delivery | 500 deliveries per each of two routes. Two receivers on the first route, one on the second. 500 × 2 + 500 = 1 500 files verified by SHA-256, the application immediately deleted read files |
| Archive | All 500 SHA-256 hashes matched after completion of both runs. The full set was verified taking into account duplicate values |
| Stop | Two successful SIGTERM exits. After restarting on the same volume without init with a two-second wait and the next round of retries, no further occurrences were detected |
| Logs | 2 490 + 40 JSON events without extraneous lines. Control strings for paths, names, and keys have been verified |
| Export | Until restart, out of 990 deliveries, 990 have publication, at least one delivery and receipt with a common identifier. For HTTP 503 local test receiver, 75 dropped events were accounted for. The last 10 files reached all recipients. |
| Observability | All five endpoints responded. [Prometheus and Grafana](../../benchmarks/evidence/monitoring.json) were individually verified by snapshots |

The time from start to finish according to the finished and started fields is 204.72 s including container startup, checks, pauses, restarts, and shutdowns. Other checks were performed during the experiment. For speed comparison, use [separate load tests](../../benchmarks/README.md).

In [failure check](../../benchmarks/evidence/sidecar-peer.json) one of five worker processes is forcibly terminated after group readiness. The other four recorded the event stopped, the control process exited with code 1. After restarting on the same state, the group accepted the next batch. A failure during specific file writing was not modeled here.

## Memory

The scenario reads `/proc/*/status`, the number of open descriptors and `memory.current` after each run. The sum of RSS double-counts shared pages. The cgroup includes the file cache. For allocation analysis, we compare RssAnon first. All values below are obtained from the samples array [final run](../../benchmarks/evidence/sidecar-final.json).

| Metric | Parties 1–10, median | Parties 89–98, median | Maximum among 99 observations |
|---|---:|---:|---:|
| RssAnon, KiB | 24 202 | 27 206 | 27 368 |
| RSS sum, KiB | 100 958 | 103 962 | 104 124 |
| Descriptors | 160 | 160 | 161 |
| Flows | 78 | 78 | 78 |
| Cgroup, byte | 50 835 456 | 79 953 920 | 80 703 488 |

The difference in median RssAnon is (27206 − 24202) / 1024 ≈ 2.93 MiB. After restart and one run, 24208 KiB was obtained. The metric line counters for each instance remained constant. Longer series and repeated disconnections are needed to draw conclusions about memory stabilization.

In [the previous series](../../benchmarks/evidence/sidecar-soak.json) all five processes recorded a Kafka error and position waiting at the coordinator. According to [events](../../benchmarks/evidence/sidecar-events.jsonl), the interval from paused to recovered within one node ranged from 10 833 to 10 854 ms. The transition from partition 85 to 87 was accompanied by an increase in RssAnon sum from 29 280 to 32 216 KiB. The cause of broker failure and the memory increase at that moment could not be determined separately.

### Valgrind

In [original init](../../benchmarks/evidence/sidecar-before-memcheck.log) 120 bytes of direct and 960 bytes of indirect losses on five clients. In the log handler [a reference to the main queue was fixed](../../crates/vendor/rdkafka/PATCH.md). [Repeated init](../../benchmarks/evidence/sidecar-after-memcheck.log) showed zero in both categories. Separately, environment variable names collection was simplified in the [control process](../../crates/franzfer-agent/src/supervisor.rs) after a Memcheck warning.

On the final binary file, [a separate short run](../../benchmarks/evidence/sidecar-vg.json) was run with Memcheck and a 3 GB instrumentation limit. 30 deliveries, 45 receipts, and 15 archives were checked. In [first](../../benchmarks/evidence/sidecar-vg.0.memcheck) and [repeatedly](../../benchmarks/evidence/sidecar-vg.1.memcheck) runs, all six processes completed without recorded direct or indirect losses. Each of the five child processes has one 64-byte block in the "possibly lost" category, totaling 320 bytes per run. The stack traces lead to the creation of a std::thread object. This category is not excluded from reports. The check does not prove the absence of leaks over an arbitrary interval.

### Monitoring

[Check](../../tests/acceptance/monitoring.py) raises isolated containers with a shared network but no external interface. Screenshots of five /metrics addresses from a functional run are reproduced. Promtool accepted seven rules, Prometheus 3.5.0 showed health=ok for all seven. Grafana 12.1.1 accepted the franzfer-routes panel. The script read saved 16 panels via API, executed their expressions in Prometheus, and obtained five series for link graphs and zero missed subscribers. [Report](../../benchmarks/evidence/monitoring.json). This test does not verify visual rendering, latency dynamics, or notification delivery. In the trace test, a local HTTP OTLP JSON receiver is used.

`promtool test rules` version 3.5.0 was run separately with [synthetic time series](../../deploy/monitoring/alerts.test.yml). All seven alerts, including the absence of one of two subscribers and a delay in alert appearance up to five minutes, were verified to trigger and clear.

In [a separate run with OpenTelemetry Collector 0.135.0](../../benchmarks/evidence/sidecar-otel.json), the test receiver forwarded the original request body to loopback port 14318 and verified HTTP 200 responses and the absence of dropped events. 180 events were confirmed for 20 transmissions until restart, after which the receiver intentionally returned HTTP 503. The collector used the debug exporter. Storage in Tempo and transitions from Grafana were not verified here.

## How to repeat

Ready-made test setup smokec, synthetic certificates, and Python environment from tests/lab. Each series creates two separate topic pairs with a random suffix. Data in Kafka remains until its retention period expires. The script removes only temporary containers and the series' volume. Prepare a Linux image with the executable at /usr/bin/franzfer, for example based on [Dockerfile](../../deploy/container/Dockerfile). Image tag for verification — franzfer:sidecar-qa. In this run, the existing image franzfer:qa-kafka is updated with a new binary without S3. Hashes of images and files are preserved in the reports.

```sh
python tests/acceptance/sidecar.py --rounds 98 --output .local/run.json --metrics .local/metrics.json
python tests/acceptance/monitoring.py --metrics .local/metrics.json --output .local/prom.json
docker build -t franzfer:memcheck -f tests/acceptance/memcheck.Dockerfile tests/acceptance
python tests/acceptance/sidecar.py --rounds 1 --memcheck --image franzfer:memcheck --output .local/memory.json
python tests/acceptance/sidecar.py --rounds 1 --crash-worker --output .local/peer.json
python tests/acceptance/sidecar.py --rounds 1 --otel --output .local/otel.json
```

[Open R8](../../plan/operations.md) checks include Kubernetes with a real PVC, OS services, S3 load, and long-term memory testing.
