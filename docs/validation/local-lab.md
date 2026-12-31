# Retained development lab · 2026-12-31

[Local access](../../tests/lab/README.md#local-kafbat-ui) · [Kafbat v1.5.1](https://github.com/kafbat/kafka-ui/releases/tag/v1.5.1) · [Configuration](https://ui.docs.kafbat.io/configuration/configuration-file)

Kept the two Kafka brokers, one RustFS server and the two existing external Valkey instances. Added `franzfer-lab-kafbat` using `ghcr.io/kafbat/kafka-ui@sha256:c0585fdfed6a9b8adedc3b0965113d4a84f292d61e58a2c7dcc603394defb7d1`. No port is published for the UI broker listeners. Only the HTTP interface is published on loopback. The UI uses a dedicated client certificate. Its Kafka grants allow topic reads, group and cluster descriptions and configuration inspection. Dynamic configuration is disabled.

| GET /api/clusters | State | Read only | Original topics | Added route topics | Total including internal |
|---|---|---|---:|---:|---:|
| Franzfer | ONLINE | true | 1972 | 5 | 1977 |
| JVM | ONLINE | true | 13 | 5 | 18 |

Counts are a snapshot. The [route provisioner](../../tests/lab/provision.py) creates one data topic, two replay topics and two receipt topics. The topic list in the browser can hide internal topics. For both clusters, a request to [the v2 message endpoint](https://github.com/kafbat/kafka-ui/blob/v1.5.1/contract-typespec/api/messages.tsp) with `limit=1&mode=EARLIEST` returned HTTP 200 and a MESSAGE event. The sampled topics were `franzfer.v1.data.bench086f9957db6fe6c1` and `legacy.synthetic.files`. Retention can remove these records.

The original topic names remain available. Historical topics, bucket names and the internal RustFS pool path were retained to preserve data. Docker resources and the new route use Franzfer names. Before removing the stopped originals, the main cluster ID and original topic list matched. The fingerprint of 422 existing object versions and delete markers matched across the copy. The fingerprint covers sorted key, version ID, ETag and size tuples, without rehashing payloads. Both [lab probes](../../tests/lab/provision.py) passed, including denial of cross-recipient receipt access.

Cleanup removed 17 retired containers plus 3 stopped originals after migration, and 33 plus 7 associated anonymous volumes. The six remaining project containers include Kafbat. Other projects were excluded. The main and JVM broker certificates expire on 2027-01-12 UTC. The separate UI certificates expire on 2027-01-14 UTC.

## Client checks

The [Linux checks](../../tools/check/check.sh) passed formatting and Clippy with warnings denied. Summing Cargo test result lines separately per feature set gave 252 passed, 13 ignored with no default features and 271 passed, 21 ignored with all features. No failures. The two sets overlap. The Linux Kafka debug packaging script built with `valkey-tls` and the routes example passed offline configuration validation. See [external Valkey checks](valkey.md#external-discovery) for live coverage.
