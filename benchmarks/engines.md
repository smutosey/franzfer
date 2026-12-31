# Docker Desktop and standalone Docker in Ubuntu WSL2

## Kafka load, 1000 × 1 MiB

| Indicator | [Desktop](evidence/ready-many-B.json) | [Ubuntu](evidence/ubuntu-many-B.json) |
|---|---:|---:|
| All SHA-256 have been verified, s | 216.427 | 241.742 |
| The latest publication was noted, with | 82.962 | 113.150 |
| By this point, files have been checked | 266 | 259 |
| Sender, time in Kafka send and waiting window, ms, s | 4.391 | 3.949 |
| sender, journal for the entire interval, s | 77.438 | 97.819 |
| Receiver, journal, cs | 67.120 | 70.718 |
| Receiver, directory synchronization, s | 70.771 | 81.567 |
| Receiver, build synchronization and output copy, s | 36.307 + 36.188 | 41.821 + 40.396 |
| Receipts noted, s | 217.311 | 242.577 |

One pair. On Ubuntu, it took 100 × (241.742 / 216.427 − 1) ≈ 11.7% more time. Both had 1000 checked files, 1001 final confirmations with warm-up and zero session restarts by counter. Process timers were measured until confirmation polling. Within the interval, Ubuntu had one auxiliary wsl.exe call for progress reading that did not respond in time. The subsequent request and full run completed. The reason for the timeout could not be determined.

Data for demonstrating the advantage of one engine under any loads are insufficient. Switching to Ubuntu did not eliminate synchronous write latency in this test. [Analysis of stages](stages.md) and [log comparison](journal-choice.md).

## What was compared

Both engines reported the Linux kernel 6.18.58.1-microsoft-standard-WSL2. In Desktop, the desktop-linux context and the franzfer-build volume were used. In Ubuntu 26.04, a separate dockerd was launched with an isolated data directory and a Unix socket. For login, journal, temporary files, and exit, the runtime directory on ext4 in Ubuntu is used. Sources and configuration are available for read-only access from the project on disk C. The PowerShell command itself does not specify where the agent is executed.

In [paired tests](evidence/engines.json) one release binary with SHA-256 `aee174fcdbc11bdb977e5cea5479d8312f0af1607fe7ac08607919e6779e9af8`. Both variants use the previous brokers and storage. In Desktop access is over the network test environment, in Ubuntu via host network and published loopback ports. The observer runs in the first case in franzfer-dev:local, in the second in python:3.13-slim-bookworm. The volume, network path, and observer environment change. This comparison evaluates two client startup methods. The brokers and RustFS in Ubuntu were not ported.

| 10 × 1 MiB | Median Desktop, s | Median of Ubuntu, s | Ubuntu victories | Median of differences by pairs |
|---|---:|---:|---:|---:|
| B · Kafka | 2.391 | 2.346 | 3 of 3 | −14.25% |
| C · S3 | 1.779 | 2.708 | 1 of 3 | +52.22% |

Three rounds with alternating order. First, for each pair 100 × (Ubuntu / Desktop − 1) is computed, then the median is taken. The ratio of individual medians yields another number. In all 12 cases, sizes, SHA-256, and receipts were verified. The first test run of Ubuntu before the series matched the binary hash and passed verification, and is not included in the table.

## Local disk

Both engines performed the same [executable test](../crates/franzfer-state/examples/parallel_io.rs) in python:3.13-slim-bookworm without network. Files were pre-loaded into memory. The measurement includes creating threads, creating and writing ten separate 1 MiB files, sync_all for each, and re-reading with SHA-256. The order of series is Desktop, Ubuntu, Ubuntu, Desktop. Eight [measurements](evidence/engines-disk.csv) per engine. The median in ms equals half the sum of the fourth and fifth sorted values, divided by 10⁶.

| Simultaneously file(s) | Desktop, ms | Ubuntu, ms |
|---:|---:|---:|
| 1 | 377.66 | 369.58 |
| 2 | 282.08 | 398.92 |
| 4 | 281.33 | 416.81 |
| 8 | 170.79 | 331.82 |

With one stream, the intervals overlap. For Desktop, 231 to 671 ms; for Ubuntu, 267 to 742 ms. In this test, switching the engine did not show a consistent speedup in synchronous writing.

## Repetition

Ready-to-run smokeb and smokec stands, port availability from Ubuntu, franzfer-dev:local and python:3.13-slim-bookworm images in Desktop, smoke cache with seed 41. Script does not include Docker system service or modify iptables rules. Run only in local test environment. Example for separate directory. Keep the process running in the first console during verification.

```powershell
$d = '/var/tmp/franzfer-engine-17985933'
wsl -d Ubuntu -u root --exec bash tools/check/wsl-docker.sh start $d
```

On the second console, after build and between tests, synchronize the binaries. For comparison of saved data, it is sufficient to keep the last command.

```powershell
$d = '/var/tmp/franzfer-engine-17985933'
./tools/check/linux.ps1 -Command 'cargo build --release --locked -p franzfer-agent --features s3 && cargo build --release --locked -p franzfer-state --example parallel_io'
wsl -d Ubuntu -u root --exec bash tools/check/wsl-docker.sh sync $d
wsl -d Ubuntu -u root --exec bash tools/check/wsl-docker.sh disk $d
python -B benchmarks/runner/engines.py --wsl-engine $d
python -B benchmarks/runner/trial.py smokeb B --release --wsl-engine $d --scenario many --load
python -B benchmarks/runner/engines.py --report benchmarks/evidence/engines.json
```

Stop running dockerd in the first console only via Ctrl+C. Windows Desktop, Ubuntu directories, and the actual stands are preserved. In series.py, the --wsl-engine parameter applies to clients B and C. For A, the original JVM environment is retained.
