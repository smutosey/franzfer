# Recurring transmission scenarios

Use the [shared input definitions](scenarios.py) for all clients. From the repository root on Linux or WSL2, check the smoke corpus and duplicate detection without starting Kafka, S3 or any client.

```sh
python3 -B benchmarks/runner/scenarios.py --check --cache /tmp/franzfer-inputs
```

| Scenario | Files | Each | Use |
|---|---:|---:|---|
| `smoke` | 10 | 1 MiB | Default |
| `small-1k` | 1,000 | 10 KiB | Routine small-file load |
| `small` | 10,000 | 10 KiB | Occasional stress test |
| `many` | 1,000 | 1 MiB | Release comparison |
| `half` | 500 | 1 MiB | First half of the same corpus |
| `large` | 3 | 1 GiB | Large-file load |

All non-smoke inputs require `--load`. Keep the seed and cache path identical when comparing builds. For [paired Kafka and JVM results](#paired-kafka-release-review), use `paired.py --report` to read JSONL offline. Use `matched_report.py --resources` to compare client CPU and memory, and `compare.py --parallel` to compare serial and parallel trials of one transport.

## Historical experiments

[Copying and moving](../disk.md) · [Connection break and coordinator failure](../coordinator.md). The `--move` flag in matched.py enables moving exclusively to the receiver. In the results settings this key refers to the archive role. In offset_restart.py it also enables pausing the filled queue by 10 ms.

To reverse the order, repeat GHB with `--orders BHG`. [Recalculation](kafka_bulk_report.py) reads the [main series](../evidence/backends.jsonl), [two additional runs](../evidence/kafka-bulk.jsonl), and [two queue rounds](../evidence/kafka-fetch.jsonl). G restart is checked via `offset_restart.py --profile-g` and `offset_restart.py --profile-g --pickup`.

On a build with queue settings, arguments `--scenario many --load --resources --cpus 2 --memory-mib 2048 --wide --orders GHB` define a separate series for Kafka. G changes the pause of the filled queue to 10 ms. H combines a pause of 10 ms, a queue of 40 MiB, and F parameters. B leaves values at default.

[Log selection and playback](../backends.md) · [Summary](../backend-results.md)

For Kafka the `--wide --orders F BF` parameter launches an expanded group, control, and repeated expanded group. F sets 64 files and 64 MiB for capture, 32 workers, 128 records, and 40 MiB for receipt. D/E profiles use identical synchronization and journal settings. D/E profiles only change limits on count and workers.

On the existing smokec, run `.local/lab-venv/Scripts/python.exe -B benchmarks/runner/offset_restart.py` to stop in the middle of the build. `--pickup` checks the window between output and commit. Add `--durable` to check SQLite FULL with larger groups. For reading the saved S3 object from the previous run, see [refetch_probe.py](refetch_probe.py).

Build [the Linux image and binary](../../docs/validation/build.md). The default volumes are `franzfer-build` and `franzfer-registry`. Prepare a fresh `/build/franzfer-inputs` cache for the current generator. For a registered local lab, `matched.py` and `no_receipts.py` accept `FRANZFER_LAB_PREFIX` and `FRANZFER_BUILD_VOLUME` to reuse a named network and build cache. This does not migrate groups or alter existing subscriptions. Use fresh route names.

[Definitions](scenarios.py) · [Observer](../../tests/acceptance/observer.py) · [Variant A](legacy.md) · [Methodology](../README.md) · [Parallel Processing](../parallel.md) · [Grouping and JVM Profile](../grouped.md) · [Docker in Ubuntu WSL2](../engines.md)

| Profile | Files | Useful bytes per group | Launch |
|---|---:|---:|---|
| smoke | 10 × 1 MiB | 10 × 1 048 576 = 10 485 760 | By default |
| small-1k | 1000 × 10 KiB | 1000 × 10 240 = 10 240 000 | Regular load --scenario small-1k --load |
| small | 10000 × 10 KiB | 10 000 × 10 240 = 102 400 000 | Rare extended check --scenario small --load |
| many | 1000 × 1 MiB | 1000 × 1 048 576 = 1 048 576 000 | Only --scenario many --load |
| large | 3 × 1 GiB | 3 × 1 073 741 824 = 3 221 225 472 | Only --scenario large --load |

For a regular series on small files, use `python -B benchmarks/runner/series.py --variants ABC --rounds 1 --scenario small-1k --load`. To check queue accumulation and large directory handling, retain the small profile. By default, the timeouts for these two profiles are 1800 and 14 400 s respectively, and they can be changed via `--timeout`. Both profiles have identical first 1000 files with the same seed. The Linux observer tracks filenames via inotify, checks the size and SHA-256 of modified files, and performs final directory verification. Event loss terminates the check with an error.

From the root of the project, in PowerShell, execute the required command on already running [standards](../../tests/lab/README.md) with ready [binaries](../../docs/validation/build.md). You can use one existing test environment for B and C sequentially. A Python environment from the test environment instruction and PowerShell 7 are required.

```powershell
$py = '.local/lab-venv/Scripts/python.exe'
& $py -B benchmarks/runner/legacy.py
& $py -B benchmarks/runner/trial.py smokeb B
& $py -B benchmarks/runner/trial.py smokec C
```

To perform a standalone durability test specifically for process shutdown, add the `--process-durability` flag to trial.py. This field is reported as process_durability. [Risks and settings](../../docs/cli.md).

To build release, run `./tools/check/linux.ps1 -Command 'cargo build --release --locked -p franzfer-agent --features s3'` and add `--release` to trial.py. [Timing measurements by stage](../performance.md) are separated from initial debug runs. For [series](series.py), use `& $py -B benchmarks/runner/series.py --variants ABC --rounds 5`. The test order is determined by seed. Runs with errors and sessions with recorded repeats are excluded from the median and individual reports are preserved. Any unsuccessful run results in a non-zero series exit code. Results are stored under `.local/series-*`.

Profile parameters append to the end of any command. Before loading, check available space taking into account cache, copies, journals, all subscribers, broker, and S3 versions. For B and C, you can add --groups 2. Comparison with A is performed with one group. In a separate check, for B/C the `--archive-local` parameter expects ARCHIVED for all receivers, compares file names by receipt identifiers and hashes of all archived copies, including warm-up.

[trial.py](trial.py) creates its own topics and ACLs for a new route without altering the positions of previous groups. Stands, results, and resources of old runs are preserved. All variants use a common cache /build/franzfer-inputs on the franzfer-build volume. For seed 41 and one profile, the bytes are identical. Before publication, SHA-256 copies are verified. The warm-up file is excluded from measurement. In /build/benchmarks/<run> the manifest, observer events, and summary.json remain.

## Comparison under identical limits

[matched.py](matched.py) uses a working smokec and a local JVM artifact from [the instruction](legacy.md). Prepare the cache /build/franzfer-inputs for the required scenario via [scenarios.py --check](scenarios.py) or a regular run. A build of /build/release/franzfer is needed from S3. All three clients work with one broker. Each sender and each receiver are individually limited. The measurement is terminated if cgroup v2 does not show 1 CPU, 640 MiB and disabled swap. A separate monitor is not subject to these limits.

```powershell
$py = '.local/lab-venv/Scripts/python.exe'
& $py -B benchmarks/runner/matched.py --orders BCA CAB ABC
& $py -B benchmarks/runner/matched.py --scenario small-1k --load --wide --orders ABCDE DEBCA CAEBD
& $py -B benchmarks/runner/matched.py --scenario many --load --orders ABC BCA CAB
python -X utf8 -B benchmarks/runner/matched_report.py
```

A — initial JVM, B — Kafka, C — only S3 Claim Check, D and E — B and C with enlarged groups 64/32/32. A new topic and permissions are created for each letter in a dedicated lab. The temporary volume of a specific run is deleted after stopping its clients. Broker, S3, and shared cache data are preserved. A series stop on disk triggers before a new test if free space on the project partition is less than 40 GiB (50 GiB for large with copy, 47 GiB for large with --move due to absence of second copy 3 × 1 GiB). If Docker data resides on another disk, its available space is checked separately by the operator.

Summaries are saved in .local/matched-*/results.jsonl. [matched_report.py](matched_report.py) reads [a recorded series](../evidence/matched.jsonl) or an explicit list of JSONL files from three rounds of each scenario in execution order. The observer records visibility errors even when the final content is correct. A retry is allowed only in case of JVM warm-up failure before measurement starts.

## Check 10 × 1 MiB

| Implementation | Hashes | Strict final result | From the first publication to the last verification |
|---|---|---|---:|
| [A · Kotlin/JVM](../evidence/A.json) | 10/10 | Repeated observation of the name | 3 111 592 771 ns |
| [B · Kafka](../evidence/B.json) | 10/10 | Success | 7 178 023 175 ms |
| [C · S3 Claim Check](../evidence/C.json) | 10/10 | Success | 7 272 434 161 ms |

In [events A](../evidence/A-events.jsonl) for synthetic-000005.enc two reads with the same SHA-256 are observed. Repeated processing cannot be confirmed. For B and C, 10 + 1 final receipts with warm-up are obtained. Preliminary testing of B on the general route encountered an old receipt, so only isolated routes are listed in the table. One functional test in the debug build does not reveal a speed advantage or auto threshold benefit. Subsequently, [repeated measurements and separate load for B/C](../performance.md) were conducted.

```powershell
python -B benchmarks/runner/compare.py benchmarks/evidence/B.json benchmarks/evidence/C.json
```

### Limits and metrics

At [matched.py](matched.py), default limits are 1 CPU and 640 MiB per role. `--cpus 2 --memory-mib 2048` parameters modify these limits for both clients; swap is disabled. The JVM receives half of the limit as Xmx. Flag `--resources` enables [counters](client_usage.py) collection. Examples for 1, 2, and 4 CPUs along with recalculation of results are provided in [under series conditions](../scaling.md). The many scenario requires `--load`.

## External Valkey

The benchmark consumes existing, disposable external servers. Set `AOF_VOLUME` and `RAM_VOLUME` to the corresponding Docker volume names. Each volume must expose the Unix socket as `server.sock` at its root. Socket access grants command access even through a read-only mount. Restrict it to trusted local tests. Match the [durability settings](../../docs/state-backends.md#general-valkey) and record the server version, CPU and memory limits. The runner does not provision Valkey.

For the default 10 × 1 MiB smoke test on an existing Kafka lab, run one mode at a time.

```sh
python -B benchmarks/runner/matched.py --orders B --standard --resources --backend valkey --valkey-volume "$AOF_VOLUME"
python -B benchmarks/runner/matched.py --orders B --standard --resources --backend valkey_ram --valkey-volume "$RAM_VOLUME"
```

## Comparison after switching to direct Valkey

[Methodology](../native-many.md) and [summary](../native-many-results.md). This comparison requires smokec, the JVM client for variant A, a release binary at `/build/release/franzfer`, the shared many input cache and [two external servers](#external-valkey) for the Valkey modes. The S3 variant requires the S3 feature. Each call performs one run. Do not launch multiple instances simultaneously.

```sh
set -- --load --scenario many --cpus 2 --memory-mib 2048 --resources --ephemeral-data
python -B benchmarks/runner/matched.py "$@" --orders A
python -B benchmarks/runner/matched.py "$@" --orders B --standard --backend sqlite
python -B benchmarks/runner/matched.py "$@" --orders B --standard --backend fjall
python -B benchmarks/runner/matched.py "$@" --orders B --standard --backend offsets
python -B benchmarks/runner/matched.py "$@" --orders B --standard --backend valkey --valkey-volume "$AOF_VOLUME"
python -B benchmarks/runner/matched.py "$@" --orders B --standard --backend valkey_ram --valkey-volume "$RAM_VOLUME"
```

For S3 Claim Check replace B with C. The --ephemeral-data option removes only the synthetic ephemeral data topic for this run upon successful final verification. S3 objects remain until separately cleaned by version. Do not use the working bucket. The order of the actual series is specified in [the report](../native-many-results.md).

`python -B benchmarks/runner/native_many.py` recalculate tables based on the existing JSONL. For a new series, pass `--collect` and paths to fresh local/matched-* directories in the order of execution. The --collect command will overwrite benchmarks/evidence/native-many.jsonl and tables. This mode is designed for one run per directory, checksum verification, and counter preservation, including JVM violations.

## Paired Kafka release review

[paired.py](paired.py) reuses the smokec broker, a prebuilt JVM JAR, the Kafka release at `/build/release/franzfer` and the existing `/build/franzfer-inputs/v1-many-41` corpus. Use the same deterministic [generator](scenarios.py) when preparing this cache. The test synchronizes copies before warm-up and measures one client pair at a time. Only verified synthetic data topics created by the run are eligible for removal. Keep the results directory printed at startup. A denotes the JVM client and B denotes the main Franzfer SQLite FULL profile with move on delivery and receipts disabled.

```sh
python -B benchmarks/runner/paired.py --load --orders AB BA AB
python -B benchmarks/runner/paired.py --report benchmarks/evidence/review-many.jsonl
```

The report accepts the generated `paired.jsonl` or concatenated series. It groups by binary SHA-256. For a follow-up check after rebuilding the release executable, use `--orders B B B`. Retain the original ordering in the evidence and disclose separate run blocks. The elapsed time includes any wait for a correct read after an incomplete file. A successful eventual digest does not cancel the first-read error.
