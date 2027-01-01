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

All non-smoke inputs require `--load`. Keep the same seed across builds.

Build [the Linux image and binary](../../docs/validation/build.md). The default volumes are `franzfer-build` and `franzfer-registry`. Prepare a fresh `/build/franzfer-inputs` cache for the current generator. For a registered local lab, `matched.py` and `no_receipts.py` accept `FRANZFER_LAB_PREFIX` and `FRANZFER_BUILD_VOLUME` to reuse a named network and build cache. This does not migrate groups or alter existing subscriptions. Use fresh route names.

```powershell
$py = '.local/lab-venv/Scripts/python.exe'
& $py -B benchmarks/runner/trial.py smokeb B
& $py -B benchmarks/runner/trial.py smokec C
```

To perform a standalone durability test specifically for process shutdown, add the `--process-durability` flag to trial.py. This field is reported as process_durability. [Risks and settings](../../docs/cli.md).

To build release, run `./tools/check/linux.ps1 -Command 'cargo build --release --locked -p franzfer-agent --features s3'` and add `--release` to trial.py. [Timing measurements by stage](../performance.md) are separated from initial debug runs. For [series](series.py), use `& $py -B benchmarks/runner/series.py --variants BC --rounds 5`. The test order is determined by seed. Runs with errors and sessions with recorded repeats are excluded from the median and individual reports are preserved. Any unsuccessful run results in a non-zero series exit code. Results are stored under `.local/series-*`.

Profile parameters append to the end of any command. Before loading, check available space taking into account cache, copies, journals, all subscribers, broker, and S3 versions. For Kafka (B) and S3 (C), you can add --groups 2. In a separate check, for B/C the `--archive-local` parameter expects ARCHIVED for all receivers, compares file names by receipt identifiers and hashes of all archived copies, including warm-up.

[trial.py](trial.py) creates its own topics and ACLs for a new route without altering the positions of previous groups. Stands, results, and resources of old runs are preserved. All variants use a common cache /build/franzfer-inputs on the franzfer-build volume. For seed 41 and one profile, the bytes are identical. Before publication, SHA-256 copies are verified. The warm-up file is excluded from measurement. In /build/benchmarks/<run> the manifest, observer events, and summary.json remain.

## External Valkey

The benchmark consumes existing, disposable external servers. Set `AOF_VOLUME` and `RAM_VOLUME` to the corresponding Docker volume names. Each volume must expose the Unix socket as `server.sock` at its root. Socket access grants command access even through a read-only mount. Restrict it to trusted local tests. Match the [durability settings](../../docs/state-backends.md#general-valkey) and record the server version, CPU and memory limits. The runner does not provision Valkey.

For the default 10 × 1 MiB smoke test on an existing Kafka lab, run one mode at a time.

```sh
python -B benchmarks/runner/matched.py --orders B --standard --resources --backend valkey --valkey-volume "$AOF_VOLUME"
python -B benchmarks/runner/matched.py --orders B --standard --resources --backend valkey_ram --valkey-volume "$RAM_VOLUME"
```
