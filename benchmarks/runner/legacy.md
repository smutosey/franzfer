# Variant A · Kotlin/JVM

From the project root in PowerShell while the local test environment `legacya` is already running execute

```powershell
.local\lab-venv\Scripts\python.exe -B benchmarks/runner/legacy.py
```

[Script](legacy.py) requires [test environment dependencies](../../tests/lab/requirements.txt), keytool in PATH, Docker with volume-subpath support, images franzfer-dev:local and Gradle from [passports A](../../docs/validation/tasks/R7.3.md). Expected is `.local/legacy-build/artifact/kafkafiletransport-1.0.0-local-all.jar` with SHA-256 from the profile. Rebuilding, restarting the test environment, and access to S3 are not included in the procedure.

Each run creates a random ID, topic `legacy.synthetic.<ID>.files` with one partition, group `legacy.synthetic.<ID>.archive` and their ACL. They are stored in the test environment. Certificates are taken from the local profile. Passwords are generated for the duration of the run. The script removes only two own JVM containers and temporary configurations. JVM limits — 1 CPU, 640 MiB, `-Xmx320m`.

[Scenario](scenarios.py) by default uses input data cache on the franzfer-build volume, seed 41, 10 files of 1 MiB each and one group. [Linux process](legacy_observe.py) performs a separate warm-up and launches [monitor](../../tests/acceptance/observer.py) with a 5 ms pause between passes. Additional parameters are available through `--help`. Load scenarios require explicit `--load`.

The data remains in `/build/benchmarks/<ID>` on the franzfer-build host. Copies of manifest.jsonl, events.jsonl, and summary.json are available in `.local/legacy-build/<ID>/`. If the delivery verification fails, the script returns a non-zero exit code even when the complete set of correct hashes is present.

## Observation legacya-87709af6e089

According to summary.json, 10 × 1048576 = 10485760 bytes were checked in 3111592771 ns from publication start to the last valid delivery. Gaps are absent, `complete=true`, but `ok=false`. In events.jsonl for synthetic-000005.enc there is `valid` followed by `duplicate` with identical size and SHA-256. The observer re-reads the name after file attributes change or after re-occurrence. These events do not confirm application re-processing. This is a single functional verification, without load testing.
