# Franzfer Delivery Monitor

Root project check does not require external packages.

```text
python3 -B -m unittest discover -s tests/acceptance -p "test_*.py" -v
```

[Observer](observer.py) matches each file by recipient and name. The [lab CLI](../lab/generate.py) and the [benchmark driver](../../benchmarks/runner/README.md) use the same deterministic byte stream. The benchmark manifest records the index, name, length, SHA-256, seed and recipients. Before the run the driver independently checks each copied input against its manifest. The observer reads and hashes each delivery and rejects ambiguous names for a recipient.

The publish event contains timestamps immediately before and after renaming. In reading events, `at_ns` records the first detection of this version in the directory, `checked_ns` denotes the completion of length and SHA-256 calculation. Time is synchronized with one `time.monotonic_ns()` call during Python execution. Franzfer metrics and journal do not participate.

Invalid copy results in corrupt; subsequent correction — late_fix. Repeat after successful delivery — duplicate. Arbitrary file — unexpected. Read error — read_error. Only valid yields clean success. Missing pairs at completion are returned as missing. Debug logs and temporary names with initial point in exchange are not considered.

The scan interval between passes is — 5 ms, and an additional 0.5 s observation period is provided after all files have been processed. The duration of the longest pass is stored in max_scan_ns. Polling does not guarantee detection of two changes between passes. Monotonic clock resolution is not equal to measurement accuracy. Re-reading the original dataset with hashing before startup provides a local estimate of overhead, available as local_digest_baseline_ns. If this time, multiplied by the number of groups, reaches the series duration, digest_budget_exceeded is set. Such an experience is unsuitable for inferring transport speed. A separate calibration of observer saturation and resource measurement is required for the main series.

[Tests](test_observer.py) check input data repeatability, absence of a single receiver, early visibility and late correction, equal-length corruption, file reoccurrence, and ambiguous names.
