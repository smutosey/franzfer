"""Reproduce the phase breakdown without starting clients or touching lab data."""
from collections import Counter
import csv
import json
from pathlib import Path
from statistics import median
from compare import compare


ROOT = Path(__file__).resolve().parents[1] / "evidence"


def report(prefix, candidates=None):
    names = [f"{prefix}-A"] + [candidates.format(v) if candidates else f"{prefix}-{v}" for v in "BC"]
    a, b, c = [json.loads((ROOT / f"{name}.json").read_text()) for name in names]
    compare(b, c)
    if not a["complete"] or a["variant"] != "A-profile" or any(
        a[key] != b[key] for key in ("seed", "count", "size", "partitions", "groups", "scenario")
    ):
        raise ValueError("incomplete JVM phase profile or inconsistent inputs")
    size = "1 MiB" if a["size"] == 2**20 else f"{a['size']} byte"
    print(f"\n## {a['count']} × {size}\n")
    if candidates:
        print(" · ".join(f"[{n}]({n}.json)" for n in names) + "\n")
    if a["phases"]["gateway"]["json_encode"]["bytes"] != a["phases"]["archive"]["json_decode"]["bytes"]:
        print("The volumes of serialization and deserialization in JVM are different. It is impossible to compare them as a single set without repetitions.\n")
    for r in (a, b, c):
        print(f"* {r['variant']} · {r['elapsed_ns']/1e9:.3f} c, "
              f"success {r['ok']}, observation errors {dict(Counter(r['failures']))}")
    print()
    for role, name in (("gateway", "Sender"), ("archive", "Receiver")):
        print(f"### {name}\n")
        print("| JVM | Calls | ms | Byte |\n|---|---:|---:|---:|")
        for key, event in sorted(a["phases"][role].items()):
            print(f"| {key} | {event['calls']} | {event['total_ns']/1e6:.2f} | {event['bytes'] or '—'} |")
        print("\n| Franzfer | Kafka · calls | ms | S3 · calls | ms |\n|---|---:|---:|---:|---:|")
        bt, ct = (r["timings"][role] for r in (b, c))
        for key in sorted(bt.keys() | ct.keys()):
            n, t = bt.get(key, (0, 0))
            m, u = ct.get(key, (0, 0))
            if key == "wire_value_bytes":
                print(f"| Size of Kafka values, bytes | {n} | — | {m} | — |")
            elif n or m:
                print(f"| {key} | {n} | {t/1e6:.2f} | {m} | {u/1e6:.2f} |")
        print()
    for r in (b, c):
        if "observed_published_ns" in r:
            print(f"* {r['variant']} · The last publication was observed through "
                  f"{r['observed_published_ns']/1e9:.3f} ok, verified {r['valid_at_publish_observation']}")


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["--grouped"]:
        print("# Profile after grouping\n\n[Methodology](../costs.md). Timers overlap. JVM with diagnostic inserts, Franzfer with full synchronization.")
        report("profile-small-1k", "window-{}-small-1k")
        report("profile-many", "window-{}-many")
        sys.exit(0)
    print("# Stage durations\n\n[Methodology and interval intersections](../stages.md) "
          "Summing rows is not possible. A dash indicates the absence of a measurement.")
    report("profile")
    report("profile-many")
    print("\n## Disk\n")
    with (ROOT / "parallel.csv").open() as data:
        rows = list(csv.DictReader(data))
    for width in ("1", "2", "4", "8"):
        ns = [int(r["elapsed_ns"]) for r in rows if r["width"] == width]
        print(f"* Flows to {width}, median {median(ns)/1e6:.2f} ms")
