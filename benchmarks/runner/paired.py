"""Run paired 1,000 x 1 MiB Kafka trials or summarize existing JSONL evidence offline."""
import argparse
import json
from pathlib import Path
import secrets
from statistics import median

from client_usage import metrics


def run(folder, variant, label):
    import matched
    import native_many

    jvm = variant == "A"
    settings = {} if jvm else dict(matched.standard_settings(), receipts=False)
    matched.check_space("many", not jvm, jvm)
    folder.mkdir()
    print("Starting", label, flush=True)
    row = matched.trial(folder, label, "many", variant, settings, True, 2, 2048,
                        sync_inputs=True)
    row["sync_inputs"] = True  # Both variants passed the same worker prepare step.
    (folder / "results.jsonl").write_text(json.dumps(row) + "\n")
    checked = native_many.read_trial(folder)
    if not (checked["complete"] and checked["last_matching"] == 1000
            and checked["verified_bytes"] == 1000 * 1048576):
        raise ValueError(f"incomplete {label}")
    if not jvm and (not checked["ok"] or checked["published_including_warmup"] != 1001):
        raise ValueError(f"invalid sender or observer results for {label}")
    return checked


def sample(row):
    if (row["scenario"] != "many" or not row["complete"] or row["last_matching"] != 1000
            or row["verified_bytes"] != 1_048_576_000 or row["digest_budget_exceeded"]
            or row["partitions"] != 1 or row["groups"] != 1 or not row["sync_inputs"]
            or row["seed"] != 41 or row["size"] != 1048576 or row["count"] != 1000):
        raise ValueError(f"incomplete or inconsistent sample: {row['trial']}")
    for role in ("gateway", "archive"):
        if row["limits"][role] != dict(cpu_max="200000 100000", memory_max=2**31, swap_max=0):
            raise ValueError("unmatched limits")
    if row["variant"] == "A":
        if row["jvm_heap_mib"] != 1024:
            raise ValueError("unexpected JVM heap")
    else:
        cfg = row["settings"]
        if (row["variant"] != "B" or cfg["profile"] != "standard" or cfg["receipts"]
                or not cfg["move_on_delivery"] or cfg.get("journal_backend", "sqlite") != "sqlite"
                or row["published_including_warmup"] != 1001):
            raise ValueError("unexpected Franzfer profile")
    send, receive = (metrics(row, k) for k in ("gateway", "archive"))
    return [
        row["elapsed_ns"] / 1e9, row["latency_ns_percentiles"]["95"] / 1e9,
        send[1] + receive[1], send[1], receive[1], send[3], receive[3],
        send[8], receive[7], send[6] + receive[6],
    ]


def summarize(rows):
    if len({r["manifest_sha256"] for r in rows}) != 1:
        raise ValueError("different input manifest")
    groups = {}
    for row in rows:
        key = (row["variant"], row["binary_sha256"])
        groups.setdefault(key, []).append(row)
    for (variant, digest), series in groups.items():
        data = [sample(row) for row in series]
        med = [median(column) for column in zip(*data)]
        yield dict(variant=variant, sha256=digest, runs=len(data),
                   strict_passes=sum(r["ok"] and not r["failures"] for r in series),
                   seconds=med[0], mib_per_s=1000 / med[0],
                   minimum_s=min(row[0] for row in data), maximum_s=max(row[0] for row in data),
                   file_p95_s=med[1], cpu_s=med[2], sender_cpu_s=med[3], receiver_cpu_s=med[4],
                   sender_rss_mib=med[5], receiver_rss_mib=med[6], tx_mib=med[7], rx_mib=med[8],
                   writes_mib=med[9], mismatch_files=sum(r["mismatch_names"] for r in series),
                   verified_prefixes=sum(r["verified_prefixes"] for r in series))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--load", action="store_true", help="run the load test on the existing lab")
    mode.add_argument("--report", type=Path, help="read saved results without starting clients")
    parser.add_argument("--orders", nargs="+", choices=["AB", "BA", "A", "B"])
    args = parser.parse_args()
    if args.report is not None:
        if args.orders:
            parser.error("--orders requires --load")
        with args.report.open(encoding="utf-8-sig") as source:
            print(json.dumps(list(summarize([json.loads(line) for line in source])), indent=2))
        return

    # Only live trials require the lab SDK and a broker.
    import matched

    dest = matched.ROOT / ".local" / ("paired-" + secrets.token_hex(6))
    dest.mkdir()
    print(dest, flush=True)
    manifest = None
    binaries = {}
    for number, order in enumerate(args.orders or ["AB", "BA", "AB"], 1):
        for variant in order:
            label = f"{number}-{variant}"
            try:
                row = run(dest / label, variant, label)
            except RuntimeError:
                if not matched.can_retry_warmup(dest / label / label, variant):
                    raise
                print("JVM warmup failed before measurement", label, flush=True)
                label += "-retry"
                row = run(dest / label, variant, label)
            if manifest is None:
                manifest = row["manifest_sha256"]
            expected = binaries.setdefault(variant, row["binary_sha256"])
            if manifest != row["manifest_sha256"] or expected != row["binary_sha256"]:
                raise ValueError("input or binary changed within this series")
            with (dest / "paired.jsonl").open("a") as out:
                print(json.dumps(row), file=out)
            matched.remove_trial_topic(row, variant)


if __name__ == "__main__":
    main()
