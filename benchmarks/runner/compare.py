"""Verify two saved reports for different transports or for serial and parallel trials."""
import argparse
import json
from pathlib import Path


def validate_pair(first, second):
    if first["run"] == second["run"]:
        raise ValueError("run IDs must differ")
    if first.get("process_durability", False) != second.get("process_durability", False):
        raise ValueError("different durability settings")
    if first.get("archive_local", False) != second.get("archive_local", False):
        raise ValueError("different archive settings")
    for field in ("scenario", "phase", "count", "size", "groups", "partitions", "seed"):
        if first[field] != second[field]:
            raise ValueError("different " + field)
    for result in (first, second):
        expected = result["count"] * result["groups"]
        if not (result["phase"] in ("smoke", "load")
                and result["confirmed_including_warmup"] == expected + result["groups"] and result["ok"] and result["complete"]
                and not result["missing"] and not result["failures"]
                and result["files"] == result["count"] and result["deliveries"] == expected
                and result["verified_bytes"] == result["size"] * expected):
            raise ValueError("incomplete or invalid trial result")


def compare(first, second):
    validate_pair(first, second)
    if {first["variant"], second["variant"]} != {"B", "C"}:
        raise ValueError("one B and one C result required")
    if first["binary_sha256"] != second["binary_sha256"]:
        raise ValueError("different binary_sha256")
    return {"phase": first["phase"], "same_binary": True, "same_workload": True,
            "verified_bytes_per_variant": first["verified_bytes"], "runs": [first["run"], second["run"]]}


def compare_serial(old, new):
    validate_pair(old, new)
    for key in ("variant", "build", "engine", "archive_local"):
        if old.get(key) != new.get(key):
            raise ValueError("different " + key)
    if old["build"] != "release" or old["variant"] not in ("B", "C"):
        raise ValueError("use release B or C reports")
    for r in (old, new):
        if r["elapsed_ns"] <= 0 or any(t["session_retries"][0] for t in r["timings"].values()):
            raise ValueError("a trial failed or retried")
    waves = {}
    for role, timers in new["timings"].items():
        kind = "upload" if role == "gateway" else "receive"
        count = timers[kind + "_waves"][0]
        files = timers[kind + "_parallel_files"][0]
        if files > new["count"] or not 2 * count <= files <= 32 * count:
            raise ValueError("invalid wave counters")
        waves[role] = dict(groups=count, files=files)
    return dict(variant=new["variant"], scenario=new["scenario"],
                serial_s=old["elapsed_ns"]/1e9, parallel_s=new["elapsed_ns"]/1e9,
                elapsed_change_pct=100*(new["elapsed_ns"]/old["elapsed_ns"]-1),
                confirmation_change_pct=100*(new["observed_confirmation_ns"]/old["observed_confirmation_ns"]-1),
                waves=waves)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parallel", action="store_true", help="compare serial and parallel builds of one transport")
    parser.add_argument("reports", type=Path, nargs=2)
    args = parser.parse_args()
    check = compare_serial if args.parallel else compare
    print(json.dumps(check(*(json.loads(path.read_text()) for path in args.reports))))
