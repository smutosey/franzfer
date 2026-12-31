"""Serial trials on existing labs, with paired workloads and preserved failure reports."""
import argparse
import json
from pathlib import Path
import random
import statistics
import subprocess
import sys
import time

from scenarios import add_options, resolve

ROOT = Path(__file__).resolve().parents[2]


def read_reports(lines):
    for line in lines:
        if line.startswith("{"):
            row = json.loads(line)
            if "binary_sha256" in row:
                yield row


def check(report, args, variant):
    if (report["variant"], report["scenario"], report["phase"], report["count"],
            report["size"], report["seed"], report["groups"], report["partitions"]) != (
            variant, args.scenario, args.phase, args.count, args.size, args.seed, 1, 1):
        raise ValueError("workload mismatch")
    if variant != "A" and report["build"] != "release":
        raise ValueError("expected release")
    if report["ok"] and not (report["complete"] and report["files"] == args.count
            and report["deliveries"] == args.count and not report["missing"] and not report["failures"]
            and report["verified_bytes"] == args.count * args.size
            and (variant == "A" or report["confirmed_including_warmup"] == args.count + 1)):
        raise ValueError("inconsistent successful report")


def summarize(results):
    groups = {}
    seen = set()
    hashes = {}
    for r in results:
        key = "JVM" if r["variant"] == "A" else "Rust"
        if hashes.setdefault(key, r["binary_sha256"]) != r["binary_sha256"]:
            raise ValueError("different builds in series")
        if r["run"] in seen:
            raise ValueError("duplicate run")
        seen.add(r["run"])
        groups.setdefault(r["variant"], []).append(r)
    summary = {}
    for variant, rows in groups.items():
        valid = [r["elapsed_ns"] for r in rows if r["ok"] and not r.get("interrupted")]
        summary[variant] = dict(trials=len(rows), passed=sum(r["ok"] for r in rows), clean=len(valid),
            median_ns=statistics.median(valid) if valid else None,
            min_ns=min(valid, default=None), max_ns=max(valid, default=None))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--wsl-engine", help="use isolated Ubuntu Docker for B and C clients")
    parser.add_argument("--variants", choices=("ABC", "BC", "A", "B", "C"), default="ABC")
    add_options(parser)
    args = resolve(parser, parser.parse_args())
    if args.wsl_engine and args.variants == "A":
        parser.error("the JVM runner uses the Desktop lab")
    if args.cache.as_posix() != "/build/franzfer-inputs":
        parser.error("series require the shared Docker cache")
    if args.rounds < 1:
        parser.error("positive round count required")
    root = ROOT / ".local" / f"series-{args.scenario}-{time.time_ns()}"
    root.mkdir()
    print(root, flush=True)
    order = random.Random(args.seed)
    results = []
    for i in range(args.rounds):
        for v in order.sample(args.variants, len(args.variants)):
            cmd = ["legacy.py"] if v == "A" else ["trial.py", "smoke"+v.lower(), v, "--release"]
            cmd[0] = "benchmarks/runner/" + cmd[0]
            cmd += ["--scenario", args.scenario, "--seed", str(args.seed), "--timeout", str(args.timeout),
                    "--cache", args.cache.as_posix()]
            if args.load:
                cmd.append("--load")
            if args.wsl_engine and v != "A":
                cmd.extend(["--wsl-engine", args.wsl_engine])
            log = root / f"{i+1}-{v}.log"
            with log.open("x") as out:
                rc = subprocess.call([sys.executable, "-B", *cmd], cwd=ROOT, stdout=out, stderr=out)
            lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
            reports = list(read_reports(lines))
            if len(reports) != 1 or (rc and reports[0]["ok"]):
                raise RuntimeError(f"runner error, inspect {log}")
            r = reports[0]
            check(r, args, v)
            r["interrupted"] = any(" paused for " in line for line in lines) or any(
                data.get("session_retries", [0])[0] for data in r.get("timings", {}).values())
            results.append(r)
            summary = summarize(results)
            (root / "series.json").write_text(json.dumps(dict(results=results, summary=summary), indent=2))
            print(i + 1, v, r["ok"], r.get("elapsed_ns"), flush=True)
    print(json.dumps(summary))
    return int(any(not r["ok"] for r in results))


if __name__ == "__main__":
    sys.exit(main())
