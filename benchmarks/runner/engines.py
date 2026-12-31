"""Paired smoke runs on existing Desktop labs. One client engine at a time."""
import argparse
import json
from pathlib import Path
import statistics
import subprocess
import sys
import time

from scenarios import add_options, resolve
from series import ROOT, check, read_reports


def summarize(results):
    if len({r["binary_sha256"] for r in results}) != 1:
        raise ValueError("binary drift")
    for v in "BC":
        rows = [r for r in results if r["variant"] == v]
        pairs = [sorted(rows[i:i+2], key=lambda r: r["engine"]) for i in range(0, len(rows), 2)]
        if not pairs or any([r["engine"] for r in pair] != ["desktop-linux", "ubuntu-wsl-host"] for pair in pairs):
            raise ValueError("incomplete pairs")
        for key in ("elapsed_ns", "observed_confirmation_ns"):
            ratios = [native[key]/desktop[key] for desktop, native in pairs]
            print(v, key, "desktop/ubuntu s",
                  *(round(statistics.median(r[key] for r in side)/1e9, 3) for side in zip(*pairs)),
                  "ubuntu wins", sum(r < 1 for r in ratios), "/", len(pairs),
                  "median paired delta %", round((statistics.median(ratios)-1)*100, 2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    opts = parser.add_mutually_exclusive_group(required=True)
    opts.add_argument("--wsl-engine")
    opts.add_argument("--report", type=Path)
    args = parser.parse_args()
    if args.report:
        return summarize(json.loads(args.report.read_text()))
    defaults = argparse.ArgumentParser()
    add_options(defaults)
    workload = resolve(defaults, defaults.parse_args([]))
    folder = ROOT / ".local" / f"engines-{time.time_ns()}"
    folder.mkdir()
    print(folder, flush=True)
    results = []
    for i in range(3):
        for v in ("BC" if i % 2 == 0 else "CB"):
            for native in ((True, False) if (i % 2 == 0) == (v == "B") else (False, True)):
                cmd = [sys.executable, "-B", "benchmarks/runner/trial.py", "smoke"+v.lower(), v, "--release"]
                if native:
                    cmd += ["--wsl-engine", args.wsl_engine]
                log = folder / f"{i}-{v}-{native}.log"
                with log.open("x") as out:
                    subprocess.run(cmd, stdout=out, stderr=out, check=True, cwd=ROOT)
                lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
                row, = read_reports(lines)
                check(row, workload, v)
                if not row["ok"] or any(" paused for " in line for line in lines):
                    raise RuntimeError(f"interrupted trial, inspect {log}")
                row.setdefault("engine", "desktop-linux")
                results.append(row)
                print(i, v, row["engine"], row["elapsed_ns"], flush=True)
                (folder / "engines.json").write_text(json.dumps(results, indent=2))
    summarize(results)


if __name__ == "__main__":
    main()
