"""Read matched.py results.jsonl (optionally with --trace files) or trace/*.json.gz.

python -B benchmarks/runner/disk_latency.py benchmarks/evidence/k47-trials.jsonl
python -B benchmarks/runner/disk_latency.py benchmarks/evidence/trace/manyS1.json.gz
"""
import argparse
import gzip
import json
import sys
from pathlib import Path

from trace_report import read_trace, union


PHASES = ("source_sync", "assembly_sync", "output_sync", "directory_sync", "journal_commit")
DEFAULT = Path(__file__).resolve().parents[1] / "evidence/k47-trials.jsonl"


def trials(path):
    if path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8") as f:
            data = json.load(f)
        yield data["row"], data
        return
    with path.open(encoding="utf-8-sig") as f:
        for line in f:
            row = json.loads(line)
            traces = {}
            if path.name == "results.jsonl":
                folder = (path.parent / row["trial"]).resolve()
                if folder.parent != path.parent.resolve():
                    raise ValueError("unexpected trial directory")
                for role in ("gateway", "archive"):
                    trace = folder / f"{role}.trace"
                    if trace.exists():
                        traces[role] = trace.read_text(encoding="utf-8")
            yield row, traces


def tails(spans, calls, total):
    if not spans:
        return "— | — | — | — | —"
    values = sorted(b - a for a, b in spans)
    if values[0] < 0:
        raise ValueError("negative duration")
    n = len(values)
    mark = "" if (n, sum(values)) == (calls, total) else "*"
    p95, p99 = (values[(p * n - 1) // 100] for p in (95, 99))
    return f"{n}{mark} | {p95/1e6:.3f} | {p99/1e6:.3f} | {values[-1]/1e6:.3f} | {union(spans)/1e6:.3f}"


def report(paths):
    print("Counters after warm-up until inquiry after receipts. Average = sum / number of calls.")
    print("Percentiles and maximums only for trace events that finished after the start of load. "
          "Rank = ceiling(p × N). Time without overlap is calculated within each row.")
    print("Blank means absence of events. Asterisk means that the number or sum in the trace "
          "differ from counters. All delays in ms. Phases between lines may overlap.\n")
    print("| Series / run | Tom | Journal | SHA | Role | Phase | Calls | Average | N traces | p95 | p99 | Max. | Without overlaps |")
    print("|---|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|")
    seen = set()
    for path in paths:
        for r, data in trials(path):
            if r["variant"] != "B":
                continue
            run = r["run"]
            if run in seen or not r["ok"] or not r["complete"] or r["clock"] != "monotonic_ns":
                raise ValueError(f"duplicate or invalid trial {run}")
            seen.add(run)
            label = f"{r.get('series', r['scenario'])} / {r['trial']} / {run}"
            backend = r["settings"].get("journal_backend", "sqlite")
            for role in ("gateway", "archive"):
                phases = read_trace(data, role, r["start_ns"]) if role in data else {}
                for key in PHASES:
                    calls, total = r["timings"][role].get(key, (0, 0))
                    if not calls:
                        continue
                    stats = tails(phases.get(key), calls, total)
                    print(f"| {label} | {r.get('scratch', '—')} | {backend} | {r['binary_sha256'][:8]} "
                          f"| {role} | {key} | {calls} | {total/calls/1e6:.3f} | {stats} |")
    if not seen:
        raise ValueError("no Kafka trials")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", type=Path, default=[DEFAULT])
    report(parser.parse_args().paths)
