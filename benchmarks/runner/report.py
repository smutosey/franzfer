"""Write a reproducible English summary from a single series.json. No replays."""
import argparse
import json
from pathlib import Path
from statistics import median
from series import summarize


def seconds(ns):
    return f"{ns / 1e9:.3f}"


def render(doc):
    rows = doc["results"]
    summary = summarize(rows)
    if summary != doc["summary"]:
        raise ValueError("inconsistent summary")
    fields = ("count", "size", "groups", "partitions", "phase", "scenario", "seed")
    if len({tuple(r[k] for k in fields) for r in rows}) != 1:
        raise ValueError("inconsistent workload")
    sample = rows[0]
    yield "# Franzfer repeat series"
    yield ""
    yield (f"Profile {sample['scenario']}, {sample['count']} × {sample['size']} byte, "
           f"number of groups {sample['groups']}, seed {sample['seed']}. "
           "[Primary reports](series.json) · [Scenario](../runner/series.py) · "
           "[Calculation](../runner/report.py)")
    yield ""
    yield "External time from first publication to last SHA-256 verification. Median is calculated over successful runs without recorded session repeats. Unit of measurement — second, values rounded to thousandths."
    yield ""
    yield "| Variant | All measurements, with | Strictly passed | In the median | Median, sir |"
    yield "|---|---|---:|---:|---:|"
    for v in sorted(summary):
        data = summary[v]
        values = [r for r in rows if r["variant"] == v]
        samples = " · ".join(seconds(r["elapsed_ns"]) + ("" if r["ok"] and not r["interrupted"] else "†")
                            if "elapsed_ns" in r else "timeout" for r in values)
        mid = seconds(data["median_ns"]) if data["clean"] else "—"
        yield f"| {v} | {samples} | {data['passed']}/{data['trials']} | {data['clean']} | {mid} |"
    for r in rows:
        if not r["ok"] or r["interrupted"]:
            yield ""
            yield (f"† {r['run']} — observer errors {len(r['failures'])}, "
                   f"Types of errors {', '.join(sorted(set(r['failures']))) or '—'}, "
                   f"throughput {len(r['missing'])}, registered repeat session "
                   f"{'yes' if r['interrupted'] else 'no'}.")
    yield ""
    yield "## Medians of internal timers, s"
    yield ""
    yield "The time per column is aggregated separately over the same successful runs. The interval includes receipt waiting. Sender and receiver flows operate simultaneously. Timers cannot be summed to obtain total time."
    yield ""
    yield "| Role | Journal | Kafka publication | Commit Kafka | S3 | Copying output | Output synchronization | Hash of the output |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for v in ("B","C"):
        for role in ("gateway","archive"):
            samples = [r["timings"][role] for r in rows if r["variant"] == v and r["ok"] and not r["interrupted"]]
            if not samples:
                continue
            keys = ("journal", "kafka_produce", "kafka_commit", "object", "output_copy", "output_sync", "output_hash")
            cells = [seconds(median(t[k][1] for t in samples)) for k in keys]
            yield f"| {v} {role} | " + " | ".join(cells) + " |"
    yield ""
    yield "For JVM, separate containers with CPU and memory limits were used. Rust was run within a shared observer container. Windows build occurred on the same host. These data characterize the setup and do not provide an assessment of the language's advantages. Repeated observation of a name by itself does not prove repeated import into the receiving application."


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("series", type=Path)
    path = parser.parse_args().series
    report = "\n".join(render(json.loads(path.read_text(encoding="utf-8"))))
    path.with_suffix(".md").write_text(report + "\n", encoding="utf-8")
