"""Reproduce the K58 matched comparison and disk latency breakdown."""
from math import ceil
from statistics import median
import json

from receipts import ROOT, sample
from disk_latency import trials
from trace_report import read_trace, union, overlap


def summary(values):
    values = sorted(values)
    return [v / 1e6 for v in (median(values), values[ceil(.95 * len(values)) - 1], values[-1])]


def measure(row, data):
    file_s, cpu, tx_rss, rx_rss, *_, ntx, nrx, pressure = sample(row)
    tx, rx = (read_trace(data, role, row["start_ns"]) for role in ("gateway", "archive"))
    batches = len(tx["sender_plan"])
    combined = len(tx["sender_handoff"])
    if not (batches and combined in (0, batches - 1) and ntx == 3 * batches - combined):
        raise ValueError("unexpected batch or commit count")
    for role, spans, phase in (("gateway", tx, "source_sync"), ("archive", rx, "assembly_sync")):
        for key in ("journal_commit", phase):
            events = spans[key]
            if [len(events), sum(b - a for a, b in events)] != row["timings"][role][key]:
                raise ValueError(f"{role} {key} trace does not match counters")
    start = row["host_io"]["before"]
    end = row["host_io"]["after"]
    flushes = end["device_flushes"] - start["device_flushes"]
    flush_ms = end["device_flush_ms"] - start["device_flush_ms"]
    commits = tx["journal_commit"]
    rx_sync = rx["assembly_sync"]
    tx_sql = row["timings"]["gateway"]["journal_transaction"][1]
    return [file_s, cpu, tx_rss, rx_rss, batches, combined, ntx, nrx, tx_sql / 1e6,
            union(commits) / 1e9, union(rx["journal_commit"]) / 1e9,
            union(tx["source_sync"]) / 1e9, union(rx_sync) / 1e9,
            union(tx["directory_sync"]) / 1e9, union(rx["directory_sync"]) / 1e9,
            overlap(commits, rx_sync) / 1e9, pressure, flushes, flush_ms / flushes]


def line(label, values):
    print(f"| {label} | " + " | ".join(f"{n:.3f}" for n in values) + " |")


def gaps():
    observations = json.loads((ROOT / "evidence/k58-pauses.json").read_text(encoding="utf-8"))
    images = {name: json.loads((ROOT / f"evidence/{name}-oci.json").read_text(encoding="utf-8-sig"))
              ["manifest"][0].split()[0] for name in ("k57", "k58")}
    reference = None
    medians = []
    print("\n| Trial | File s | CPU s | TX RSS | RX RSS | Pause start s | Pause s | VM writeback MiB | Broker writeback MiB |")
    print("|---|" + "---:|" * 8)
    for kind in ("trials", "control"):
        rows = (ROOT / f"evidence/k58-{kind}.jsonl").read_text(encoding="utf-8").splitlines()
        if len(rows) != 4:
            raise ValueError("missing matched run")
        groups = {"k57": [], "k58": []}
        for i, raw in enumerate(rows):
            row = json.loads(raw)
            build = "k57" if (i in (0, 3)) == (kind == "trials") else "k58"
            signature = [row[k] for k in ("settings", "limits", "seed", "partitions", "lab", "input_sync_workers")]
            if row["binary_sha256"] != images[build] or (reference and signature != reference):
                raise ValueError("unmatched series")
            reference = signature
            tx = row["timings"]["gateway"]
            values = sample(row)[:4] + [tx["journal_commit"][0]]
            values.extend(tx[k][1] / 1e9 for k in ("journal_commit", "sender_capture", "sender_publish", "directory_sync"))
            groups[build].append(values)
            times = observations["valid_ns"][row["run"]]
            if len(times) != 1000 or times != sorted(times):
                raise ValueError("observer timeline is incomplete")
            duration, start, end = max((b - a, a, b) for a, b in zip(times, times[1:]))
            vm = [x["writeback_kib"] / 1024 for x in observations["vm"] if start < x["time_ns"] < end]
            broker = [wb / 2**20 for t, _, wb in observations["broker"] if start < t * 1e9 < end]
            line(f"{kind} {row['trial']}", sample(row)[:4] + [(start - row["start_ns"]) / 1e9,
                 duration / 1e9, max(vm, default=float("nan")), max(broker, default=float("nan"))])
        medians.extend((f"{kind} {build}", list(map(median, zip(*group)))) for build, group in groups.items())
    print("\n| Series | File s | CPU s | TX RSS | RX RSS | TX commits | TX commit s | TX capture s | TX publish s | TX dir sum s |")
    print("|---|" + "---:|" * 9)
    for label, values in medians:
        line(label, values)


def report():
    rows = (ROOT / "evidence/k58-trials.jsonl").read_text(encoding="utf-8").splitlines()
    controls = None
    arms = {"K57": [], "K58": []}
    print("| Trial | File s | CPU s | TX RSS | RX RSS | Groups | Combined | TX commits | RX commits | "
          "TX body ms | TX commit s | RX commit s | Source s | Assembly s | TX dir s | RX dir s | "
          "TX commit overlap with assembly s | I/O pressure s | Device flushes | ms/flush |")
    print("|---|" + "---:|" * 19)
    for i, label in enumerate(("K57", "K58", "K58", "K57"), 1):
        (row, data), = trials(ROOT / f"evidence/trace/k58-{i}.json.gz")
        if row != json.loads(rows[i - 1]) or row["settings"]["receipts"]:
            raise ValueError("unexpected trial")
        signature = tuple(row[k] for k in ("settings", "limits", "seed", "partitions", "lab", "input_sync_workers"))
        if controls is not None and controls != signature:
            raise ValueError("unmatched controls")
        controls = signature
        image = json.loads((ROOT / f"evidence/{label.lower()}-oci.json").read_text(encoding="utf-8-sig"))
        if row["binary_sha256"] != image["manifest"][0].split()[0]:
            raise ValueError("unexpected release binary")
        values = measure(row, data)
        arms[label].append(values)
        line(row["trial"], values)
    for label, results in arms.items():
        line(label, map(median, zip(*results)))
    probe = json.loads((ROOT / "evidence/k58-probe.json").read_text(encoding="utf-8"))
    print("\n| Isolated probe | median ms | p95 ms | maximum ms |\n|---|---:|---:|---:|")
    for phase in probe["samples_ns"][0]:
        line(phase, summary(s[phase] for s in probe["samples_ns"]))
    gaps()


if __name__ == "__main__":
    report()
