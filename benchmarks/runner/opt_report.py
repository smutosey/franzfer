"""Rebuild the Kafka optimization report from matched.py runs or saved evidence."""
import argparse
import json
from pathlib import Path
import re

from backend_report import CAP, ROLES
from client_usage import metrics
from net_probe import delta
from trace_report import read_trace, totals, RX, TX

ROOT = Path(__file__).resolve().parents[2]
DB = ROOT / "benchmarks/evidence/optimization.jsonl"


def collect(label):
    if not re.fullmatch("[a-z0-9]+", label):
        raise ValueError(label)
    log = ROOT / ".local" / f"opt-{label}.log"
    source = Path(log.read_text(encoding="utf-8-sig").splitlines()[0])
    if source.resolve().parent != ROOT / ".local" or not source.name.startswith("matched-"):
        raise ValueError(source)
    row = json.loads((source / "results.jsonl").read_text())
    folder = source / row["trial"]
    start = row["start_ns"]
    row["label"] = label
    row.pop("files", None)
    if row["variant"] == "B":
        data = {role: (folder / f"{role}.trace").read_text() for role in ROLES}
        row["wall"] = {}
        for role, outer in zip(ROLES, (TX, RX)):
            phases = read_trace(data, role, start)
            row["wall"][role] = totals(phases, start, start + row["elapsed_ns"], outer)
        stats = [line.split()[1:] for line in (folder / "archive.log").read_text().splitlines()
                 if line.startswith("FRANZFER_FETCH ")]
        if stats:
            row["stats"] = dict(zip(("rx_bytes", "rxmsg_bytes", "fetch", "partial", "messages"),
                                    map(json.loads, stats[-1]), strict=True))
    return row


def show(rows):
    if len({r["run"] for r in rows}) != len(rows):
        raise ValueError("duplicate run")
    print("# Kafka · optimization check\n")
    print("[Data](evidence/optimization.jsonl) · [Calculation](runner/opt_report.py)\n")
    print("One partition and one consumer. 2 CPUs and 2048 MiB allocated per role, no swap. "
          "Time from first publication to verification of all SHA-256. A dash indicates no measurement.\n")
    print("| Run | A set | SHA binary | Mode | Capture, MiB | Fetch, KiB | Time, s | Strictly | Correct at the end | TCP RX, MiB | Fetch / partial |")
    print("|---|---|---|---|---:|---:|---:|---|---:|---:|---:|")
    for r in rows:
        s = r["settings"]
        assert r["limits"] == dict.fromkeys(ROLES, CAP) and r["lab"] == "smokec"
        assert (r["groups"], r["partitions"], r["seed"]) == (1, 1, 41)
        if r["variant"] == "B":
            assert r["ok"] and r["last_matching"] == r["count"] == r["confirmed_including_warmup"] - 1
            assert r["verified_bytes"] == r["count"] * r["size"] and s["move_on_delivery"]
            assert all(not t["session_retries"][0] for t in r["timings"].values())
        u = r["usage"]
        net = delta(u["before"]["archive"], u["after"]["archive"])
        rx = f"{net['net_rx_unique_bytes']/2**20:.2f}" if net["net_stable"] else "—"
        stats = r.get("stats")
        fetch = f"{stats['fetch']} / {stats['partial']}" if stats else "—"
        mode = s.get("journal_backend", "SQLite") if r["variant"] == "B" else "JVM"
        cap = s.get("capture_batch_bytes", 0) // 2**20 or "—"
        limit = s.get("kafka_fetch_partition_kib", "standard" if mode != "JVM" else "—")
        print(f"| {r['label']} | {r['scenario']} | {r['binary_sha256'][:8]} | {mode} | {cap} | {limit} | "
              f"{r['elapsed_ns']/1e9:.3f} | {'yes' if r['ok'] else 'no'} | {r['last_matching']}/{r['count']} | {rx} | {fetch} |")
    print("\n## Resource consumption\n\nSender, then receiver. CPU in kernel seconds, RSS and block I/O in MiB. Snapshots cover measurement and observation of delivery up to individual receipt acknowledgments. Peak RSS since process start.\n")
    print("| Run | CPU | RSS peak | Reading | Entry | CPU limitation, s |\n|---|---:|---:|---:|---:|---:|")
    for r in rows:
        pair = [metrics(r, role) for role in ROLES]
        print(f"| {r['label']} | " + " | ".join(f"{pair[0][i]:.2f} / {pair[1][i]:.2f}" for i in [1,3,5,6,9]) + " |")
    print("\n## Franzfer intervals\n\nSeconds by monotonic time. Overlaps within a stage are counted once. Stages may overlap with each other. The number of calls includes waiting for receipts after delivery.\n")
    print("| Run | Groups / position records | Capture | Publication | Receipts | Position | Receiving preparation | sync files | sync directories |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "wall" not in r:
            continue
        t = r["timings"]["gateway"]
        g, a = (r["wall"][k] for k in ROLES)
        times = [g.get(k, 0) for k in ("sender_capture", "sender_publish", "record_receipts", "position")]
        times += [a.get(k, 0) for k in ("wave_prepare", "assembly_sync", "directory_sync")]
        print(f"| {r['label']} | {t['sender_claim'][0]} / {t['position'][0]} | " +
              " | ".join(f"{x/1e9:.3f}" for x in times) + " |")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--collect", nargs="+")
    args = p.parse_args()
    if args.collect:
        rows = [collect(label) for label in args.collect]
        show(rows)
        DB.write_text("".join(json.dumps(r) + "\n" for r in rows))
    else:
        show([json.loads(line) for line in DB.read_text().splitlines()])
