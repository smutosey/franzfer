"""Reproduce the independent K52 and K54 comparisons using preserved JSONL."""
import json
from pathlib import Path
from statistics import median
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "runner"))
from client_usage import metrics


def measurements(row):
    sender, receiver = (metrics(row, role) for role in ("gateway", "archive"))
    tx, rx = (row["timings"][role] for role in ("gateway", "archive"))
    pressure = row["host_io"]
    return (
        row["full_ns"] / 1e9, sender[1] + receiver[1], sender[3], receiver[3],
        sender[4], receiver[4], tx["sender_capture"][0], tx["journal_commit"][0],
        tx["sender_capture"][1] / 1e9, tx["journal_commit"][1] / 1e9,
        tx["sender_kafka"][1] / 1e9, rx["wave_prepare"][1] / 1e9,
        rx["receipts_out"][1] / 1e9,
        (pressure["after"]["some_us"] - pressure["before"]["some_us"]) / 1e6,
    )


def report(suffix, build="k52"):
    source = ROOT / "evidence" / f"{build}-{suffix}.jsonl"
    groups = {}
    controls = None
    print(f"### {build.upper()} {suffix}\n")
    print("| Run | s | CPU s | TX RSS | RX RSS | TX cgroup | RX cgroup | Captures | TX commits | Capture s | Commit s | Kafka s | Prepare s | Receipts s | VM I/O s |")
    print("|---|" + "---:|" * 14)

    def line(label, values):
        print(f"| {label} | " + " | ".join(f"{n:.2f}" for n in values) + " |")

    for raw in source.read_text(encoding="utf-8").splitlines():
        row = json.loads(raw)
        if not (row["ok"] and row["sync_inputs"] and not row["digest_budget_exceeded"]
                and row["confirmed_including_warmup"] == 1001 and row["last_matching"] == 1000
                and row["verified_bytes"] == 1000 * 2**20):
            raise ValueError(f"Unverified run {row['trial']}")
        options = row["settings"].copy()
        cap = options.pop("capture_batch_bytes")
        current = (row["limits"], options, row["seed"], row["partitions"], row["lab"],
                   row.get("input_sync_workers", 1))
        if controls is not None and current != controls:
            raise ValueError("Inconsistent settings")
        controls = current
        key = (row["binary_sha256"], cap)
        values = measurements(row)
        groups.setdefault(key, []).append(values)
        line(row["trial"], values)
    if len(groups) != 3 or any(len(group) != 2 for group in groups.values()):
        raise ValueError("Incomplete series")
    for (binary, cap), group in groups.items():
        line(f"Median {binary[:8]} / {cap >> 20}", map(median, zip(*group)))
    print()


if __name__ == "__main__":
    for name in ("baseline", "trials"):
        report(name)
    report("trials", "k54")
