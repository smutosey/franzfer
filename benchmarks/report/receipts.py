"""Recompute receipt comparisons from the two fixed-corpus lab series."""
import json
from pathlib import Path
from statistics import median
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "runner"))
from client_usage import metrics


def sample(row):
    enabled = row["settings"].get("receipts", True)
    sender, receiver = (metrics(row, role) for role in ("gateway", "archive"))
    tx, rx = row["timings"]["gateway"], row["timings"]["archive"]
    if not (row["ok"] and row["sync_inputs"] and not row["digest_budget_exceeded"]
            and row["last_matching"] == 1000 and row["verified_bytes"] == 1000 * 2**20
            and row["confirmed_including_warmup"] == (1001 if enabled else 0)):
        raise ValueError(f"unverified {row['trial']}")
    if not enabled and (row["published_including_warmup"] != 1001
                        or row["pending_receipts_after_sample"] or tx["record_receipts"][0]
                        or rx["receipts_out"][0] or rx["ack_receipts"][0]):
        raise ValueError(f"unexpected receipt activity {row['trial']}")
    return [row["full_ns"] / 1e9, sender[1] + receiver[1], sender[3], receiver[3],
            tx["record_receipts"][1] / 1e9, rx["receipts_out"][1] / 1e9,
            rx["ack_receipts"][1] / 1e9, tx["journal_commit"][0], rx["journal_commit"][0],
            (row["host_io"]["after"]["some_us"] - row["host_io"]["before"]["some_us"]) / 1e6]


def report(build):
    path = ROOT / "evidence" / f"{build}-trials.jsonl"
    groups = {True: [], False: []}
    controls = None

    def line(label, values):
        print(f"| {label} | " + " | ".join(f"{n:.3f}" for n in values) + " |")

    print(f"### {build.upper()}\n")
    print("| Trial | File s | CPU s | TX RSS | RX RSS | TX receive s | RX send s | RX ACK s | TX commits | RX commits | VM I/O s |")
    print("|---|" + "---:|" * 10)
    for raw in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(raw)
        settings = row["settings"].copy()
        enabled = settings.pop("receipts", True)
        signature = (settings, row["binary_sha256"], row["limits"], row["seed"],
                     row["partitions"], row["input_sync_workers"], row["lab"])
        if controls is not None and signature != controls:
            raise ValueError("unmatched controls")
        controls = signature
        values = sample(row)
        groups[enabled].append(values)
        line(row["trial"], values)
    for enabled, values in groups.items():
        if len(values) != 2:
            raise ValueError("incomplete series")
        line("Median on" if enabled else "Median off", map(median, zip(*values)))
    print()


if __name__ == "__main__":
    for build in ("k56", "k57"):
        report(build)
