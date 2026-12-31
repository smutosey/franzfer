"""Validate and summarize the journal-flow results without running the probe."""
from csv import DictReader
from pathlib import Path
from statistics import median

PATH = Path(__file__).resolve().parents[1] / "evidence" / "journal-flow.csv"
ENGINES = ("sqlite", "redb", "fjall", "valkey")


def read():
    samples = {}
    with PATH.open(encoding="utf-8-sig", newline="") as f:
        for r in DictReader(f):
            engine = r.pop("engine")
            row = {k:int(v) for k,v in r.items()}
            index, pos, batch = row["round"], row["order"], row["batch"]
            key = batch, engine, index
            if (key in samples or not 1 <= pos <= 4 or ENGINES[(index+pos-2) % 4] != engine
                    or row["files"] != 128 or row["commits"]*batch != 256
                    or min(row["intent_ns"],row["delivered_ns"]) <= 0
                    or row["intent_ns"] + row["delivered_ns"] != row["elapsed_ns"]):
                raise ValueError(f"unexpected trial {key}")
            samples[key] = row
    if set(samples) != {(n,e,i) for n in (16,32) for e in ENGINES for i in range(1,5)}:
        raise ValueError("incomplete or unexpected series")
    return samples


def report(samples):
    print("# Output 128 files, only journal work\n")
    print("[Conditions and limitations](../journal-flow/README.md) · [Measurement protocol](journal-flow.csv) · "
          "[Recalculation](../journal-flow/report.py)\n")
    print("Time in milliseconds for the entire set. Medians per stage are calculated separately. "
          "Changes relative to SQLite are calculated based on time relations in one round. "
          "For SQLite client code was measured. Other engines implement only part of its checks.\n")
    print("| Group | Engine | Round 1 | Round 2 | Round 3 | Round 4 | Median | Intentions | Delivery | Change | Faster than SQLite |")
    print("|---:|---|"+"---:|"*9)
    for batch in (16, 32):
        for engine in ENGINES:
            rows = [samples[batch,engine,i] for i in range(1,5)]
            ns = [r["elapsed_ns"] for r in rows]
            ratios = [t/samples[batch,"sqlite",i]["elapsed_ns"] for i,t in enumerate(ns,1)]
            values = ns+[median(r[k] for r in rows) for k in ("elapsed_ns","intent_ns","delivered_ns")]
            delta = ("— | —" if engine == "sqlite" else
                     f"{100*(median(ratios)-1):+.2f}% | {sum(r<1 for r in ratios)}/4")
            print(f"| {batch} | {engine} | "+" | ".join(f"{n/1e6:.3f}" for n in values)+f" | {delta} |")


if __name__ == "__main__":
    report(read())
