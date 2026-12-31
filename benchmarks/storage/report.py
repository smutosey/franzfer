"""Validate and summarize the four-engine --extended probe. No dependencies."""
import csv
from pathlib import Path
from statistics import median

PATH = Path(__file__).resolve().parents[1] / "evidence" / "storage-extended.csv"
ENGINES = ("sqlite", "redb", "lmdb", "fjall")
BATCHES = (1, 16, 32, 64)
ROUNDS = range(1, 9)


def read(path):
    samples = {}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            key = int(row["batch"]), row["engine"], int(row["round"])
            ns = int(row["elapsed_ns"])
            if key in samples or int(row["records"]) != 128 or ns <= 0:
                raise ValueError(f"invalid sample {row}")
            samples[key] = ns
    if set(samples) != {(b, e, r) for b in BATCHES for e in ENGINES for r in ROUNDS}:
        raise ValueError("unexpected set of batches, engines or rounds")
    return samples


def report(samples):
    print("# Four journal engines\n")
    print("[Conditions](../storage-research.md) · [Measurements](storage-extended.csv) · "
          "[Calculation](../storage/report.py)\n")
    print("Time for 128 keys in ms. Difference calculated by ratio of times "
          "from SQLite in one round. A negative difference means acceleration.\n")
    print("| Group | Engine | Median | Min. | Max. | Median of paired changes | Faster than SQLite |")
    print("|---:|---|---:|---:|---:|---:|---:|")
    for batch in BATCHES:
        baseline = [samples[batch, "sqlite", r] for r in ROUNDS]
        for engine in ENGINES:
            ns = [samples[batch, engine, r] for r in ROUNDS]
            ratios = [x / y for x, y in zip(ns, baseline)]
            wins = sum(r < 1 for r in ratios)
            paired = ("— | —" if engine == "sqlite" else
                      f"{100 * (median(ratios) - 1):+.2f}% | {wins}/{len(ratios)}")
            print(f"| {batch} | {engine} | {median(ns)/1e6:.2f} | "
                  f"{min(ns)/1e6:.2f} | {max(ns)/1e6:.2f} | {paired} |")


    print("\n## Change relative to SQLite per rounds, %\n")
    print("The last column shows the range of medians, if sequentially "
          "Exclude one of eight rounds. This is sensitivity check, "
          "It does not evaluate the confidence interval.\n")
    print("| Group | Engine | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | Without one round |")
    print("|---:|---|" + "---:|" * 9)
    for batch in BATCHES:
        for engine in ENGINES[1:]:
            changes = [100 * (samples[batch, engine, r] / samples[batch, "sqlite", r] - 1)
                       for r in ROUNDS]
            medians = [median(changes[:i] + changes[i+1:]) for i in range(len(changes))]
            values = " | ".join(f"{change:+.2f}" for change in changes)
            print(f"| {batch} | {engine} | {values} | {min(medians):+.2f} … {max(medians):+.2f} |")


if __name__ == "__main__":
    report(read(PATH))
