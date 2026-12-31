"""Generate and independently recheck the Kafka-only K48 tables from saved evidence."""
import argparse
from bisect import bisect_right
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
from statistics import median
import sys

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE / "runner"))
from client_usage import metrics
from disk_latency import report, trials
from trace_report import read_trace, union


def check(condition, message):
    if not condition:
        raise ValueError(message)


def verify_run(row, size):
    check(row["ok"] and row["complete"] and not row["failures"], "unverified transfer")
    check(not row["digest_budget_exceeded"] and 0 < row["local_digest_baseline_ns"] < row["elapsed_ns"]
          and row["clock"] == "monotonic_ns", "observer saturated or unexpected clock")
    check(row["variant"] == "B" and row["settings"]["move_on_delivery"]
          and row["settings"].get("journal_backend", "sqlite") == "sqlite"
          and not row["settings"].get("process_durability"), "wrong profile")
    check(row["count"] == row["last_matching"] == 1000 and row["size"] == size
          and row["confirmed_including_warmup"] == 1001 and row["verified_bytes"] == 1000 * size,
          "incomplete run")
    for role in ("gateway", "archive"):
        check(row["limits"][role] == {"cpu_max": "200000 100000",
              "memory_max": 1536 * 2**20, "swap_max": 0}, "unequal limits")


def receive_windows(paths):
    print("\n## Kafka polling as the Inline window fills\n")
    print("| Run | Batches | Peak files | Polls | p99, ms | Maximum, ms | Synchronization within the maximum, ms |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for index, path in enumerate(paths, 1):
        row, data = next(trials(path))
        t = read_trace(data, "archive", row["start_ns"])
        decoded = sorted(end for _,end in t["wire_decode"])
        cuts = [0] + [bisect_right(decoded, start) for start,_ in sorted(t["ready_intent"])]
        windows = [b-a for a,b in zip(cuts, cuts[1:])]
        check(len(decoded) == row["count"] == cuts[-1] and min(windows) > 0
              and max(windows) <= row["settings"]["receive_workers"], "invalid inline window")
        polls = sorted(start for start,_ in t["poll"] if start >= row["start_ns"])
        gaps = sorted((b-a,a,b) for a,b in zip(polls,polls[1:]))
        longest, start, end = gaps[-1]
        p99 = gaps[(99*len(gaps)-1)//100][0]
        spans = [(max(a,start), min(b,end))
                 for k in ("assembly_sync","directory_sync","output_sync","journal_commit")
                 for a,b in t.get(k, []) if b > start and a < end]
        print(f"| {index} | {len(windows)} | {max(windows)} | {len(polls)} | {p99/1e6:.3f} "
              f"| {longest/1e6:.3f} | {union(spans)/1e6:.3f} |")
    print("\nEach file in this series is placed in one record. Group size — number of completed wire_decode "
          "between beginnings of adjacent ready_intent, the first group is considered from the start of load. "
          "This is the application window measurement, the internal librdkafka queue is not included here.")
    print("Intervals between starts of poll after startup. Rank p99 rounded up. In the last column "
          "merging intervals assembly_sync, output_sync, directory_sync and journal_commit within itself "
          "long period. Time overlap by itself does not prove causality.")


def tables(folder, paths):
    abba = [next(trials(p))[0] for p in paths]
    profiles = [r for r, _ in trials(folder / "k48-telemetry.jsonl")]
    check(len({r["run"] for r in abba + profiles}) == 7, "duplicate trial")
    check([r["binary_sha256"][:8] for r in abba] == ["887f0a15","d86ca613","d86ca613","887f0a15"],
          "wrong order")
    check([r["telemetry"]["profile"] for r in profiles] == ["minimal","metrics","full"]
          and len({r["binary_sha256"] for r in profiles}) == 1, "wrong telemetry profiles")
    print("# Kafka-only · SQLite FULL with move")
    print("\nEach client has 2 CPU, 1 536 MiB, swap 0. On one smokec broker there is one data partition.")
    print("Time from the start of load to checking the last file — full_ns / 10⁹.")
    print("CPU — sum of seconds for both cgroups during the observation interval. Peak RSS — separately for each process.")
    print("Pairs of values are given in sender/receiver order. The 1000 files exclude warm-up.")
    print("\n## 1000 × 10 KiB, trace synchronization\n")
    print("| Run | Build | Time, s | CPU, s | RSS, MiB | Receiver commit | ACK, calls | ACK, ms |")
    print("|---|---|---:|---:|---|---:|---:|---:|")
    for i, row in enumerate(abba, 1):
        verify_run(row, 10 * 1024)
        g, a = (metrics(row, k) for k in ("gateway","archive"))
        t = row["timings"]["archive"]
        calls, ns = t["ack_receipts"]
        print(f"| [{i}](evidence/trace/k48-{i}.json.gz) | {row['binary_sha256'][:8]} "
              f"| {row['full_ns']/1e9:.3f} | {g[1]+a[1]:.3f} | {g[3]:.1f} / {a[3]:.1f} "
              f"| {t['journal_commit'][0]} | {calls} | {ns/1e6:.1f} |")
    old, new = (median(abba[i]["full_ns"] for i in pair) for pair in ((0,3),(1,2)))
    print(f"\nMedian times at thresholds of 16 and 32 files — {old/1e9:.3f} and {new/1e9:.3f} s. "
          f"Time reduction (1 − new / old) × 100 = {100*(1-new/old):.1f}%.")
    print("Two runs per build. This series cannot isolate the effect of the threshold from disk variability.")
    print("ACK includes acknowledgment processing. Intervals on different threads overlap. "
          "[p95, p99, and synchronization maxima](evidence/k48-latency.md)")
    receive_windows(paths)
    print("\n## 1 000 × 1 MiB, observability\n")
    print("| Profile | Time, s | CPU, s | RSS, MiB | Reading / writing, MiB¹ | RX / TX, MiB¹ | Export / Losses |")
    print("|---|---:|---:|---|---|---|---|")
    for row in profiles:
        verify_run(row, 2**20)
        g, a = (metrics(row,k) for k in ("gateway","archive"))
        current = row["telemetry"]
        exported, lost = (sum(r[key] for r in current["including_warmup"].values())
                          for key in ("exported","dropped"))
        print(f"| {current['profile']} | {row['full_ns']/1e9:.3f} | {g[1]+a[1]:.3f} "
              f"| {g[3]:.1f} / {a[3]:.1f} | {g[5]+a[5]:.1f} / {g[6]+a[6]:.1f} "
              f"| {g[7]+a[7]:.1f} / {g[8]+a[8]:.1f} | {exported} / {lost} |")
    print("\nSum of counters from both clients, network without loopback. The file cache can account for zero physical reads.")
    print("minimal — basic counters without histograms, metrics adds histograms, full includes OTLP with 100% sampling.")
    print("Export and losses include warm-up. Collectors are in separate containers. Metrics were obtained after measurement.")
    print(f"One run per profile, SHA-256 starts with {profiles[0]['binary_sha256'][:8]}. "
          "The difference cannot be considered a stable estimate of overhead costs.")
    print("\n## Independent observer control\n")
    print("| Series | Seed | Polling interval, ms | Reading and SHA, ms | MiB/s | Percentage of time, % | Max roundtrip, ms |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for row in abba + profiles:
        ns = row["local_digest_baseline_ns"]
        rate = row["verified_bytes"] / 2**20 * 1e9 / ns
        print(f"| {row['run']} | {row['seed']} | {row['poll_ms']} | {ns/1e6:.3f} | {rate:.1f} "
              f"| {100*ns/row['elapsed_ns']:.2f} | {row['max_scan_ns']/1e6:.3f} |")
    print("\n[The observer](runner/legacy_observe.py) sequentially rechecks the source corpus before transfer. "
          "Speed equals verified_bytes / 2²⁰ / (local_digest_baseline_ns / 10⁹). "
          "The share equals 100 × local_digest_baseline_ns / elapsed_ns. If the share ≥ 100%, the report is rejected. "
          "This estimate does not exclude the possibility of a brief appearance between iterations. "
          "Time is measured within a single process using monotonic_ns; clock resolution and polling frequency are recorded in experiment rows.")
    print("\n[Source data](evidence/k48-telemetry.jsonl) · [Start](runner/telemetry_cost.py) · "
          "[Resource calculation](runner/client_usage.py) · [Recalculation](report/build.py)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=BASE/"evidence")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    paths = [args.input/f"trace/k48-{i}.json.gz" for i in range(1,5)]
    for target, func, inputs in [(BASE/"k48.md", tables, (args.input, paths)),
                                 (BASE/"evidence/k48-latency.md", report, (paths,))]:
        buf = io.StringIO()
        with redirect_stdout(buf):
            func(*inputs)
        if args.verify:
            check(target.read_text(encoding="utf-8-sig") == buf.getvalue(), f"stale {target}")
        else:
            target.write_text(buf.getvalue(), encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
