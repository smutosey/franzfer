"""Recalculate the B/F/B Kafka comparison from raw client evidence."""
import json
from pathlib import Path
from statistics import median

from backend_report import CAP, DB, ROLES
from client_usage import metrics

BULK = dict(capture_batch_files=64, capture_batch_bytes=64*1024**2, receive_workers=32,
            receive_batch_records=128, receive_batch_bytes=40*1024**2)


def rows(path):
    return [json.loads(line) for line in (DB/path).read_text(encoding="utf-8-sig").splitlines()]


def main():
    (first,) = [r for r in rows("backends.jsonl")
                if r["scenario"] == "many" and r["variant"] == "B" and not r["settings"]]
    series = [first, *rows("kafka-bulk.jsonl")]
    if len(series) != 3 or len({r["run"] for r in series}) != 3:
        raise ValueError("need three distinct runs")
    timings = {"B": [], "F": []}
    print("# Kafka, checking expanded groups with SQLite FULL\n")
    print("[Conditions](backends.md) · [First B](evidence/backends.jsonl) · "
          "[The other launches](evidence/kafka-bulk.jsonl) · [Calculation](runner/kafka_bulk_report.py)\n")
    print("Two dimensions B and one F. The first check is taken from the series of journal entries. "
          "Then came other modes and separately F, B. The second F is excluded due to coordinator failure and manual client restart. "
          "One partition, 1000 × 1 MiB, 2 CPU and 2048 MiB per role. "
          "B limits: 32 files and 16 MiB capture, 16 workers, 64 records, 16 MiB reception. "
          "In F respectively 64 files and 64 MiB, 32 workers, 128 records, 40 MiB.\n")
    print("| Profile | Seconds | MiB/s | CPU, s | RSS sent/received, MiB | Average capture group | Average receipt group | "
          "COMMIT SQL sender/receiver | Journal sender/receiver, s |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for mode, r in zip("BFB",series,strict=True):
        if (r["settings"] != (BULK if mode=="F" else {}) or r["limits"]!=dict.fromkeys(ROLES,CAP)
                or r["binary_sha256"] != first["binary_sha256"]
                or (r["lab"],r["seed"],r["scenario"],r["count"],r["size"],r["partitions"],r["groups"],
                    r["variant"]) != ("smokec",41,"many",1000,2**20,1,1,"B")
                or not r["ok"] or not r["complete"] or r["failures"] or r["missing"]
                or r["files"]!=1000 or r["deliveries"]!=1000 or r["confirmed_including_warmup"]!=1001
                or r["verified_bytes"]!=1000*2**20):
            raise ValueError(f"unmatched measurement {r['run']}")
        g,a = (r["timings"][role] for role in ROLES)
        for t in (g,a):
            if t["session_retries"][0] or not t["journal_commit"][0] or not t["directory_sync"][0]:
                raise ValueError("retry or missing durability counters")
        if a["assembly_sync"][0]!=1000 or a["output_sync"][0]!=1000:
            raise ValueError("missing sync")
        x,y = (metrics(r,role) for role in ROLES)
        elapsed = r["elapsed_ns"]/1e9
        timings[mode].append(elapsed)
        print(f"| {mode} | {elapsed:.3f} | {1000/elapsed:.2f} | {x[1]+y[1]:.2f} | {x[3]:.2f} / {y[3]:.2f} | "
              f"{1000/g['sender_capture'][0]:.2f} | {a['receive_parallel_files'][0]/a['receive_waves'][0]:.2f} | "
              f"{g['journal_commit'][0]} / {a['journal_commit'][0]} | {g['journal'][1]/1e9:.2f} / {a['journal'][1]/1e9:.2f} |")
    b,f = (median(timings[k]) for k in "BF")
    print(f"\nMedian of two B values — {b:.3f} c, F — {f:.3f} s. "
          f"Change in time = 100 × (F / B − 1) = {100*(f/b-1):+.2f}%. "
          "Averaging is performed only for parallel groups. "
          "In each run, 1000 files are checked, 1001 confirmations with warm-up. "
          "1000 build synchronizations and 1000 delivery synchronizations, no session duplicates. "
          "Pre-comparison. For F, only one standard run is provided.")


def queue():
    extra = rows("kafka-fetch.jsonl")
    profiles = {"B": {}, "G": dict(kafka_fetch_backoff_ms=10),
                "H": dict(BULK,kafka_fetch_backoff_ms=10,kafka_prefetch_kib=40960)}
    if len(extra)<3 or len({r["binary_sha256"] for r in extra})!=1 or len({r["run"] for r in extra})!=len(extra):
        raise ValueError("unmatched fetch tests")
    print("\n## Read pause and queue size\n")
    print("[Original measurements](evidence/kafka-fetch.jsonl). Separate series on assembly "
          f"`{extra[0]['binary_sha256'][:12]}`. B — standard groups, queue 16 MiB, pause 1000 ms. "
          "G changes pause to 10 ms. H — groups F, queue 40 MiB, pause 10 ms. "
          "Pause is applied when queue is being filled, see "
          "[settings librdkafka](https://raw.githubusercontent.com/confluentinc/librdkafka/master/CONFIGURATION.md). "
          "Client limits and corpus are the same as above.\n")
    print("| Profile | Seconds | MiB/s | CPU, s | RSS sent/received, MiB | Average receipt group | "
          "Poll receive wait, s | Send/receive log, s | Sync assembly, ms/call | Sync delivery, ms/call |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    observed={k: [] for k in profiles}
    for r in extra:
        mode = next(k for k,v in profiles.items() if r["settings"]==v)

        g,a = (r["timings"][role] for role in ROLES)
        if (r["limits"]!=dict.fromkeys(ROLES,CAP) or not r["ok"] or not r["complete"]
                or r["missing"] or r["failures"] or r["confirmed_including_warmup"]!=1001
                or (r["lab"],r["seed"],r["scenario"],r["count"],r["size"],r["partitions"],r["groups"],
                    r["variant"]) != ("smokec",41,"many",1000,2**20,1,1,"B")
                or r["verified_bytes"]!=1000*2**20 or r["deliveries"]!=1000 or r["files"]!=1000
                or any(t["session_retries"][0] or not t["journal_commit"][0] or not t["directory_sync"][0]
                       for t in (g,a)) or a["assembly_sync"][0]!=1000 or a["output_sync"][0]!=1000):
            raise ValueError("invalid delivery or synchronization")
        x,y = (metrics(r,role) for role in ROLES)
        elapsed = r["elapsed_ns"]/1e9
        observed[mode].append((elapsed,x[1]+y[1],x[3],y[3]))
        print(f"| {mode} | {elapsed:.3f} | {1000/elapsed:.2f} | {x[1]+y[1]:.2f} | {x[3]:.2f} / {y[3]:.2f} | "
              f"{a['receive_parallel_files'][0]/a['receive_waves'][0]:.2f} | {a['kafka_poll'][1]/1e9:.2f} | "
              f"{g['journal'][1]/1e9:.2f} / {a['journal'][1]/1e9:.2f} | "
              f"{a['assembly_sync'][1]/1e9:.2f} | {a['output_sync'][1]/1e9:.2f} |")
    if any(len(v)!=2 for v in observed.values()):
        raise ValueError("incomplete series")
    print("\nSynchronization is given on average per 1000 calls of each type. "
          "Parallel waits are overlapped. The same integrity and acknowledgment conditions are checked as in the first series.")
    print("\nMedians of two rounds GHB and BHG. Time change = 100 × (median profile / median B − 1). "
          "RSS — median of peak values by role. CPU — median of the sum of times of two client containers.\n")
    print("| Profile | Seconds | KB | CPU, s | RSS sent, MiB | RSS received, MiB |")
    print("|---|---:|---:|---:|---:|---:|")
    base=median(r[0] for r in observed["B"])
    for mode,samples in observed.items():
        seconds,cpu,sender,receiver=map(median,zip(*samples))
        print(f"| {mode} | {seconds:.3f} | {100*(seconds/base-1):+.2f}% | {cpu:.2f} | {sender:.2f} | {receiver:.2f} |")
    print("\nBoth configured profiles are faster than B in each round. "
          "G and H have swapped places; a stable advantage of one over the other is not established. "
          "The poll time differs less than the time of the entire transmission. "
          "It is not possible to attribute the entire effect to reduced Kafka waiting time. "
          "The cost of file and journal synchronization changed significantly.")


if __name__ == "__main__":
    main()
    queue()
