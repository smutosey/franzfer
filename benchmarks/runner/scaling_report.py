"""Validate and print the matched many/2 GiB series, without Docker."""
import argparse
from collections import Counter
import json
from pathlib import Path
from statistics import median

from client_usage import metrics

DATA = Path(__file__).resolve().parents[1] / "evidence"
ROLES = {"gateway": "Sender", "archive": "Receiver"}
NAMES = {"A": "JVM", "B": "Kafka", "C": "S3"}


def audit(rows):
    seen = set()
    binaries = {}
    counts = Counter()
    for r in rows:
        v = r["variant"]
        cap = r["limits"]["gateway"]
        cpu = int(cap["cpu_max"].split()[0]) // 100000
        expected = dict(cpu_max=f"{cpu*100000} 100000", memory_max=2**31, swap_max=0)
        if (cpu not in (1, 2, 4) or r["limits"] != dict.fromkeys(ROLES, expected)
                or v not in NAMES or r["run"] in seen or r["settings"] or r["lab"] != "smokec"
                or (r["scenario"], r["count"], r["size"], r["seed"], r["partitions"], r["groups"])
                != ("many", 1000, 2**20, 41, 1, 1)):
            raise ValueError(f"mismatched series: {r['run']}")
        seen.add(r["run"])
        if binaries.setdefault(v == "A", r["binary_sha256"]) != r["binary_sha256"]:
            raise ValueError("binary drift")
        if v == "A" and r["jvm_heap_mib"] != 1024:
            raise ValueError("heap drift")
        counts[cpu, v] += 1
        r["cpu"] = cpu
        if not r["complete"]:
            if v != "A" or r["ok"] or not any(state["oom"] for state in r["inspect"].values()):
                raise ValueError("unexpected failure")
            continue
        if (r["elapsed_ns"] <= 0 or r["files"] != 1000 or r["deliveries"] != 1000
                or r["verified_bytes"] != 1000*2**20 or r["missing"]
                or r["ok"] != (not r["failures"])):
            raise ValueError("invalid integrity result")
        if v != "A" and (not r["ok"] or r["confirmed_including_warmup"] != 1001
                             or any(t["session_retries"][0] for t in r["timings"].values())):
            raise ValueError("missing receipts or unexpected retry")
        for role in ROLES:
            metrics(r, role)
    for cpu in (1, 2, 4):
        values = [counts[cpu, v] for v in NAMES]
        if min(values) == 0 or len(set(values)) != 1:
            raise ValueError(f"incomplete {cpu} CPU profile")
    return binaries


def report(rows):
    binaries = audit(rows)
    print("# Client limits at 1000 × 1 MiB\n")
    print("[Conditions](../scaling.md) · [Counters](scaling.jsonl) · [Calculation](../runner/scaling_report.py)\n")
    print(f"SHA-256 JVM `{binaries[True]}`, Franzfer `{binaries[False]}`.\n")
    print("Quota per each role, memory 2048 MiB, swap 0. Time and resources are given as "
          "Medians of completed launches. It is presented itself at one measurement. "
          "RSS is specified by role. I/O and CPU are summed over two roles within a run.\n")
    print("| CPU | Client | Startup | Completed | Strictly | Seconds | MiB/s | CPU, s | RSS sent, MiB | RSS received, MiB | Entry, MiB | RX, MiB | TX, MiB |")
    print("|---:|---|"+"---:|"*11)
    for cpu in (1, 2, 4):
        for v, name in NAMES.items():
            tests = [r for r in rows if (r["cpu"], r["variant"]) == (cpu, v)]
            good = [r for r in tests if r["complete"]]
            head = f"| {cpu} | {name} | {len(tests)} | {len(good)} | {sum(r['ok'] for r in tests)} |"
            if not good:
                print(head+" — |"*8)
                continue
            def values(r):
                t = r["elapsed_ns"]/1e9
                a, b = [metrics(r, role) for role in ROLES]
                return [t, 1000/t, a[1]+b[1], a[3], b[3], a[6]+b[6], a[7]+b[7], a[8]+b[8]]
            print(head+" "+" | ".join(f"{median(col):.3f}" for col in zip(*map(values, good)))+" |")
    print("\n## Individual attempts in measurement order\n")
    print("| № | CPU | Client | Time, s | Verified | Observer events |")
    print("|---:|---:|---|---:|---:|---|")
    for n,r in enumerate(rows,1):
        events = ", ".join(f"{k} × {v}" for k,v in r["failures"].items()) or "—"
        t = f"{r['elapsed_ns']/1e9:.3f}" if r["complete"] else "OOM"
        print(f"| {n} | {r['cpu']} | {NAMES[r['variant']]} | {t} | {r['deliveries']} | {events} |")
    print("\n## Resources by role\n")
    print("CPU in percent per core, volumes in MiB. The window includes stabilization and counter collection.\n")
    print("| № | Role | Window, s | CPU, s | CPU, % | RSS peak | cgroup peak | Reading | Entry | RX | TX | CPU limitation, s | Periods |")
    print("|---:|---|"+"---:|"*11)
    for n, r in enumerate(rows,1):
        if r["complete"]:
            for role, name in ROLES.items():
                values = metrics(r, role)
                print(f"| {n} | {name} | "+" | ".join(f"{x:.3f}" for x in values[:-1])+f" | {values[-1]} |")
    print("\n## Stages of Franzfer\n")
    print("Sum of intervals in seconds. Parallel operations overlap. "
          "Columns PUT, HEAD and GET show the average call time in milliseconds.\n")
    print("| № | Role | Journal | Queue | BEGIN | Body | COMMIT | Fixation | Implicit operations | Synchronize directories | Copying | Synchronized copies | PUT, ms | HEAD, ms | GET, ms |")
    print("|---:|---|"+"---:|"*13)
    for n, r in enumerate(rows,1):
        if r["variant"] == "A":
            continue
        for role, name in ROLES.items():
            t = r["timings"][role]
            cells = []
            for key in ("journal","journal_queue","journal_begin","journal_transaction","journal_commit",
                        "journal_autocommit","directory_sync","output_copy","output_sync"):
                count, ns = t[key]
                cells.append(f"{ns/1e9:.4f}")
                if key == "journal_commit":
                    cells.append(str(count))
            for key in ("s3_put","s3_head","s3_get"):
                count, ns = t[key]
                cells.append(f"{ns/count/1e6:.3f}" if count else "—")
            print(f"| {n} | {name} | "+" | ".join(cells)+" |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=Path, nargs="*")
    paths = parser.parse_args().paths or [DATA/"scaling.jsonl"]
    report([json.loads(s) for p in paths for s in p.read_text(encoding="utf-8-sig").splitlines()])
