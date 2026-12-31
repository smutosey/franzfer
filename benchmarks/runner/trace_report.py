"""Archive anonymous benchmark traces, reconstruct monotonic wall-time unions and report."""
from collections import defaultdict
from math import ceil
import argparse
import gzip
import json
from pathlib import Path
from statistics import median

from backend_report import CAP, ROLES
from client_usage import metrics

ROOT = Path(__file__).resolve().parents[2]
DB = ROOT / "benchmarks/evidence/trace"
LABEL = dict(S="SQLite FULL", O="offsets", A="JVM", P="JVM probe")
TX = "sender_scan sender_claim sender_capture sender_hash sender_plan sender_publish sender_published record_receipts position commit poll".split()
RX = "poll wire_decode wave_prepare wave_publish receipts_out position commit".split()


def union(intervals):
    total = edge = 0
    for start, end in sorted(intervals):
        total += max(0, end - max(edge, start))
        edge = max(edge, end)
    return total


def clip(phases, start, end):
    return {k: [(max(a, start), min(b, end)) for a, b in spans if a < end and b > start]
            for k, spans in phases.items()}


def totals(phases, start, end, outer):
    clipped = clip(phases, start, end)
    result = {k: union(spans) for k, spans in clipped.items()}
    result["uncovered"] = end - start - union(span for k in outer for span in clipped.get(k, []))
    return result


def duration_stats(phases):
    results = {}
    for key, spans in phases.items():
        if not spans:
            continue
        values = sorted(b-a for a,b in spans)
        results[key] = [len(values), median(values), values[ceil(.95 * len(values))-1], values[-1]]
    return results


def overlap(x, y):
    return union(x) + union(y) - union(x+y)


def read_trace(data, role, start):
    phases = defaultdict(list)
    for line in data[role].splitlines():
        key, end, duration = line.split()
        end = int(end)
        if end > start:
            phases[key].append((end - int(duration), end))
    return phases


def archive(label):
    log = ROOT / ".local" / f"disk-trace-{label}.log"
    source = Path(log.read_text(encoding="utf-8-sig").splitlines()[0])
    if source.resolve().parent != ROOT / ".local" or not source.name.startswith("matched-"):
        raise ValueError("unexpected source")
    if (source / "results.jsonl").exists():
        row = json.loads((source / "results.jsonl").read_text())
    elif "stopping trial at host disk reserve" in log.read_text(encoding="utf-8-sig"):
        folder = source / "1-A"
        row = json.loads((folder / "summary.json").read_text())
        if row["complete"] or not (folder/"abort").exists():
            raise ValueError("unexpected interruption")
        row.update(stop="host_disk_reserve",trial="1-A",
                   usage={"before":json.loads((folder/"before.json").read_text())})
    else:
        raise ValueError("missing trial result")
    folder = source / row["trial"]
    data = {"row": row, "events": (folder / "events.jsonl").read_text(),
            "manifest": (folder / "manifest.jsonl").read_text()}
    if row["variant"] == "B":
        for role in ROLES:
            data[role] = (folder / f"{role}.trace").read_text()
    DB.mkdir(exist_ok=True)
    (DB / f"{label}.json.gz").write_bytes(gzip.compress(json.dumps(data).encode(), mtime=0))


def analyze(label):
    data = json.loads(gzip.decompress((DB / f"{label}.json.gz").read_bytes()))
    r = data["row"]
    mode = label[-2]
    n = r["count"]
    start = r["start_ns"]
    assert label[:-2] == r["scenario"]
    if r.get("stop") == "host_disk_reserve":
        assert mode == "A" and not r["complete"]
    else:
        assert r["limits"] == dict.fromkeys(ROLES, CAP) and r["lab"] == "smokec"
    assert (n,r["size"]) == {"many":(1000,2**20),"large":(3,2**30),"smoke":(10,2**20)}[r["scenario"]]
    assert (r["groups"], r["partitions"], r["seed"]) == (1, 1, 41)
    assert r["variant"] == dict(A="A", P="A-profile").get(mode, "B")
    events = [json.loads(line) for line in data["events"].splitlines()]
    manifest = {f["name"]: f for f in map(json.loads, data["manifest"].splitlines())}
    assert len(manifest) == n and min(e["at_ns"] for e in events if e["kind"] == "publish") == start
    checks = [e for e in events if "checked_ns" in e and e["name"] in manifest]
    full, valid, last = {}, {}, {}
    for e in checks:
        name = e["name"]
        last[name] = False
        if e["size"] == manifest[name]["size"]:
            full.setdefault(name, e["checked_ns"] - start)
            if e["sha256"] == manifest[name]["sha256"]:
                valid.setdefault(name, e["checked_ns"] - start)
                last[name] = True
    assert len(valid) == r["deliveries"] and sum(last.values()) == r["last_matching"]
    assert r["full_ns"] == (max(full.values()) if len(full) == n else None)
    if r["complete"]:
        assert len(valid) == n and r["elapsed_ns"] == max(valid.values())
    result = dict(label=label, mode=mode, n=n, run=r["run"], sha=r["binary_sha256"],
                  elapsed=r.get("elapsed_ns"), full=r["full_ns"], verified=len(valid),
                  last_matching=sum(last.values()), last_valid=r["last_valid_ns"], observed=r["observed_ns"],
                  ok=r["ok"], stop=r.get("stop"), failures=r["failures"], short_names=len({e["name"] for e in checks
                  if e["size"] < r["size"]}), wrong_names=len({e["name"] for e in checks
                  if e["size"] == r["size"] and e["sha256"] != manifest[e["name"]]["sha256"]}))
    if "after" in r["usage"]:
        result["usage"] = {role: metrics({**r, "elapsed_ns": r.get("elapsed_ns", 0)}, role) for role in ROLES}
    if mode == "P" and "phases" in r:
        result["phases"] = r["phases"]
    if mode in "SO":
        assert r["ok"] and r["confirmed_including_warmup"] == n + 1 and r["last_matching"] == n
        assert r["settings"] == ({"move_on_delivery": True, "kafka_fetch_backoff_ms": 10} |
                                  ({} if mode == "S" else {"journal_backend":"offsets","allow_volatile_state":True}))
        assert all(not t["session_retries"][0] for t in r["timings"].values())
        g, a = (read_trace(data, role, start) for role in ROLES)
        assert len(g["sender_publish"]) == len(g["sender_hash"]) == len(g["source_sync"]) == n
        assert len(a["assembly_sync"]) == len(a["output_hash"]) == n and not a["output_copy"]
        pub = max(b for _, b in g["sender_published"])
        done = max(b for _, b in g["record_receipts"])
        end = start + r["elapsed_ns"]
        phases = ("sender_claim","sender_capture","sender_plan","sender_published","record_receipts","position")
        wait = [i for k in phases for i in g[k]]
        sync = a["assembly_sync"] + a["directory_sync"]
        result.update(tx=totals(g, start, pub, TX), rx=totals(a, start, end, RX),
                      to_end=totals(g,start,end,TX),
                      rx_after_publish=totals(a, min(pub,end), end, RX),
                      tx_stats=duration_stats(g), rx_stats=duration_stats(a),
                      overlap_capture_journal_rx_sync=overlap(wait, sync),
                      published=pub-start, receipts=done-start,
                      kafka_sent=max(b for _, b in g["sender_publish"]) - start,
                      counts={k:len(v) for k, v in g.items()},
                      journal={role: {k:v for k,v in r["timings"][role].items() if k.startswith("journal")}
                               for role in ROLES})
        for name, spans in (("source_sync", g["source_sync"]), ("assembly_sync", a["assembly_sync"])):
            result[name + "_sum"] = sum(b-a for a,b in spans)
    return result


def sec(t):
    return "—" if t is None else f"{t/1e9:.3f}"


def report(rows):
    assert len({r["run"] for r in rows}) == len(rows)
    print("# Kafka · repeated measurements\n")
    print("[Methodology](trace.md) · [Intervals and counters](evidence/trace.jsonl) · [Input data](evidence/trace) · [Calculation](runner/trace_report.py)\n")
    print("S — SQLite FULL, O — offsets. Both use move on delivery. A — original JVM, P — separate diagnostic JVM. "
          "Time in seconds from the first publication of the input file. The last column accounts for all events, including early reads.\n")
    print("| Run | Full size | SHA of all | Last valid SHA | Matched during the last read | Short-read names | Names with incorrect SHA at full length | Strictly |")
    print("|---|---:|---:|---:|---:|---:|---:|---|")
    for r in rows:
        print(f"| {r['label']} | {sec(r['full'])} | {sec(r['elapsed'])} | {sec(r['last_valid'])} | {r['last_matching']}/{r['n']} | {r['short_names']} | {r['wrong_names']} | {'yes' if r['ok'] else 'no'} |")
    for r in rows:
        if r["stop"] == "host_disk_reserve":
            print(f"\n{r['label']} halted due to disk reserve via {sec(r['observed'])} Final resource snapshot is missing. "
                  "[Content check of Kafka](evidence/trace-large-audit.json) · [Warm-up](evidence/trace-warmup.json).")
    print("\n## Medians and ranges of checking all SHA, with\n")
    print("| Series | All SHA / runs received | Median | Min. | Max. | Strictly passed |")
    print("|---|---:|---:|---:|---:|---:|")
    for key in sorted({r["label"][:-1] for r in rows if r["mode"] != "P"}):
        group = [r for r in rows if r["label"][:-1] == key]
        times = [r["elapsed"] for r in group if r["elapsed"] is not None]
        stats = [sec(fn(times)) if times else "—" for fn in (median,min,max)]
        print(f"| {key} | {len(times)}/{len(group)} | "+" | ".join(stats)+f" | {sum(r['ok'] for r in group)} |")
    print("\n## Resources\n\nPairs of values are given in sender/receiver order. RSS — peak since startup. Disk and network in MiB.\n")
    print("| Run | CPU, s | RSS, MiB | Read | Recorded | TX network sent / RX network received | CPU limitation, s |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "usage" not in r:
            continue
        x,y = (r["usage"][role] for role in ROLES)
        fields = [f"{x[i]:.2f} / {y[j]:.2f}" for i,j in [(1,1),(3,3),(5,5),(6,6),(8,7),(9,9)]]
        print("| "+r["label"]+" | "+" | ".join(fields)+" |")
    print("\n## Franzfer, here's the excerpt:\n\n| Run | Sent to Kafka | Publication saved | Files verified | The last receipt has been recorded |\n|---|---:|---:|---:|---:|")
    rust = [r for r in rows if "tx" in r]
    for r in rust:
        print("| "+r["label"]+" | "+" | ".join(sec(r[k]) for k in ("kafka_sent","published","elapsed","receipts"))+" |")
    for title,role,keys in [
        ("Sender until publication is saved", "tx", TX + ["uncovered"]),
        ("Sender detail within previous phases", "tx", "source_sync capture_dirs sender_kafka chunk_ack sender_read sender_verify wire_encode buffer_wait".split()),
        ("Receiver before external SHA check", "rx", RX + ["uncovered"]),
        ("Receiver detail with phase overlap", "rx", "assembly_write assembly_sync assembly_hash ready_intent ready directory_sync intent output_hash delivered produce".split())]:
        print(f"\n## {title}, s\n\n| Run | "+" | ".join(keys)+" |")
        print("|---|"+"---:|"*len(keys))
        for r in rust:
            print("| "+r["label"]+" | "+" | ".join(sec(r[role].get(k,0)) for k in keys)+" |")
    print("\n## Sender journal, s\n\nAccumulated counters between snapshots after warm-up and after receipts. "
          "The commit field relates to the local journal.\n")
    print("| Run | In total | Queue | Transaction body | Commit | Autocommit |")
    print("|---|---:|---:|---:|---:|---:|")
    for r in rust:
        j = r["journal"]["gateway"]
        print("| "+r["label"]+" | "+" | ".join(sec(j["journal"+k][1]) for k in ("","_queue","_transaction","_commit","_autocommit"))+" |")
    print("\n## Call duration, ms\n\n| Run | Role | Stage | Calls | Median | p95 | Max. |")
    print("|---|---|---|---:|---:|---:|---:|")
    for r in rust:
        for role, keys in [("tx", "sender_claim sender_capture sender_plan sender_publish sender_published record_receipts position chunk_ack"),
                           ("rx", "wave_prepare wave_publish assembly_sync output_hash receipts_out")]:
            for key in keys.split():
                stats = r[role+"_stats"].get(key)
                if stats:
                    print(f"| {r['label']} | {role} | {key} | {stats[0]} | "+" | ".join(f"{n/1e6:.3f}" for n in stats[1:])+" |")
    for r in rows:
        if "phases" in r:
            print(f"\n## Diagnostic JAR · {r['label']}\n\nSums include parallel and nested calls.\n")
            print("| Role | Stage | Calls | Sum, s | Byte |\n|---|---|---:|---:|---:|")
            for role in ROLES:
                for key, stats in sorted(r["phases"][role].items()):
                    print(f"| {role} | {key} | {stats['calls']} | {sec(stats['total_ns'])} | {stats['bytes']} |")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--archive", nargs="+")
    args = p.parse_args()
    for label in args.archive or ():
        archive(label)
    labels = sorted((f.name.split(".")[0] for f in DB.glob("*.json.gz")), key=lambda s:(s[:-2],s[-1],s[-2]))
    rows = [analyze(label) for label in labels]
    (DB.parent/"trace.jsonl").write_text("".join(json.dumps(row)+"\n" for row in rows))
    report(rows)
