"""Archive anonymous large-file runs. Regenerate the report offline from raw events."""
import argparse
import gzip
import json
from pathlib import Path
import re

from backend_report import CAP, ROLES
from client_usage import metrics
from disk_report import validate
from net_probe import delta
from trace_report import read_trace, totals, clip, overlap, TX, RX, sec

ROOT = Path(__file__).resolve().parents[2]
DB = ROOT / "benchmarks/evidence/large-repeat"


def archive(label):
    if not re.fullmatch("[ASO][0-9]+", label):
        raise ValueError(label)
    first = (ROOT / ".local" / f"bigtest-{label}.log").read_text(encoding="utf-8-sig").splitlines()[0]
    source = Path(first).resolve()
    if source.parent != ROOT / ".local" or not source.name.startswith("matched-"):
        raise ValueError("unexpected path")
    row = json.loads((source / "results.jsonl").read_text())
    folder = source / row["trial"]
    data = {"row": row, "events": (folder/"events.jsonl").read_text(),
            "manifest": (folder/"manifest.jsonl").read_text()}
    if row["variant"] == "B":
        for role in ROLES:
            data[role] = (folder/f"{role}.trace").read_text()
        stats = [line.split()[1:] for line in (folder/"archive.log").read_text().splitlines()
                 if line.startswith("FRANZFER_FETCH ")]
        if stats:
            data["stats"] = dict(zip(("rx_bytes", "rxmsg_bytes", "fetch", "partial", "messages"),
                                     map(json.loads, stats[-1]), strict=True))
    DB.mkdir(exist_ok=True)
    (DB / f"{label}.json.gz").write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))


def analyze(path):
    label = path.name.split(".")[0]
    data = json.loads(gzip.decompress(path.read_bytes()))
    r = data["row"]
    assert r["limits"] == dict.fromkeys(ROLES, CAP)
    assert (r["lab"], r["scenario"], r["count"], r["size"], r["seed"], r["partitions"],
            r["groups"]) == ("smokec", "large", 3, 2**30, 41, 1, 1)
    events = list(map(json.loads, data["events"].splitlines()))
    manifest = {f["name"]: f for f in map(json.loads, data["manifest"].splitlines())}
    assert len(manifest) == 3 and all(f["size"] == 2**30 for f in manifest.values())
    start = min(e["at_ns"] for e in events if e["kind"] == "publish")
    assert start == r["start_ns"]
    files = {}
    for name, f in manifest.items():
        seen = [e for e in events if e.get("name") == name and "checked_ns" in e]
        full = [e for e in seen if e["size"] == f["size"]]
        valid = [e for e in full if e["sha256"] == f["sha256"]]
        files[name] = dict(sha256=f["sha256"], short=len(seen)-len(full), wrong=len(full)-len(valid),
                           full=full[0]["checked_ns"]-start if full else None,
                           valid=valid[0]["checked_ns"]-start if valid else None,
                           final=bool(valid and valid[-1] == seen[-1]))
    for key, overall in [("full", "full_ns"), ("valid", "elapsed_ns")]:
        values = [f[key] for f in files.values() if f[key] is not None]
        assert (max(values) if len(values) == 3 else None) == r.get(overall)
    assert r["deliveries"] == len(values) and r["last_matching"] == sum(f["final"] for f in files.values())
    assert r["verified_bytes"] == len(values)*2**30
    assert r["last_valid_ns"] == max(values, default=None)
    result = dict(label=label, run=r["run"], sha=r["binary_sha256"], settings=r["settings"],
                  files=files, full=r["full_ns"], elapsed=r.get("elapsed_ns"), observed=r["observed_ns"],
                  ok=r["ok"], last_valid=r["last_valid_ns"], last_matching=r["last_matching"],
                  failures=r["failures"], timed_out=r.get("timed_out", False))
    usage = r["usage"]
    if "after" in usage:
        result["usage"] = {k:metrics({**r,"elapsed_ns":r.get("elapsed_ns",0)}, k) for k in ROLES}
    if label.startswith("A"):
        assert r["variant"] == "A" and r["jvm_heap_mib"] == 1024
    else:
        assert r["variant"] == "B" and r["ok"] and r["complete"] and r["last_matching"] == 3
        assert r["confirmed_including_warmup"] == 4 and not r["failures"]
        assert not any(t["session_retries"][0] for t in r["timings"].values())
        a = r["timings"]["archive"]
        assert all(a[k][0] == 3 for k in ("assembly_sync", "assembly_hash", "output_hash"))
        assert not a["output_copy"][0] and not a["output_sync"][0]
        expected = dict(kafka_fetch_backoff_ms=10, move_on_delivery=True,
                        kafka_fetch_partition_kib=int(label[1:]))
        if label.startswith("O"):
            expected.update(journal_backend="offsets",allow_volatile_state=True)
        assert r["settings"] == expected
        result["net"] = delta(usage["before"]["archive"],usage["after"]["archive"])
        result["stats"] = data.get("stats")
        result["wall"] = {}
        spans = {}
        for role, outer in zip(ROLES,(TX,RX)):
            phases = read_trace(data,role,start)
            result["wall"][role] = totals(phases,start,start+r["elapsed_ns"],outer)
            spans[role] = clip(phases, start, start+r["elapsed_ns"])
        g,a = (spans[role] for role in ROLES)
        result["overlap"] = overlap(g["sender_claim"]+g["sender_published"],
                                    a["assembly_sync"]+a["assembly_write"])
        result["timings"] = r["timings"]
    return result


def report(rows):
    assert len({r["run"] for r in rows}) == len(rows)
    expected = {f["name"]:f["sha256"] for f in map(json.loads,
                (DB.parent/"large-A-manifest.jsonl").read_text().splitlines())}
    assert rows and all({name:f["sha256"] for name,f in r["files"].items()} == expected for r in rows)
    assert len({r["sha"] for r in rows if "wall" in r}) <= 1
    earlier = list(map(json.loads,(DB.parent/"disk.jsonl").read_text().splitlines()))
    validate(earlier)
    print("# Kafka · retry 3 × 1 GiB\n")
    print("[Conditions and Conclusions](large-repeat.md) · [Summary Data](evidence/large-repeat.jsonl) · "
          "[Calculation](runner/large_report.py) · [Previous measurements](disk-results.md)\n")
    print("A — JVM, S — SQLite FULL, O — offsets. The number in the name of S and O denotes Fetch in KiB. "
          "Both Franzfer modes move files on delivery. "
          "Time in seconds from first publication. A hyphen indicates absence of measurement. "
          "Throughput equals 3072 MiB divided by the time to verify all SHA-256.\n")
    print("| Run | Build | Full size of all | All SHA | MiB/s | Last valid SHA | Correct at the end | Strictly | Observation |")
    print("|---|---|---:|---:|---:|---:|---:|---|---:|")
    for r in rows:
        k = r["label"]
        speed = f"{3072e9/r['elapsed']:.2f}" if r["elapsed"] else "—"
        print(f"| [{k}](evidence/large-repeat/{k}.json.gz) | {r['sha'][:8]} | {sec(r['full'])} | "
              f"{sec(r['elapsed'])} | {speed} | {sec(r['last_valid'])} | {r['last_matching']}/3 | "
              f"{'yes' if r['ok'] else 'no'} | {sec(r['observed'])} |")
    print("\n## Check each file\n\nEarly read counts and incorrect SHA values relate to observations. "
          "Repeated checking of the same file may result in multiple events.\n")
    print("| Run | Name | Full size, with | First correct SHA, with | Well, 1 GiB | Wrong SHA at full length |")
    print("|---|---|---:|---:|---:|---:|")
    for r in rows:
        for name, f in sorted(r["files"].items()):
            print(f"| {r['label']} | {name} | {sec(f['full'])} | {sec(f['valid'])} | {f['short']} | {f['wrong']} |")
    print("\n## Franzfer receiver move checks\n\nCall counters after warm-up.\n")
    print("| Run | move_on_delivery | sync build | SHA of distribution | Copying | sync second copy |")
    print("|---|---|---:|---:|---:|---:|")
    for r in rows:
        if "timings" in r:
            a = r["timings"]["archive"]
            print(f"| {r['label']} | {str(r['settings']['move_on_delivery']).lower()} | " +
                  " | ".join(str(a[k][0]) for k in ("assembly_sync","output_hash","output_copy","output_sync")) + " |")
    print("\n## Sender and receiver resources\n\nSender first, then receiver. "
          "CPU is measured in core-seconds by cgroup, RSS — peak process memory usage from startup. "
          "Reading and writing from /proc process, traffic over interfaces without loopback. "
          "Resources window includes waiting for changes after the last SHA.\n")
    print("| Run | Window, s | CPU, s | CPU, % of one core | RSS, MiB | Reading, MiB | Entry, MiB | TX / RX¹, MiB | CPU limitation, s |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "usage" not in r:
            continue
        g,a = (r["usage"][k] for k in ROLES)
        print(f"| {r['label']} | " + " | ".join(f"{g[i]:.2f} / {a[j]:.2f}"
              for i,j in [(0,0),(1,1),(2,2),(3,3),(5,5),(6,6),(8,7),(9,9)]) + " |")
    print("\nOutgoing traffic from sender and incoming traffic to receiver, including operational exchange.\n")
    print("## Franzfer · intervals until checking all SHA, with\n\nWithin one column intersection calculated "
          "once. Different columns may overlap. TCP RX is measured on immutable Kafka sockets, including TLS.\n")
    print("| Run | Capture | SHA of the source | Publication | Poll reception | Recording parts | sync file | SHA of distribution | TCP RX, MiB |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "wall" not in r:
            continue
        g,a = (r["wall"][k] for k in ROLES)
        rx = f"{r['net']['net_rx_unique_bytes']/2**20:.2f}" if r["net"]["net_stable"] else "—"
        print(f"| {r['label']} | " + " | ".join(sec(t.get(k)) for t,keys in [
            (g,("sender_capture","sender_hash","sender_publish")),
            (a,("poll","assembly_write","assembly_sync","output_hash"))] for k in keys) + f" | {rx} |")
    print("\n## Sender status record, s\n\nIntersection includes the time when parallel with capture "
          "in the log or publication fixation the receiver wrote or synchronized the content.\n")
    print("| Run | Log capture | Publication fixation | Receipts | Intersection |")
    print("|---|---:|---:|---:|---:|")
    for r in rows:
        if "wall" in r:
            g = r["wall"]["gateway"]
            print(f"| {r['label']} | {sec(g['sender_claim'])} | {sec(g['sender_published'])} | "
                  f"{sec(g.get('record_receipts'))} | {sec(r['overlap'])} |")
    print("\n## Stage counters until receipt acquisition\n\nSum of call durations in seconds, including time "
          "after checking the last file. Stages may overlap. In each pair, the sender first, "
          "then receiver. Previously — build 9628b198 with move on delivery.\n")
    print("| Run | Kafka sending | Journal | Poll reception | sync file | SHA of distribution | Fetch requests | rxpartial |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    base = [dict(label=f"Earlier {mode}", timings=r["timings"]) for mode,r in zip("SO",earlier[-2:])]
    for r in base + rows:
        if "timings" not in r:
            continue
        g,a = (r["timings"][k] for k in ROLES)
        stat = r.get("stats") or {}
        print(f"| {r['label']} | {sec(g['sender_kafka'][1])} | {sec(g['journal'][1])} / {sec(a['journal'][1])} | "
              f"{sec(a['kafka_poll'][1])} | {sec(a['assembly_sync'][1])} | {sec(a['output_hash'][1])} | "
              f"{stat.get('fetch','—')} | {stat.get('partial','—')} |")
    print("\nFetch and rxpartial are taken from the latest available sample of librdkafka and include warm-up.\n")
    print("## Historical comparison with move on delivery\n\nOne run per combination. "
          "The time change is equal to 100 × (new / old − 1). A negative value indicates a reduction in time. "
          "The build, routing, and disk state changed.\n")
    print("| Run | Previously, 9628b198, s | Now, with | Change |")
    print("|---|---:|---:|---:|")
    for r in rows:
        if "wall" in r:
            old = earlier[-2 if r["label"].startswith("S") else -1]["elapsed_ns"]
            print(f"| {r['label']} | {sec(old)} | {sec(r['elapsed'])} | {100*(r['elapsed']/old-1):+.1f}% |")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--archive", nargs="+")
    args = p.parse_args()
    for label in args.archive or ():
        archive(label)
    rows = [analyze(path) for path in DB.glob("*.json.gz")]
    rows.sort(key=lambda r: (r["label"][0] != "A", r["label"][0] == "O", int(r["label"][1:])))
    report(rows)
    (DB.parent/"large-repeat.jsonl").write_text("".join(json.dumps(r)+"\n" for r in rows))
