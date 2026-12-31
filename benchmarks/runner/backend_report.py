"""Audit one full comparative round of matched.py runs (no Docker needed)."""
import argparse
import json
from pathlib import Path
from client_usage import metrics

DB = Path(__file__).resolve().parents[1] / "evidence"
CAP = dict(cpu_max="200000 100000",memory_max=2**31,swap_max=0)
ROLES = ("gateway","archive")
SETTINGS = {
    "SQLite": {},
    "Fjall": {"journal_backend":"fjall"},
    "Valkey AOF": {"journal_backend":"valkey","valkey_address":"/valkey/server.sock"},
    "Valkey RAM": {"journal_backend":"valkey","valkey_address":"/valkey/server.sock",
                   "valkey_aof":False,"allow_volatile_state":True},
    "Offsets": {"journal_backend":"offsets","allow_volatile_state":True},
}


def validate(rows):
    runs = set()
    seen = {}
    builds = {}
    for r in rows:
        mode = r["variant"]
        jvm = mode == "A"
        kind = next((name for name, cfg in SETTINGS.items() if r["settings"]==cfg),None)
        if (kind is None or mode not in ("A","B","C") or r["run"] in runs
                or (r["lab"],r["seed"],r["partitions"],r["groups"],r["size"]) != ("smokec",41,1,1,2**20)
                or (r["scenario"],r["count"]) not in (("many",1000),("smoke",10))
                or r["limits"] != dict.fromkeys(ROLES,CAP)):
            raise ValueError(f"mismatched controls: {r['run']}")
        if jvm and (kind!="SQLite" or r["jvm_heap_mib"]!=1024):
            raise ValueError("invalid legacy config")
        if builds.setdefault((r["scenario"],jvm),r["binary_sha256"])!=r["binary_sha256"]:
            raise ValueError("build changed in series")
        runs.add(r["run"])
        name = "JVM" if jvm else kind
        k = r["scenario"],mode,name
        if k in seen:
            raise ValueError("duplicate trial")
        seen[k] = r
        if (not r["complete"] or r["elapsed_ns"] <= 0 or r["count"]!=r["files"]
                or r["deliveries"]!=r["count"] or r["missing"]
                or r["verified_bytes"]!=r["size"]*r["count"] or r["ok"] != (not r["failures"])):
            raise ValueError("incomplete trial")
        if not jvm and (not r["ok"] or r["confirmed_including_warmup"]!=r["count"]+1
                        or any(t["session_retries"][0] for t in r["timings"].values())):
            raise ValueError("incomplete confirmations")
        for role in ROLES:
            metrics(r,role)
        if name.startswith("Valkey"):
            a,b=(r["valkey_usage"][t] for t in ("before","after"))
            if (any(s[key]!=v for s in (a,b) for key,v in CAP.items()) or a["oom_kill"]!=b["oom_kill"]
                    or b["usage_usec"]<a["usage_usec"] or b["uptime_cs"]<=a["uptime_cs"]):
                raise ValueError("invalid Valkey window")
    if ("many","A","JVM") not in seen:
        raise ValueError("missing JVM run")
    profiles = set(k[:2] for k in seen if k[1]!="A")
    if ("many","B") not in profiles or any((s,v,d) not in seen for s,v in profiles for d in SETTINGS):
        raise ValueError("incomplete mode matrix")
    return seen


def report(rows):
    data = validate(rows)
    print("# Comparison of Franzfer state modes\n")
    print("[Conditions and limitations](backends.md) · [JSONL Results](evidence/backends.jsonl) · "
          "[Recalculation](runner/backend_report.py)\n")
    print("One run per combination. Comparison by time since last sync. "
          "Change of time relative to SQLite for one transport. "
          "CPU and recording are aggregated by two clients. The Valkey server is separated.\n")
    for scenario,mode in [("many","B"),("many","C"),("smoke","C")]:
        if (scenario,mode,"SQLite") not in data:
            continue
        base = data[scenario,mode,"SQLite"]["elapsed_ns"]
        title = "Kafka" if mode=="B" else "S3 Claim Check"
        print(f"## {title}, {1000 if scenario=='many' else 10} × 1 MiB\n")
        print("| Client / journal | Seconds | MiB/s | To SQLite | CPU, s | Sender RSS, MiB | Receiver RSS, MiB | Entry, MiB | Strictly |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---|")
        names = (["JVM"] if mode=="B" else []) + list(SETTINGS)
        for name in names:
            r=data[scenario, "A" if name=="JVM" else mode, name]
            t = r["elapsed_ns"]/1e9
            a,b = (metrics(r,role) for role in ROLES)
            print(f"| {name} | {t:.3f} | {r['count']/t:.3f} | {100*(r['elapsed_ns']/base-1):+.2f}% | "
                  f"{a[1]+b[1]:.3f} | {a[3]:.2f} | {b[3]:.2f} | {a[6]+b[6]:.2f} | "
                  f"{'yes' if r['ok'] else 'no'} |")
        print()
    jvm = data["many","A","JVM"]
    if jvm["failures"]:
        counts = ", ".join(f"{key} = {n}" for key,n in jvm["failures"].items())
        print(f"JVM, observer events during the time of transfer of 1000 files — {counts}. "
              "By the end of the test, all names had passed verification.\n")
    print("## Valkey server\n")
    print("| Profile | Mode | Transport | Window, s | CPU, s | Memory at the end, MiB | Peak at startup, MiB |")
    print("|---|---|---|---:|---:|---:|---:|")
    for (profile,v,name),r in data.items():
        if "valkey_usage" in r:
            a,b=(r["valkey_usage"][t] for t in ("before","after"))
            print(f"| {profile} | {name} | {v} | {(b['uptime_cs']-a['uptime_cs'])/100:.2f} | "
                  f"{(b['usage_usec']-a['usage_usec'])/1e6:.3f} | {b['memory_current_bytes']/2**20:.2f} | "
                  f"{b['memory_peak_bytes']/2**20:.2f} |")
    print("\n## Stages, 1000 × 1 MiB\n")
    print("Timer sums in seconds. Network exchange in MiB. Parallel operation events overlap.\n")
    print("| Mode | Transport | Role | Journal | COMMIT SQL | KV change preservation | Synchronize directories | CPU, s | RX | TX |")
    print("|---|---|---|"+"---:|"*7)
    for (profile,v,name),r in data.items():
        if profile!="many":
            continue
        for role in ROLES:
            a=metrics(r,role)
            cells = ["—"]*4 if v=="A" else [
                f"{r['timings'][role][key][1]/1e9:.3f}" for key in
                ("journal","journal_commit","journal_backend","directory_sync")]
            print(f"| {name} | {v} | {role} | "+" | ".join(cells)+f" | {a[1]:.3f} | {a[7]:.2f} | {a[8]:.2f} |")

    print("\n## Transfer and delivery, 1000 × 1 MiB\n")
    print("Timer sums, s. File synchronization is also given in ms per call. "
          "Compare rows by columns, without adding parallel expectations.\n")
    print("| Mode | Transport | Capture | Kafka message sending | S3 PUT | S3 GET | Build sync | ms/call | Sync delivery | ms/call | Copying | Delivery check |")
    print("|---|---|"+"---:|"*10)
    for (profile,v,name),r in data.items():
        if profile!="many" or v=="A":
            continue
        t=r["timings"]
        cells=[]
        for role,keys in (("gateway",("sender_capture","sender_kafka","s3_put")),
                          ("archive",("s3_get","assembly_sync","output_sync","output_copy","output_hash"))):
            for key in keys:
                n,ns=t[role][key]
                cells.append(f"{ns/1e9:.3f}" if n else "—")
                if key.endswith("_sync"):
                    cells.append(f"{ns/n/1e6:.2f}" if n else "—")
        print(f"| {name} | {v} | "+" | ".join(cells)+" |")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths",type=Path,nargs="*")
    paths=parser.parse_args().paths or [DB/"backends.jsonl"]
    report([json.loads(s) for p in paths for s in p.read_text(encoding="utf-8-sig").splitlines()])
