"""Validate and recalculate the disk and multipart comparisons without Docker."""
import json
from pathlib import Path
from backend_report import CAP, ROLES
from client_usage import metrics

DB = Path(__file__).resolve().parents[1]/"evidence"
PRE = "fba589b56ab299b1678b3d1d734798cc8cbdd8c1542bc609d1bf082d27a89845"
PIPE = "030d2acc6091a2abd8f586a0830e3ab4580c13afb01c51d78685ae4df5f31c22"
FINAL = "9628b198dad8b6969275a644cdd9f4406afc13c6f31fd92f7bbf0dd1803f023e"
TRIALS = [
    ("many", PIPE, False, False),
    ("many", PIPE, True, False),
    ("many", PIPE, True, True),
    ("large", PRE, False, False),
    ("large", PIPE, True, False),
    ("large", FINAL, False, False),
    ("large", FINAL, True, False),
    ("large", FINAL, True, True),
]


def validate(rows):
    if len(rows)!=len(TRIALS) or len({r["run"] for r in rows})!=len(rows):
        raise ValueError("incomplete or duplicated runs")
    for r,(scenario,build,move,volatile) in zip(rows,TRIALS,strict=True):
        settings = {"kafka_fetch_backoff_ms": 10}
        if move:
            settings["move_on_delivery"] = True
        if volatile:
            settings.update(journal_backend="offsets",allow_volatile_state=True)
        n,size = (3,2**30) if scenario=="large" else (1000,2**20)
        a=r["timings"]["archive"]
        if (r["settings"]!=settings or r["limits"]!=dict.fromkeys(ROLES,CAP)
                or r["binary_sha256"]!=build or r["elapsed_ns"]<=0
                or (r["variant"],r["lab"],r["scenario"],r["count"],r["size"],r["groups"],
                    r["partitions"],r["seed"])!=("B","smokec",scenario,n,size,1,1,41)
                or (r["deliveries"],r["files"],r["confirmed_including_warmup"],
                    r["verified_bytes"])!=(n,n,n+1,n*size)
                or not r["complete"] or not r["ok"] or r["failures"] or r["missing"]
                or any(t["session_retries"][0] or not t["directory_sync"][0]
                       for t in r["timings"].values())
                or any(a[k][0]!=n for k in ("assembly_sync","assembly_hash","output_hash"))
                or any(a[k][0]!=(0 if move else n) for k in ("output_copy","output_sync"))):
            raise ValueError("inconsistent evidence: "+r["run"])
        for role in ROLES:
            metrics(r,role)


def report(rows):
    validate(rows)
    print("# Kafka · Move delivery and the send pipeline\n")
    print("[Conditions](disk.md) · [Counters](evidence/disk.jsonl) · [Calculation](runner/disk_report.py)\n")
    print("One launch per line. 2 CPUs and 2048 MiB allocated per role. "
          "CPU is summed over two clients, RSS reflects the process maximum. "
          "Log entry — increment of the receiver container's log counter. "
          "The first 8 characters of SHA-256 denote the build.\n")
    print("| Test corpus | Build | Status | Delivery | Time, s | MiB/s | CPU, s | RSS sent/received, MiB | Record received, MiB |")
    print("|---|---|---|---|---:|---:|---:|---:|---:|")
    names=[]
    for r,(scenario,build,move,volatile) in zip(rows,TRIALS,strict=True):
        g,a = (metrics(r,role) for role in ROLES)
        elapsed = r["elapsed_ns"]/1e9
        name = (f"| {'3 × 1 GiB' if scenario=='large' else '1000 × 1 MiB'} | {build[:8]} | "
                f"{'offsets' if volatile else 'SQLite FULL'} | {'move' if move else 'copy'} |")
        names.append(name)
        print(f"{name} {elapsed:.3f} | {r['verified_bytes']/2**20/elapsed:.2f} | "
              f"{a[1]+g[1]:.2f} | {g[3]:.2f} / {a[3]:.2f} | {a[6]:.2f} |")
    print("\n## Stages, seconds\n")
    print("Timers overlap. This is especially noticeable during parallel synchronization of small files. "
          "The sum of waiting times for multiple streams may exceed the total experience time.\n")
    print("| Test corpus | Build | Status | Delivery | Hashing the source | Kafka sending | Sender journal | "
          "Poll received | Synchronization build | Copying | Synchronization copies | SHA distribution | Journal received |")
    print("|---|---|---|---|"+"---:|"*9)
    for name,r in zip(names,rows,strict=True):
        g,a=(r["timings"][role] for role in ROLES)
        cells = [f"{t[key][1]/1e9:.3f}" for t,keys in [
            (g,("sender_hash","sender_kafka","journal")),
            (a,("kafka_poll","assembly_sync","output_copy","output_sync","output_hash","journal"))
        ] for key in keys]
        print(name+" "+" | ".join(cells)+" |")
    print("\n## Time change with move on delivery and SQLite FULL\n")
    for i,j in [(0,1),(5,6)]:
        print(f"* {rows[i]['scenario']} — 100 × (move / copy − 1) = "
              f"{100*(rows[j]['elapsed_ns']/rows[i]['elapsed_ns']-1):+.2f}% per build.")
    print("\nIn all lines, deliveries and confirmations were verified, including warm-up, absence of session repetitions in the measurable interval after warm-up, "
          "build synchronization and SHA-256 verification before delivering each file. "
          "Zero copies and syncs of the second copy have been verified for move delivery.")


if __name__=="__main__":
    report([json.loads(s) for s in (DB/"disk.jsonl").read_text(encoding="utf-8-sig").splitlines()])
