"""Aggregate completed matched.py runs for the native Valkey comparison."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
from statistics import median

from client_usage import metrics

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "benchmarks/evidence"
DATA = EVIDENCE / "native-many.jsonl"
REPORT = ROOT / "benchmarks/native-many-results.md"
NAMES = {"sqlite":"SQLite FULL", "valkey":"Valkey AOF", "valkey_ram":"Valkey RAM",
         "fjall":"Fjall", "offsets":"Offsets"}
LABELS = {"A":"JVM", "B":"Kafka", "C":"S3"}


def read_trial(folder):
    src = Path(folder)
    row, = [json.loads(line) for line in (src/"results.jsonl").read_text().splitlines()]
    run = src/row["trial"]
    manifest = (run/"manifest.jsonl").read_bytes()
    row["manifest_sha256"] = hashlib.sha256(manifest).hexdigest()
    files = {f["name"]: f for f in map(json.loads,manifest.splitlines())}
    assert len(files) == 1000 and all(f["size"] == 1048576 for f in files.values())
    first, last, sizes, seen, by_type = {}, {}, Counter(), set(), Counter()
    publish = {}
    exceptions = []
    prefixes = 0
    for line in (run/"events.jsonl").read_text().splitlines():
        e = json.loads(line)
        name = e["name"]
        if e["kind"] == "publish":
            publish[name] = e["at_ns"]
            continue
        if e["kind"]=="read_error":
            by_type[e["kind"]]+=1
            exceptions.append([name,e["kind"],None,False,e["at_ns"]-row["start_ns"]])
            continue
        good = (e["size"], e["sha256"]) == (files[name]["size"], files[name]["sha256"])
        last[name] = good
        if good:
            first.setdefault(name,e["checked_ns"])
        else:
            sizes[e["size"]] += 1
            seen.add(name)
            item = files[name]
            h = hashlib.sha256()
            for offset in range(0,e["size"],65536):
                key=f"franzfer-v1/{item['seed']}/{item['id']}/{offset}".encode("ascii")
                h.update(hashlib.shake_256(key).digest(min(e["size"]-offset,65536)))
            prefixes += int(e["size"] < item["size"] and h.hexdigest()==e["sha256"])
        if e["kind"] != "valid":
            by_type[e["kind"]] += 1
            exceptions.append([name,e["kind"],e["size"],good,e["checked_ns"]-row["start_ns"],e["sha256"]])
    assert len(publish)==len(first)==sum(last.values())==1000
    assert row["elapsed_ns"] == max(first.values())-min(publish.values())
    assert by_type == row["failures"]
    row["mismatch_sizes"] = dict(sizes)
    row["mismatch_names"] = len(seen)
    row["verified_prefixes"] = prefixes
    row["exceptions"] = exceptions
    ordered = sorted(t-publish[name] for name,t in first.items())
    row["latency_ns_percentiles"] = {str(q):ordered[q*10-1] for q in (50,95,99)}
    return row


def label(r):
    if r["variant"]=="A":
        return "JVM"
    backend = r["settings"].get("journal_backend","sqlite")
    if backend=="valkey" and not r["settings"].get("valkey_aof",True):
        backend = "valkey_ram"
    return LABELS[r["variant"]] + " · " + NAMES[backend]


def validate(rows):
    assert len({r["manifest_sha256"] for r in rows})==1
    assert len({r["binary_sha256"] for r in rows if r["variant"]!="A"})==1
    for r in rows:
        assert r["scenario"]=="many" and r["seed"]==41 and r["lab"]=="smokec"
        assert r["size"]==1048576 and r["count"]==1000 and r["verified_bytes"]==1048576000
        assert r["complete"] and r["last_matching"]==1000 and not r["digest_budget_exceeded"]
        assert r["partitions"]==r["groups"]==1
        assert set(r["limits"])=={"archive","gateway"}
        for quota in r["limits"].values():
            assert quota==dict(cpu_max="200000 100000",memory_max=2147483648,swap_max=0)
        if r["variant"]=="A":
            assert r["jvm_heap_mib"]==1024
        else:
            assert r["settings"]["profile"]=="standard" and r["settings"]["move_on_delivery"]
            assert r["ok"] and not r["failures"] and r["confirmed_including_warmup"]==1001
            assert not any(t["session_retries"][0] for t in r["timings"].values())
            if r["variant"]=="C":
                assert r["timings"]["gateway"]["s3_put"][0] >= 1000
                assert r["timings"]["archive"]["s3_get"][0] >= 1000


def fmt(x):
    if isinstance(x,float):
        return f"{x:.3f}"
    return str(x)


def table(header, rows):
    return ["| "+" | ".join(header)+" |", "|---|"+"---:|"*(len(header)-1),
            *["| "+" | ".join(map(fmt,row))+" |" for row in rows], ""]


def summary(rows):
    groups={}
    for row in rows:
        groups.setdefault(label(row),[]).append(row)
    summary_rows=[]
    for key,batch in groups.items():
        seconds=[r["elapsed_ns"]/1e9 for r in batch]
        t=median(seconds)
        usage=[(metrics(r,"gateway"),metrics(r,"archive")) for r in batch]
        summary_rows.append([key,len(batch),t,min(seconds),max(seconds),1000/t,
                             median(a[1]+b[1] for a,b in usage),median(a[3] for a,b in usage),
                             median(b[3] for a,b in usage),sum(r["ok"] for r in batch)])
    return table(["Client","Runs","Time, s","Min., s","Max., s","MiB/s","CPU, s","RSS sender, MiB","RSS receiver, MiB","Strict checks passed"],
                 sorted(summary_rows,key=lambda r:(r[0].startswith("S3"),r[2])))


def report(rows):
    validate(rows)
    out = ["# Franzfer and JVM · 1 000 × 1 MiB", "",
           "[Methodology and conclusions](native-many.md) · [Initial counters](evidence/native-many.jsonl) · [Calculation](runner/native_many.py)", "",
           "## Summary", "",
           "Time, CPU, and peak RSS per role are given as medians of runs of this variant. CPU is first summed per client. Speed equals 1 000 MiB divided by the median time. One S3 measurement is presented without averaging. The columns identify the sender and receiver.", ""]
    out += summary(rows)
    out += ["## Time and integrity", "",
           "Lines are numbered in the order of execution. Time ends when each file has been successfully read and verified by SHA-256 at least once. Percentiles are calculated from the publication of each file. Time until correction is counted when the first read is incorrect. In the final observation, all 1000 checksums in each run matched.", ""]
    speed, usage, phases, servers, objects = [], [], [], [], []
    for num,r in enumerate(rows,1):
        title=f"{num}. {label(r)}"
        s = r["elapsed_ns"]/1e9
        pct = r["latency_ns_percentiles"]
        a,b = (metrics(r,k) for k in ("gateway","archive"))
        speed.append([title,s,1000/s,*(pct[str(p)]/1e9 for p in (50,95,99)), r["mismatch_names"],
                      "yes" if r["ok"] else "no"])
        usage.append([title,a[1]+b[1],a[1],b[1],a[3],b[3],a[4],b[4],a[6]+b[6],a[8],b[7]])
        if "valkey_usage" in r:
            x,y = (r["valkey_usage"][k] for k in ("before","after"))
            servers.append([title,(y["uptime_cs"]-x["uptime_cs"])/100,
                            (y["usage_usec"]-x["usage_usec"])/1e6,
                            x["memory_current_bytes"]/2**20,y["memory_current_bytes"]/2**20])
        if "timings" in r:
            g,h = (r["timings"][k] for k in ("gateway","archive"))
            if r["variant"]=="C":
                def mean_ms(key):
                    n=sum(t[key][0] for t in (g,h))
                    return sum(t[key][1] for t in (g,h))/n/1e6 if n else "—"
                objects.append([title,g["upload_waves"][0],mean_ms("s3_put"),mean_ms("s3_head"),mean_ms("s3_get")])
            phases.append([title,g["sender_capture"][1]/1e9,g["directory_sync"][0],g["directory_sync"][1]/1e9,g["journal"][1]/1e9,h["journal"][1]/1e9,
                           g["sender_kafka"][1]/1e9,h["ready_intent"][1]/1e9,h["delivered"][1]/1e9,
                           h["kafka_commit"][1]/1e9,g["s3_put"][0],h["s3_get"][0]])
    out += table(["Client","Time, s","MiB/s","p50, cs","p95, cs","p99, cs","Names with incorrect reading","Strict checks passed"],speed)
    out += ["## Early JVM readings", "", "An error is considered if there is a mismatch in size or SHA-256. The prefix is verified by independently generating the first N bytes of the reference and comparing it with the observed hash. Reobservation means changing metadata or the reappearance of a previously checked name. This alone does not prove file reprocessing.", ""]
    out += table(["Number","Incorrect readings","Prefix matches","Names","Later fixed","Repeated observations","Last SHA-256 hashes matched"],
                 [[i,r["failures"].get("corrupt",0),r["verified_prefixes"],r["mismatch_names"],r["failures"].get("late_fix",0),
                   r["failures"].get("duplicate",0),r["last_matching"]] for i,r in enumerate(rows,1) if r["variant"]=="A"])
    out += ["## Customer resources","","CPU time in seconds, memory and bytes in MiB. O denotes sender, P denotes receiver. RSS and memory cgroup are presented as separate peaks for each role, including warm-up. The cgroup counter also includes the file cache. TX traffic from sender and RX traffic from receiver is measured on container interfaces excluding loopback. Unix sockets for Valkey are not included. The record is taken from write_bytes of two processes. CPU, network, and disk bytes are calculated as the difference between snapshots before file delivery and after additional observation.", ""]
    out += table(["Client","Total CPU","CPU sender","CPU receiver","RSS sender","RSS receiver","cgroup sender","cgroup receiver","Entry","TX sender","RX receiver"],usage)
    out += ["## Additionally on external Valkey", "", "The entire server is measured from the start of the observer to the end of receipt verification, including warm-up. Two memory snapshots of the server's cgroup are shown. CPU time is not included in client overhead.", ""]
    out += table(["Client","Interval, s","CPU, s","Hi, MiB","After, MiB"],servers)
    out += ["## Franzfer counters", "", "Durations are specified in seconds. Stage execution may overlap or involve journal access. Columns cannot be summed to obtain total time. For JVM, the original JAR without internal stage instrumentation was used.", ""]
    out += table(["Client","Capture","Sender directory syncs","Sender directory sync, s","Journal sender","Journal receiver","Kafka sending","Readiness and intention","Delivery","Commit receiver","PUT","GET"],phases)
    out += ["## S3 operations", "", "For each operation type, the total duration in nanoseconds is divided by the number of calls and by 1 000 000. Client time is measured. Requests may be executed simultaneously.", ""]
    out += table(["Client","Load group","PUT, ms","HEAD, ms","GET, ms"],objects)
    return "\n".join(out)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--collect",nargs="+",help="folders created by matched.py, in run order")
    args=p.parse_args()
    if args.collect:
        data=[read_trial(path) for path in args.collect]
    else:
        data=[json.loads(line) for line in DATA.read_text().splitlines()]
    text=report(data)
    if args.collect:
        DATA.write_text("".join(json.dumps(r)+"\n" for r in data),encoding="utf-8")
    REPORT.write_text(text,encoding="utf-8")

