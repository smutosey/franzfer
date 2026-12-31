"""Audit the recorded matched runs and print medians. No Docker required."""
import argparse
from collections import Counter
import json
from pathlib import Path
from statistics import median

from client_usage import metrics

HERE = Path(__file__).resolve().parents[1] / "evidence"
CAP = dict(cpu_max="100000 100000", memory_max=640*1024**2, swap_max=0)
WIDE = dict(capture_batch_files=64, receive_workers=32, upload_workers=32)
NAMES = dict(A="JVM", B="Kafka", C="S3", D="Kafka 64/32", E="S3 64/32")


def audit(rows, scenario):
    cols = "ABCDE" if scenario == "small-1k" else "ABC"
    n = 10 if scenario == "smoke" else 1000
    size = 10240 if scenario == "small-1k" else 1048576
    seen = set()
    for r in rows:
        k = r["trial"].split("-")[1]
        if (k not in cols or r["variant"] != dict(D="B", E="C").get(k, k)
                or r["settings"] != (WIDE if k in "DE" else {})
                or r["lab"] != "smokec" or r["limits"] != dict(archive=CAP, gateway=CAP)
                or r["run"] in seen or r["scenario"] != scenario
                or (r["seed"], r["partitions"], r["groups"]) != (41,1,1)
                or r["count"] != n or r["size"] != size):
            raise ValueError(f"inconsistent measurement {r['run']}")
        seen.add(r["run"])
        if not r["complete"]:
            if k != "A" or r["ok"] or not any(c["oom"] for c in r["inspect"].values()):
                raise ValueError("unexplained incomplete trial")
            continue
        if (r["elapsed_ns"] <= 0 or r["deliveries"] != n or r["files"] != n
                or r["missing"] or r["verified_bytes"] != n*size
                or r["ok"] != (not r["failures"])):
            raise ValueError(f"inconsistent measurement {r['run']}")
        if k != "A" and (not r["ok"] or r["confirmed_including_warmup"] != n+1
                or any(t["session_retries"][0] for t in r["timings"].values())):
            raise ValueError("unconfirmed or retried Franzfer run")
    grouped = {k: [r for r in rows if r["trial"].split("-")[1] == k] for k in cols}
    for k in cols:
        if len(grouped[k]) != 3:
            raise ValueError(f"expected three rounds of {k}")
    for i in range(0,len(rows),len(cols)):
        if sorted(r["trial"].split("-")[1] for r in rows[i:i+len(cols)]) != list(cols):
            raise ValueError("incomplete round")
    return grouped


def summary(rows, scenario):
    grouped = audit(rows, scenario)
    print(f"\n## {scenario}\n")
    print("| Client | 1, s | 2, s | 3, c | Median, sir | Strict success | Observer events |")
    print("|---|---:|---:|---:|---:|---:|---|")
    for k, runs in grouped.items():
        times = [r["elapsed_ns"]/1e9 if r["complete"] else None for r in runs]
        valid = [t for t in times if t is not None]
        events = sum((Counter(r["failures"]) for r in runs), Counter())
        vals = " | ".join(f"{t:.3f}" if t is not None else "OOM" for t in [*times,median(valid) if valid else None])
        counts = ", ".join(f"{name} × {count}" for name,count in events.items()) or "—"
        print(f"| {NAMES[k]} | {vals} | {sum(r['ok'] for r in runs)}/3 | {counts} |")
    print()
    for k, runs in grouped.items():
        if k=="A":
            continue
        base = dict(D="B", E="C").get(k, "A")
        ratios = [r["elapsed_ns"]/b["elapsed_ns"] for r,b in zip(runs,grouped[base]) if b["complete"]]
        if not ratios:
            continue
        print(f"* {NAMES[k]} with regard to {NAMES[base]} · {100*(median(ratios)-1):+.2f}% by pairs, faster in {sum(x<1 for x in ratios)} from {len(ratios)}.")
    print("\n| Client | Sender journal, s | Receiver journal, s | S3 upload, with | Files in the capture group | Files in the receipt group |")
    print("|---|---:|---:|---:|---:|---:|")
    for k,runs in grouped.items():
        if k == "A":
            continue
        g = [r["timings"]["gateway"] for r in runs]
        a = [r["timings"]["archive"] for r in runs]
        def seconds(ts, key):
            return median(t[key][1]/1e9 for t in ts)
        capture = median(r["count"]/t["sender_capture"][0] for r,t in zip(runs,g))
        receive = median(t["receive_parallel_files"][0]/max(1,t["receive_waves"][0]) for t in a)
        print(f"| {NAMES[k]} | {seconds(g,'journal'):.3f} | {seconds(a,'journal'):.3f} | {seconds(g,'object'):.3f} | {capture:.2f} | {receive:.2f} |")


def check_builds(rows):
    for legacy in (True, False):
        if len({r["binary_sha256"] for r in rows if (r["variant"] == "A") == legacy}) != 1:
            raise ValueError("binary drift in timing controls")


def resource_summary(rows, reference, custom):
    if {r["scenario"] for r in reference} != {"smoke", "small-1k", "many"}:
        raise ValueError("expected three timing scenarios")
    check_builds(reference)
    controls = {r["variant"]:r["binary_sha256"] for r in reference}
    if len(rows) != 9 or len({r["run"] for r in rows + reference}) != len(rows) + len(reference):
        raise ValueError("unexpected number of resource trials or repeated runs")
    print("# Sender and receiver resources\n")
    if custom:
        print("Control series and resources are calculated based on transferred files.\n")
    else:
        print("[Measurement Conditions](../matched.md) · [Readings before and after](client-usage.jsonl)\n")
    print("One separate run per client line and scenario. CPU in percent per core, volumes in MiB. "
          "Counter window includes stabilization interval. Duration of the actual transfer is given separately. "
          "Read and write columns relate to the process, network, and CPU time — to the container.")
    for scenario in ["smoke","small-1k","many"]:
        print(f"\n## {scenario}\n")
        print("| Client | Role | Window, s | CPU, s | CPU, % | RSS peak | Peak cgroup | Reading | Entry | Input | Output | CPU limitation, s | Periods with limitation |")
        print("|---|---|"+"---:|"*11)
        tests = [r for r in rows if r["scenario"]==scenario]
        grouped = audit([r for r in reference if r["scenario"] == scenario], scenario)
        if [r["variant"] for r in tests] != list("ABC"):
            raise ValueError("missing or reordered resource trials")
        for row in tests:
            control = grouped[row["variant"]][0]
            if (row["limits"] != dict(archive=CAP, gateway=CAP) or row["settings"]
                    or controls[row["variant"]] != row["binary_sha256"]
                    or any(row[k] != control[k] for k in ("seed","partitions","groups","count","size","lab"))):
                raise ValueError("resource settings do not match timing controls")
            if not row["complete"]:
                if row["variant"] != "A" or not any(r["oom"] for r in row["inspect"].values()):
                    raise ValueError("unexplained incomplete trial")
                print(f"| {NAMES[row['variant']]} | OOM |"+" — |"*11)
                continue
            if (row["verified_bytes"] != row["count"]*row["size"] or row["deliveries"] != row["count"]
                    or row["missing"] or row["ok"] != (not row["failures"])
                    or (row["variant"] != "A" and (not row["ok"]
                        or row["confirmed_including_warmup"] != row["count"]+1
                        or any(t["session_retries"][0] for t in row["timings"].values())))):
                raise ValueError("invalid verification result")
            for role,title in (("gateway","Sender"),("archive","Receiver")):
                values=metrics(row,role)
                line=" | ".join(f"{n:.3f}" for n in values[:-1])
                print(f"| {NAMES[row['variant']]} | {title} | {line} | {values[-1]} |")
        print()
        for r in tests:
            t = f"{r['elapsed_ns']/1e9:.3f} s" if r["complete"] else "not completed"
            print(f"* {NAMES[r['variant']]} · {t}, verified {r['deliveries']}/{r['count']}, strict verification {'passed' if r['ok'] else 'not passed'}.")
        print("\nMatching with main series. In the cell median of main series and value is specified "
              "separate measurement through slash, s. Timers of parallel operations overlap.\n")
        print("| Client | Transfer | Sender journal | Receiver journal | Synchronization of receiver directories | Synchronization of output files |")
        print("|---|---:|---:|---:|---:|---:|")
        for row in tests:
            if not row["complete"]:
                continue
            v = row["variant"]
            def pair(fn):
                base = median(fn(r) for r in grouped[v] if r["complete"])
                return f"{base/1e9:.3f} / {fn(row)/1e9:.3f}"
            columns = [pair(lambda r: r["elapsed_ns"])]
            for role, name in (("gateway","journal"), ("archive","journal"),
                               ("archive","directory_sync"), ("archive","output_sync")):
                columns.append("—" if v == "A" else pair(lambda r: r["timings"][role][name][1]))
            print(f"| {NAMES[v]} | " + " | ".join(columns) + " |")


def load(paths):
    return [json.loads(line) for path in paths
            for line in path.read_text(encoding="utf-8-sig").splitlines()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=Path, nargs="*", help="JSONL timing or resource trials")
    parser.add_argument("--resources", action="store_true", help="compare resource trials with timing controls")
    parser.add_argument("--timing", type=Path, help="combined timing control JSONL for --resources")
    args = parser.parse_args()
    if args.resources:
        return resource_summary(load(args.paths or [HERE/"client-usage.jsonl"]),
                                load([args.timing or HERE/"matched.jsonl"]),
                                bool(args.paths or args.timing))
    if args.timing:
        parser.error("--timing requires --resources")
    rows = load(args.paths or [HERE/"matched.jsonl"])
    check_builds(rows)
    print("# Franzfer · identical CPU and memory limits\n")
    print("[Comparison conditions](../matched.md) · [Input data](matched.jsonl). "
          "The median is calculated only for completed batches, including batches with early read errors. "
          "The median of pairwise changes equals 100 × (the median of the ratios of time within a round minus 1). "
          "Medians of timer sums are given for stages, and medians of averages per launch are given for group widths. "
          "Receiving takes into account only groups with two or more files. Zero means absence of such groups.")
    for scenario in dict.fromkeys(r["scenario"] for r in rows):
        summary([r for r in rows if r["scenario"] == scenario], scenario)


if __name__ == "__main__":
    main()
