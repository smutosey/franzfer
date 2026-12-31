"""Linux worker for legacy.py. The Docker host owns the two JVM containers."""
import argparse
from contextlib import ExitStack
from watch import watch
import json
import os
from pathlib import Path
import re
import shutil
import sys
import time

from scenarios import add_options, prepare, resolve
from observer import Observer, digest

POLL = 0.005


def observe(root, args, source, rows):
    sender = root / "gateway/exchange"
    out = root / "archive/exchange"
    monitor = Observer(rows, {"archive": out})
    start = time.monotonic_ns()
    for row in rows:
        if digest(source / row["name"]) != (row["size"], row["sha256"]):
            raise RuntimeError("generated data changed before publication")
    read_ns = time.monotonic_ns() - start
    report = dict(phase=args.phase, scenario=args.scenario, run=args.run, variant=getattr(args, "variant", "A"),
                  binary_sha256=args.sha, seed=args.seed, size=args.size, count=args.count,
                  groups=1, partitions=1, poll_ms=POLL * 1000, clock="monotonic_ns",
                  resolution_s=time.get_clock_info("monotonic").resolution, complete=False,
                  local_digest_baseline_ns=read_ns)
    with ExitStack() as watchers:
        return observe_files(root, args, source, rows, sender, out, monitor, report, watchers)


def sample_boundary(args, name):
    if not getattr(args, "resources", False):
        return
    marker = Path("/result") / name
    marker.touch()
    deadline = time.monotonic()+30
    while not marker.with_suffix(".ok").exists():
        if time.monotonic() > deadline or Path("/result/abort").exists():
            raise TimeoutError("resource snapshot failed")
        time.sleep(.005)


def milestones(monitor):
    """Keep timing even on failure. Never treat full length as a valid delivery."""
    if not monitor.starts:
        return {}
    start = min(monitor.starts.values())
    full, last = {}, {}
    for event in monitor.events:
        key = event.get("recipient"), event["name"]
        row = monitor.expected.get(key)
        if row is None or "checked_ns" not in event:
            continue
        if event["size"] == row["size"]:
            full.setdefault(key, event["checked_ns"])
        last[key] = (event["size"], event["sha256"]) == (row["size"], row["sha256"])
    return dict(start_ns=start, full_count=len(full),
                full_ns=max(full.values()) - start if len(full) == len(monitor.expected) else None,
                last_valid_ns=max(monitor.valid.values()) - start if monitor.valid else None,
                last_matching=sum(last.values()), observed_ns=time.monotonic_ns() - start)


def observe_files(root, args, source, rows, sender, out, monitor, report, watchers):
    read_ns = report["local_digest_baseline_ns"]
    try:
        warm = "warmup.enc"
        data = b"Franzfer smoke warmup"
        (source / warm).write_bytes(data)
        (source / warm).rename(sender / warm)
        deadline = time.monotonic() + args.timeout
        while not (out / warm).exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("warmup timeout")
            time.sleep(POLL)
        if (out / warm).read_bytes() != data:
            raise RuntimeError("warmup integrity failure")
        (out / warm).unlink()
        if hasattr(args, "after_warmup"):
            args.after_warmup()
        scan = watchers.enter_context(watch(monitor, args.scenario in ("small-1k", "small")))
        scan()
        if monitor.events:
            raise RuntimeError("nonempty receiver")
        sample_boundary(args, "before")
        for row in rows:
            monitor.publish(row, source, sender)
        deadline = time.monotonic() + args.timeout
        settle = None
        check = time.monotonic()
        while time.monotonic() < deadline:
            if time.monotonic() >= check:
                if Path("/result/abort").exists():
                    raise RuntimeError("client terminated")
                check = time.monotonic()+1
            scan()
            if len(monitor.valid) == len(monitor.expected):
                if settle is None:
                    settle = time.monotonic() + 0.5
                if time.monotonic() >= settle:
                    watchers.close()
                    report["elapsed_ns"] = max(monitor.valid.values()) - min(monitor.starts.values())
                    report["digest_budget_exceeded"] = read_ns >= report["elapsed_ns"]
                    sample_boundary(args, "after")
                    report["complete"] = True
                    break
            time.sleep(POLL)
        if not report["complete"]:
            report["timed_out"] = True
            sample_boundary(args, "after")
    finally:
        report.update(monitor.summary())
        report.update(milestones(monitor))
        report["ok"] = report["ok"] and report["complete"]
        events = root / "events.jsonl"
        events.write_text("".join(json.dumps(e) + "\n" for e in monitor.events))
        summary = root / "summary.json"
        summary.write_text(json.dumps(report, sort_keys=True) + "\n")
        for path in (events, summary, source / "manifest.jsonl"):
            shutil.copyfile(path, Path("/result") / path.name)
        print(summary.read_text(), flush=True)
    return 0 if report["ok"] else 1


def main():
    parser = argparse.ArgumentParser(prog="legacy.py", usage="legacy.py [options]")
    parser.add_argument("step", choices=("prepare", "observe"), help=argparse.SUPPRESS)
    parser.add_argument("run", help=argparse.SUPPRESS)
    parser.add_argument("sha", nargs="?", help=argparse.SUPPRESS)
    add_options(parser)
    args = resolve(parser, parser.parse_args())
    if not re.fullmatch(r"legacya-[0-9a-f]{12}", args.run):
        parser.error("unexpected run ID")
    root = Path("/build/benchmarks") / args.run
    source = root / "corpus"
    if args.step == "prepare":
        root.mkdir(parents=True, mode=0o700)
        for role in ("gateway", "archive"):
            folder = root / role
            folder.mkdir()
            for sub in ("exchange", "tmp", "archive"):
                (folder / sub).mkdir()
                os.chown(folder / sub, 1000, 1000)
            os.chown(folder, 1000, 1000)
        prepare(source, ["archive"], args)
        return 0
    rows = [json.loads(s) for s in (source / "manifest.jsonl").read_text().splitlines()]
    return observe(root, args, source, rows)


if __name__ == "__main__":
    sys.exit(main())
