"""Private Linux worker for matched.py, running inside the benchmark containers."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time

from scenarios import add_options, prepare, resolve
from run import configure, status_of, timings_since
from legacy_observe import observe
from observer import digest

SYNC_WORKERS = 8

root = Path("/trial")
roles = ("archive", "gateway")


def agent(lab, role, variant):
    folder = root / role
    env = os.environ.copy()
    if variant == "C":
        ident = lab["roles"][role]
        env.update(FRANZFER_ID=ident["access_key"], FRANZFER_KEY=ident["secret_key"])
    return [str(root/"franzfer"), "--config", str(folder/"franzfer.toml")], env, folder/"exchange"


def host_io():
    # WSL VM totals include the broker and unrelated users of the same volume.
    sample = {"time_ns": time.monotonic_ns()}
    # Kernel iostats fields 5, 7, 8, 16 and 17. This is the entire backing
    # device, not this cgroup. Overlay and partition mounts may lack counters.
    dev = root.stat().st_dev
    device = Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}")
    try:
        stats = list(map(int, (device / "stat").read_text().split()))
    except (OSError, ValueError):
        stats = []
    if len(stats) >= 17 and not (device / "partition").exists():
        sample.update(device_writes=stats[4], device_sectors_written=stats[6],
                      device_write_ms=stats[7], device_flushes=stats[15], device_flush_ms=stats[16])
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value, *_ = line.split()
        if key in ("Dirty:", "Writeback:"):
            sample[key[:-1].lower()+"_kib"] = int(value)
    pressure = Path("/proc/pressure/io")
    if pressure.exists():
        for line in pressure.read_text().splitlines():
            sample[line.split()[0]+"_us"] = int(line.split("total=")[1])
    return sample


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--startup",action="store_true")
    parser.add_argument("--sync-inputs", action="store_true")
    parser.add_argument("--resources", action="store_true")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--before", action="store_true")
    parser.add_argument("--net", action="store_true")
    parser.add_argument("step", choices=["prepare", "observe", *roles])
    parser.add_argument("run")
    parser.add_argument("variant", choices="ABC")
    parser.add_argument("sha")
    parser.add_argument("settings")
    add_options(parser)
    args = resolve(parser, parser.parse_args())
    source = root/"corpus"
    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    lab["route"] = args.run
    if args.step == "prepare":
        if args.variant == "A":
            for role in roles:
                for sub in ("exchange", "tmp", "archive"):
                    path = root/role/sub
                    path.mkdir(parents=True)
                    os.chown(path, 1000, 1000)
                os.chown(root/role, 1000, 1000)
        else:
            binary = "franzfer-trace" if args.before else "franzfer"
            shutil.copy2(Path("/build/release")/binary, root/"franzfer")
            if args.before and digest(root/"franzfer")[1] != "b7f9c08896b06e1840d2ccafd054a00eda25c4fa86dae2076ac508edf35ac02a":
                raise ValueError("wrong pre-optimization binary")
            for role in roles:
                tuning = json.loads(args.settings)
                if role == "gateway":
                    tuning.pop("move_on_delivery", None)
                cmd, env, _ = configure(lab, root, role, args.variant, ["archive"], False,
                                        tuning=tuning)
                subprocess.run(cmd+["init"], env=env, check=True, timeout=60)
        rows = prepare(source, ["archive"], args)
        if args.sync_inputs:
            def flush(row):
                with (source / row["name"]).open("rb") as f:
                    os.fsync(f.fileno())

            # Only the synthetic corpus is synchronized here. Join all workers
            # before the directory barrier and before starting either client.
            with ThreadPoolExecutor(max_workers=SYNC_WORKERS) as pool:
                list(pool.map(flush, rows))
            fd = os.open(source, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        if args.startup:
            import startup
            startup.prepare(root)
        return 0
    if args.step in roles:
        cmd, env, _ = agent(lab, args.step, args.variant)
        if args.net:
            env["FRANZFER_BENCH_NET"] = "1"
        if args.trace:
            os.chdir(root / args.step)
            env["FRANZFER_BENCH_TRACE"] = "1"
        if args.startup:
            import startup
            cmd=startup.gate(root/args.step)+cmd
        os.execve(cmd[0], cmd+["run"], env)
    rows = [json.loads(line) for line in (source/"manifest.jsonl").read_text().splitlines()]
    if args.startup:
        import startup
        if args.variant!="A":
            args.sha=digest(root/"franzfer")[1]
        return startup.observe(root,args,rows)
    if args.variant == "A":
        return observe(root, args, source, rows)
    args.sha = digest(root/"franzfer")[1]
    agents = {r: agent(lab, r, args.variant) for r in roles}
    before = {}
    io_samples = {}

    receipts = json.loads(args.settings).get("receipts", True)

    def wait_sender(n):
        deadline = time.monotonic()+60
        while time.monotonic() < deadline:
            status = status_of(agents["gateway"])
            if not receipts:
                if status["receipts_enabled"] or status["deliveries"]:
                    raise RuntimeError("unexpected reverse channel")
                uri = (root/"gateway/state/journal.sqlite").as_uri() + "?mode=ro"
                with closing(sqlite3.connect(uri, uri=True)) as db:
                    count, = db.execute("SELECT COUNT(*) FROM transfers WHERE stage='PUBLISHED'").fetchone()
                if count == n and not status["unfinished"]:
                    return status
            elif len({d["transfer"] for d in status["deliveries"] if d["stage"] == "Delivered"}) == n:
                return status
            time.sleep(.1)
        raise TimeoutError("sender did not finish")

    def snapshot():
        wait_sender(1)
        for r in roles:
            before[r] = status_of(agents[r])["timings"]
        io_samples["before"] = host_io()
    args.after_warmup = snapshot
    rc = observe(root, args, source, rows)
    io_samples["after"] = host_io()
    if args.sync_inputs:
        uri = (root/"archive/state/journal.sqlite").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            pending, = db.execute("SELECT COUNT(*) FROM outbox WHERE ack=0").fetchone()
    status = wait_sender(args.count+1)
    receipts_observed_ns = time.monotonic_ns()
    summary = Path("/result/summary.json")
    report = json.loads(summary.read_text())
    report.update(sync_inputs=args.sync_inputs, host_io=io_samples)
    if args.sync_inputs:
        report["input_sync_workers"] = SYNC_WORKERS
        report["pending_receipts_after_sample"] = pending
    # Upper bound only. The observer settles before the final status poll.
    if receipts:
        report["receipts_observed_ns"] = receipts_observed_ns - report["start_ns"]
    else:
        report["published_including_warmup"] = args.count+1
    report["confirmed_including_warmup"] = len(status["deliveries"])
    report["timings"] = {r: timings_since(before[r], status_of(agents[r])["timings"]) for r in roles}
    if args.trace:
        for r in roles:
            shutil.copyfile(root/r/"phases.trace", Path("/result")/f"{r}.trace")
    report["ok"] &= not any(t["session_retries"][0] for t in report["timings"].values())
    summary.write_text(json.dumps(report)+"\n")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
