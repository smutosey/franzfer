"""Run one variant on an existing, exclusively reserved Franzfer test lab."""
import argparse
from contextlib import ExitStack
from watch import watch
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "acceptance"))
from observer import Observer, digest
from scenarios import add_options, resolve, prepare
import fcntl

POLL = 0.005


def configure(lab, root, role, variant, recipients, archive_local, process_durability=False, tuning=None):
    ident = lab["roles"][role]
    folder = root / role
    exchange = folder / "exchange"
    state = folder / "state"
    exchange.mkdir(parents=True)
    state.mkdir()
    cfg = folder / "franzfer.toml"
    import tomllib
    with (ROOT / "deploy/examples/franzfer.toml").open("rb") as f:
        data = tomllib.load(f)
    data.update(route=lab["route"], bootstrap=lab["bootstrap"], ca=lab["ca"], certificate=ident["cert"],
                private_key=ident["key"], exchange=str(exchange), state=str(state),
                storage_id=f"{role}_local", partitions=lab["partitions"],
                mode="kafka_only" if variant == "B" else "s3_only")
    if role != "gateway":
        data["recipient"] = role
        if archive_local:
            data["archive_local"] = True
    if process_durability:
        data["process_durability"] = True
    data.update(tuning or {})
    del data["recipients"]
    lines = [f"{k} = {json.dumps(v)}" for k, v in data.items()]
    for recipient in recipients:
        lines.extend(["[[recipients]]", f'id = "{recipient}"', "kafka = true",
                      "s3 = true" if variant == "C" else "s3 = false"])
    env = os.environ.copy()
    if variant == "C":
        lines.extend(["[store]", 'profile = "lab"', 'prefix = "files"',
                      'access_env = "FRANZFER_ID"', 'secret_env = "FRANZFER_KEY"'])
        lines.extend(f"{k} = {json.dumps(lab[k])}" for k in ("endpoint", "bucket", "region", "ca"))
        env.update(FRANZFER_ID=ident["access_key"], FRANZFER_KEY=ident["secret_key"])
    cfg.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return [str(root / "franzfer"), "--config", str(cfg)], env, exchange


def process_usage(process):
    # Linux process-wide counters. Cached reads need not appear in read_bytes.
    proc = Path("/proc") / str(process.pid)
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    usage = {"cpu_ticks": int(fields[11]) + int(fields[12])}
    for line in (proc / "io").read_text().splitlines():
        key, value = line.split(":")
        if key in ("read_bytes", "write_bytes"):
            usage[key] = int(value)
    for line in (proc / "status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            usage["peak_rss_kib"] = int(line.split()[1])
    return usage


def resource_delta(initial, process):
    readings = process_usage(process)
    for key in ("cpu_ticks", "read_bytes", "write_bytes"):
        readings[key] -= initial[key]
    readings["ticks_per_second"] = os.sysconf("SC_CLK_TCK")
    return readings


def restart_after_consumption(agents, outputs, rows, expected, timeout):
    # Simulate pickup by an external application before the agents start again.
    for role, exchange in outputs.items():
        consumed = exchange.parent / "consumed"
        consumed.mkdir()
        for row in rows:
            (exchange / row["name"]).rename(consumed / row["name"])
    for role in ["gateway", *outputs, "gateway"]:
        cmd, env, _ = agents[role]
        subprocess.run(cmd + ["run", "--once"], check=True, env=env,
                       stdout=subprocess.DEVNULL, timeout=timeout)
    for exchange in outputs.values():
        if any(not p.name.startswith(".") for p in exchange.iterdir()):
            raise RuntimeError("redelivery after external pickup")
    status = status_of(agents["gateway"])
    if status["deliveries"] != expected or status["unfinished"] or status["outbox"]:
        raise RuntimeError("unexpected state after restart")
    for role in outputs:
        status = status_of(agents[role])
        if status["outbox"] or status["pending"]:
            raise RuntimeError("pending delivery or receipt on restart")


def crash_after_pickup(root, agents, processes, timeout):
    """Only on the isolated warmup. The importer already removed warmup.enc."""
    import signal
    import sqlite3
    from contextlib import closing

    role = "archive"
    cmd, env, exchange = agents[role]
    journal = exchange.parent / "state" / "journal.sqlite"
    process = processes[role]
    deadline = time.monotonic() + timeout
    with closing(sqlite3.connect(journal.as_uri() + "?mode=ro", uri=True)) as db:
        while time.monotonic() < deadline:
            if db.execute("SELECT COUNT(*) FROM inbox WHERE stage IN ('DELIVERED','ARCHIVED')").fetchone()[0] == 1:
                break
            time.sleep(0.001)
        else:
            raise TimeoutError("no durable handoff")
        process.kill()
        if process.wait(timeout=timeout) != -signal.SIGKILL:
            raise RuntimeError("expected SIGKILL")
        pending = db.execute("SELECT COUNT(*) FROM outbox WHERE ack=0").fetchone()[0]
        if pending < 2:
            raise RuntimeError("missed outbox crash window")
    with (root / "archive-restarted.log").open("xb") as log:
        processes[role] = subprocess.Popen(cmd + ["run"], env=env, stdout=log)
    return dict(signal="SIGKILL", role=role, pending_after_kill=pending)


def status_of(agent):
    cmd, env, _ = agent
    return json.loads(subprocess.check_output(cmd + ["status"], env=env, timeout=35))


def timings_since(before, after):
    return {key: [count - before[key][0], ns - before[key][1]]
            for key, (count, ns) in after.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--route", required=True)
    parser.add_argument("--variant", choices=["B", "C"], required=True)
    parser.add_argument("--host-lab", action="store_true")
    parser.add_argument("--restart", action="store_true")
    parser.add_argument("--crash-outbox", action="store_true")
    parser.add_argument("--archive-local", action="store_true")
    parser.add_argument("--process-durability", action="store_true")
    parser.add_argument("--reference")
    parser.add_argument("--binary", type=Path, default=Path("/build/debug/franzfer"))
    parser.add_argument("--results", type=Path, default=Path("/build/benchmarks"))
    add_options(parser)
    parser.add_argument("--groups", type=int, choices=[1, 2], default=1)
    args = resolve(parser, parser.parse_args())
    if not re.fullmatch("bench[0-9a-f]{16}", args.route):
        parser.error("use trial.py to allocate a unique test route")
    profile = Path(os.environ["FRANZFER_LAB"])
    lab = json.loads(profile.read_text(encoding="utf-8"))
    lab["route"] = args.route
    run = lab["run_id"]
    # Existing labs retain their own topic names when examples are updated.
    base = lab["topic"].removeprefix("franzfer.v1.data.")
    if not (re.fullmatch("[a-z0-9-]+", run) and profile.parent.name == run
            and profile.name == "linux.json" and lab["bucket"] == f"franzfer-lab-{run}"
            and lab["bootstrap"] == "kafka:9094" and lab["endpoint"] == "https://s3:9000"
            and re.fullmatch("[a-z][a-z0-9_-]{0,62}", base)
            and lab["topic"] == f"franzfer.v1.data.{base}"
            and all(lab["roles"][r]["group"] == f"franzfer.v1.{base}.{r}" for r in ("archive", "crypto"))):
        parser.error("expected a Franzfer Linux lab")
    if args.host_lab:
        published = json.loads(profile.with_name("profile.json").read_text())
        if (published["run_id"] != run
                or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", published["bootstrap"])
                or not re.fullmatch(r"https://127\.0\.0\.1:[0-9]+", published["endpoint"])):
            parser.error("expected local lab ports on loopback")
        lab.update(bootstrap=published["bootstrap"], endpoint=published["endpoint"])
    # Hold the lock for the lifetime of the runner, across result directories.
    lock = open(f"/build/franzfer-{run}.lock", "a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    run = f"{run}-{args.variant}-{args.scenario}-{time.time_ns()}"
    build = args.binary.parent.name
    if args.reference:
        if not re.fullmatch(re.escape(lab["run_id"] + "-" + args.variant + "-smoke-") + r"[0-9]+", args.reference):
            parser.error("invalid reference")
        folder = args.results.resolve() / args.reference
        ref = json.loads((folder / "summary.json").read_text())
        args.binary = folder / "franzfer"
        if not (ref["ok"] and ref["build"] == "release" and ref["run"] == args.reference
                and digest(args.binary)[1] == ref["binary_sha256"]):
            parser.error("invalid reference build")
        build = "release"
    root = args.results.resolve() / run
    print(f"Results: {root}", file=sys.stderr)
    root.mkdir(parents=True, exist_ok=False)
    os.chmod(root, 0o700)
    binary = root / "franzfer"
    shutil.copy2(args.binary, binary)
    recipients = ["archive", "crypto"][:args.groups]
    agents = {r: configure(lab, root, r, args.variant, recipients, args.archive_local, args.process_durability)
              for r in [*recipients, "gateway"]}
    sender = agents["gateway"][2]
    accepted = {"Archived"} if args.archive_local else {"Delivered", "Archived"}
    outputs = {role: agents[role][2] for role in recipients}
    source = root / "corpus"
    read_start = time.monotonic_ns()
    rows = prepare(source, recipients, args)
    monitor = Observer(rows, outputs)
    prepare_ns = time.monotonic_ns() - read_start
    processes = {}
    publication_log = None
    watchers = ExitStack()
    report = dict(process_durability=args.process_durability, archive_local=args.archive_local, build=build, reference=args.reference, route=args.route, phase=args.phase, scenario=args.scenario, run=run, variant=args.variant, binary_sha256=digest(binary)[1],
                  seed=args.seed, size=args.size, count=args.count, groups=args.groups,
                  partitions=lab["partitions"], poll_ms=POLL * 1000, clock="monotonic_ns",
                  resolution_s=time.get_clock_info("monotonic").resolution, complete=False,
                  prepare_ns=prepare_ns)
    if args.host_lab:
        report["engine"] = "ubuntu-wsl-host"
    try:
        for role, (cmd, env, _) in agents.items():
            subprocess.run(cmd + ["init"], env=env, check=True, timeout=args.timeout,
                           stdout=subprocess.DEVNULL)
        for role, (cmd, env, _) in agents.items():
            with (root / f"{role}.log").open("xb") as log:
                processes[role] = subprocess.Popen(cmd + ["run"], env=env, stdout=log)
        warm = "warmup.enc"
        warm_data = b"Franzfer smoke warmup"
        (source / warm).write_bytes(warm_data)
        (source / warm).rename(sender / warm)
        deadline = time.monotonic() + args.timeout
        published = False
        settle = None
        while True:
            for role, process in processes.items():
                if process.poll() is not None:
                    raise RuntimeError(f"{role} terminated with {process.returncode}")
            if not published:
                if all((d / warm).exists() for d in outputs.values()):
                    for directory in outputs.values():
                        path = directory / warm
                        if path.read_bytes() != warm_data:
                            raise RuntimeError("warmup integrity failure")
                        path.unlink()
                    if args.crash_outbox:
                        report["crash_outbox"] = crash_after_pickup(root, agents, processes, args.timeout)
                    scan = watchers.enter_context(watch(monitor, args.scenario in ("small-1k", "small")))
                    scan()
                    if monitor.events:
                        raise RuntimeError("unexpected historical records, inspect group offsets")
                    while True:
                        warmed = status_of(agents["gateway"])
                        if sum(d["stage"] in accepted for d in warmed["deliveries"]) == args.groups:
                            break
                        if time.monotonic() >= deadline:
                            raise TimeoutError("warmup receipts")
                        time.sleep(0.1)
                    before = {r: status_of(agent)["timings"] for r, agent in agents.items()}
                    initial = {r: process_usage(proc) for r, proc in processes.items()}
                    if args.phase == "load":
                        publication_log = (root / "gateway.log").open("rb")
                        publication_log.seek(0, os.SEEK_END)
                        published_ids = set()
                        partial = b""
                    started = time.monotonic_ns()
                    for row in rows:
                        monitor.publish(row, source, sender)
                    published = True
                    deadline = time.monotonic() + args.timeout
            else:
                scan()
                if publication_log and "observed_published_ns" not in report:
                    lines = (partial + publication_log.read()).split(b"\n")
                    partial = lines.pop()
                    published_ids.update(line for line in lines if re.fullmatch(rb"published [a-f0-9]{32}", line))
                    if len(published_ids) == args.count:
                        report["observed_published_ns"] = time.monotonic_ns() - started
                        report["valid_at_publish_observation"] = len(monitor.valid)
                if len(monitor.valid) == len(monitor.expected):
                    if settle is None:
                        settle = time.monotonic() + 0.5
                    if time.monotonic() >= settle:
                        status = status_of(agents["gateway"])
                        delivered = {(d["transfer"], d["recipient"]) for d in status["deliveries"]
                                     if d["stage"] in accepted}
                        report["confirmed_including_warmup"] = len(delivered)
                        if len(delivered) != (args.count + 1) * args.groups:
                            if time.monotonic() >= deadline:
                                raise TimeoutError("missing final receipts")
                            settle = time.monotonic() + 1
                            continue
                        report["elapsed_ns"] = max(monitor.valid.values()) - min(monitor.starts.values())
                        report["observed_confirmation_ns"] = time.monotonic_ns() - started
                        report["timings"] = {
                            r: timings_since(before[r], (status if r == "gateway" else status_of(agent))["timings"])
                            for r, agent in agents.items()}
                        report["resources"] = {
                            role: resource_delta(initial[role], proc) for role, proc in processes.items()}
                        if args.archive_local:
                            import hashlib
                            expected = [(r["size"], r["sha256"]) for r in rows]
                            expected.append((len(warm_data), hashlib.sha256(warm_data).hexdigest()))
                            for role in recipients:
                                folder = root / role / "state" / "archive"
                                ids = {tid + ".bin" for tid, recipient in delivered if recipient == role}
                                if {p.name for p in folder.iterdir()} != ids:
                                    raise ValueError("archive IDs do not match receipts")
                                if sorted(digest(folder / name) for name in ids) != sorted(expected):
                                    raise ValueError("archive content mismatch")
                            report["archives_including_warmup"] = len(delivered)
                        watchers.close()
                        report["complete"] = True
                        break
            if time.monotonic() >= deadline:
                raise TimeoutError("delivery timeout" if published else "warmup timeout")
            time.sleep(POLL)
    finally:
        if publication_log:
            publication_log.close()
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        for role, process in processes.items():
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            if process.returncode:
                report.setdefault("stop_errors", {})[role] = process.returncode
        watchers.close()
        report.update(monitor.summary())
        report["ok"] = report["ok"] and report["complete"] and "stop_errors" not in report
        if args.restart and report["ok"]:
            try:
                restart_after_consumption(agents, outputs, rows, status["deliveries"], args.timeout)
                report["restart_after_pickup"] = True
            except (OSError, RuntimeError, subprocess.SubprocessError) as err:
                report["restart_after_pickup"] = False
                report["ok"] = False
                print(str(err), file=sys.stderr)
        (root / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in monitor.events))
        text = json.dumps(report, sort_keys=True)
        (root / "summary.json").write_text(text + "\n")
        print(text, flush=True)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
