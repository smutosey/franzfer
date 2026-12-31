"""Matched per-role Docker limits on one already running smokec broker."""
import argparse
from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import tempfile
import time

import legacy
from provision import provision_route
from scenarios import SCENARIOS, add_scenario

ROOT = legacy.ROOT
LAB = ROOT/".local/lab/smokec"

# For 1 MiB inputs with two 512 KiB chunks, Begin and End make four
# records per transfer. Leave space for envelope overhead and poll reserve.
KAFKA_BULK = dict(capture_batch_files=64, capture_batch_bytes=64*1024**2,
                  receive_workers=32, receive_batch_records=128,
                  receive_batch_bytes=40*1024**2)


def standard_settings(capture_mib=16):
    return dict(profile="standard", move_on_delivery=True,
                kafka_fetch_backoff_ms=10, kafka_fetch_partition_kib=4160,
                capture_batch_files=max(32, capture_mib), capture_batch_bytes=capture_mib << 20,
                receive_workers=16, upload_workers=16)


def can_retry_warmup(folder, variant):
    """A JVM warmup may expose a partial file. Never retry a measured run."""
    summary = folder / "summary.json"
    if variant != "A" or not summary.is_file() or (folder / "abort").exists():
        return False
    data = json.loads(summary.read_text())
    return not (data.get("start_ns") or data["complete"] or data["deliveries"] or data["failures"])


def backend_settings(backend):
    if backend == "sqlite":
        return {}
    if backend == "offsets":
        return {"journal_backend": "offsets", "allow_volatile_state": True}
    if backend == "fjall":
        return {"journal_backend": "fjall"}
    if backend in ("valkey", "valkey_ram"):
        settings = {"journal_backend": "valkey", "valkey_address": "/valkey/server.sock"}
        if backend == "valkey_ram":
            settings.update(allow_volatile_state=True, valkey_aof=False)
        return settings
    raise ValueError("unknown backend")


def valkey_container(volume):
    # Verify the existing shared volume before Docker could create one on a typo.
    if not re.fullmatch(r"franzfer-bench-valkey-[a-z0-9-]+", volume):
        raise ValueError("invalid Valkey volume")
    cid, running, mounts = docker("inspect", "--type", "container", "-f",
                                 "{{.Id}} {{.State.Running}} {{json .Mounts}}", volume).split(" ", 2)
    if running != "true" or not any(m["Type"] == "volume" and m.get("Name") == volume
                                    for m in json.loads(mounts)):
        raise ValueError("expected a running Valkey with its namesake volume")
    return cid


def valkey_snapshot(cid):
    # The server may be reused. memory.peak is cumulative since container start.
    files = ("cpu.max", "memory.current", "memory.peak", "memory.max", "memory.swap.max",
             "cpu.stat", "memory.events")
    raw = subprocess.check_output(
        ["docker", "exec", cid, "cat", "/proc/uptime", *("/sys/fs/cgroup/" + f for f in files)],
        text=True, timeout=15)
    uptime, cpu, current, peak, memory, swap, *counters = raw.splitlines()
    values = dict(line.split() for line in counters)
    return dict(uptime_cs=round(float(uptime.split()[0]) * 100), cpu_max=cpu,
                memory_current_bytes=int(current), memory_peak_bytes=int(peak),
                memory_max=int(memory) if memory != "max" else memory,
                swap_max=int(swap) if swap != "max" else swap,
                usage_usec=int(values["usage_usec"]), nr_throttled=int(values["nr_throttled"]),
                throttled_usec=int(values["throttled_usec"]), oom_kill=int(values["oom_kill"]))


def quota(cpus, memory_mib):
    size = f"{memory_mib}m"
    return ["--cpus", str(cpus), "--memory", size, "--memory-swap", size]


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def check_space(scenario, move, jvm):
    # Allow for input, sender archive, tmp, exchange and receiver archive,
    # Base64 in Kafka and filesystem overhead. Docker's VHDX may grow.
    count, size, _ = SCENARIOS[scenario]
    payload = count * size
    copies = 7 if jvm else (3 if move else 4)
    minimum = 40 * 2**30 + copies * payload
    if shutil.disk_usage(ROOT).free < minimum:
        raise RuntimeError(f"low space: need {minimum / 2**30:g} GiB")


def await_leader(lab, topic):
    """Provisioning can return before the new partition has an active leader."""
    root = json.loads((LAB/"admin/root.json").read_text())
    admin = legacy.AdminClient(legacy.kafka(lab, root))
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        info = admin.list_topics(timeout=10).topics.get(topic)
        if info and not info.error and set(info.partitions) == {0}:
            p = info.partitions[0]
            if not p.error and p.leader >= 0 and p.leader in p.isrs:
                return
        time.sleep(1)
    raise TimeoutError("no Kafka leader before warmup")


def trial(dest, label, scenario, variant, settings, resources, cpus, memory_mib, valkey_volume=None,
          trace=False, jvm_profile=False, before=False, net=False, startup=False, telemetry=None,
          executable=None, sync_inputs=False):
    server = valkey_container(valkey_volume) if valkey_volume else None
    heap_mib = memory_mib // 2
    run = "bench"+secrets.token_hex(8)
    folder = dest/label
    folder.mkdir()
    lab = json.loads((LAB/"profile.json").read_text())
    if lab["run_id"] != "smokec" or lab["partitions"] != 1 or not lab["bootstrap"].startswith("127.0.0.1:"):
        raise ValueError("unexpected lab")
    network = legacy.lab_network(lab, "smokec")
    topic = f"legacy.synthetic.{run}.files"
    group = f"legacy.synthetic.{run}.archive"
    jar, sha = legacy.JAR, legacy.SHA
    if variant == "A":
        if jvm_profile:
            import legacy_profile as probe
            info = json.loads(probe.INFO.read_text())
            if legacy.digest(Path(probe.__file__))[1] != info["patcher_sha256"]:
                raise ValueError("unexpected JVM instrumentation")
            jar, sha = probe.JAR, info["binary_sha256"]
        if legacy.digest(jar)[1] != sha:
            raise ValueError("unexpected JVM build")
        legacy.provision(lab, topic, group, LAB)
    else:
        lab["topic"] = f"franzfer.v1.data.{run}"
        for role, ident in lab["roles"].items():
            ident["group"] = (f"franzfer.v1.receipts.{run}.gateway" if role == "gateway"
                              else f"franzfer.v1.{run}.{role}")
        provision_route(lab, json.loads((LAB/"admin/root.json").read_text()), run,
                        initialize_offsets=settings.get("journal_backend") != "offsets",
                        receipts=settings.get("receipts", True))
    # Anonymous scratch volume belongs only to this trial. Existing lab volumes are never removed.
    volume = docker("volume", "create")
    mounts = ["-v", f"{volume}:/trial", "-w", "/work"]
    if server:
        mounts += ["-v", f"{valkey_volume}:/valkey:ro"]
    for path in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
        mounts += ["-v", f"{ROOT/path}:/work/{path}:ro"]
    script = ["franzfer-dev:local", "python3", "-B", "benchmarks/runner/matched_worker.py"]
    opts = [run, variant, sha, json.dumps(settings), "--scenario", scenario, "--timeout", "420"]
    if sync_inputs:
        opts.append("--sync-inputs")
    if startup:
        opts.append("--startup")
    if trace and variant != "A":
        opts.append("--trace")
    if before:
        opts.append("--before")
    if net:
        opts.append("--net")
    if scenario != "smoke":
        opts.append("--load")
    clients = {}
    limits = {}
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        scoped = ExitStack()
        try:
            build = ["-v", f"{legacy.build_volume()}:/build:ro"]
            if executable is not None:
                if variant != "B" or before or not executable.is_file():
                    raise ValueError("expected a local Kafka-only release executable")
                build += ["-v", f"{executable.resolve()}:/build/release/franzfer:ro"]
            docker("run", "--rm", "--network", network, *mounts, *build,
                   *script, "prepare", *opts)
            if scenario == "large" or startup:
                await_leader(lab, topic if variant == "A" else lab["topic"])
            for role in legacy.ROLES:
                cmd = ["run", "-d", "--network", network, *quota(cpus, memory_mib)]
                if variant == "A":
                    legacy.configure(Path(tmp)/role, lab, role, topic, group)
                    launch=[]
                    if startup:
                        from startup import gate
                        launch=gate("/data")
                    cmd += ["-v", f"{Path(tmp)/role}:/run-a:ro", "-v", f"{jar}:/app/client.jar:ro",
                            "--mount", f"type=volume,src={volume},dst=/data,volume-subpath={role}",
                            "-w", "/data", legacy.JVM, *launch, "java", f"-Xmx{heap_mib}m",
                            "-Dlogback.configurationFile=/run-a/logback.xml",
                            "-Dmicronaut.config.files=/run-a/application.yml",
                            "-Dmicronaut.config-client.enabled=false", "-jar", "/app/client.jar"]
                else:
                    cmd += [*mounts, *script, role, *opts]
                cid = clients[role] = docker(*cmd)
                cpu, mem, swap = docker("exec", cid, "cat", "/sys/fs/cgroup/cpu.max",
                                        "/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory.swap.max").splitlines()
                if cpu.split() != [str(cpus*100000), "100000"] or int(mem) != memory_mib*1024**2 or int(swap):
                    raise ValueError(f"unmatched limits: {cpu} {mem} {swap}")
                limits[role] = dict(cpu_max=cpu, memory_max=int(mem), swap_max=int(swap))
            if telemetry:
                scoped.enter_context(telemetry.collectors(docker, clients, Path(tmp)))
            with (folder/"observe.log").open("wb") as out:
                command = ["docker", "run", "--rm", "--network", "none", *mounts,
                           "-v", f"{folder}:/result", *script, "observe", *opts]
                if server:
                    before = valkey_snapshot(server)
                if resources:
                    from client_usage import observe
                    rc, usage = observe(command+["--resources"], folder, clients, out,
                                        min_free=40 * 2**30, net=net)
                else:
                    rc = subprocess.call(command, stdout=out)
                if server:
                    after = valkey_snapshot(server)
            result = json.loads((folder/"summary.json").read_text())
            if startup:
                if rc or not result["complete"] or result["last_matching"]!=2:
                    raise RuntimeError(f"incomplete startup trial {folder}")
                result.update(limits=limits,settings=settings,lab="smokec",trial=label)
                if variant=="A":
                    result["jvm_heap_mib"]=heap_mib
                return result
            if server:
                if (after["uptime_cs"] <= before["uptime_cs"] or after["usage_usec"] < before["usage_usec"]
                        or after["oom_kill"] != before["oom_kill"]):
                    raise ValueError("invalid Valkey cgroup interval")
                result["valkey_usage"] = {"before": before, "after": after}
            if variant == "A":
                result["jvm_heap_mib"] = heap_mib
                if jvm_profile:
                    result.update(variant="A-profile", build=info)
            if resources:
                result["usage"] = usage
            if not result["complete"] and variant == "A" and result.get("start_ns"):
                checks = {}
                for role,cid in clients.items():
                    state = json.loads(docker("inspect","-f","{{json .State}}",cid))
                    checks[role] = dict(oom=state["OOMKilled"], exit=state["ExitCode"], running=state["Running"])
                (folder/"inspect.json").write_text(json.dumps(checks))
                result.update(inspect=checks)
                if not result.get("timed_out") or any(not c["running"] for c in checks.values()):
                    result.update(limits=limits, settings=settings, lab="smokec", trial=label, inspect=checks)
                    result["failures"] = dict(Counter(result["failures"]))
                    result.pop("latency_ns",None)
                    result["missing_count"] = len(result.pop("missing"))
                    print(label, "interrupted", result["deliveries"],flush=True)
                    return result
            elif not result["complete"] or result["verified_bytes"] != result["count"]*result["size"]:
                raise RuntimeError(f"incomplete {folder}")
            proof = ("confirmed_including_warmup" if settings.get("receipts", True)
                     else "published_including_warmup")
            if variant != "A" and (rc or not result["ok"] or result.get(proof) != result["count"]+1):
                raise RuntimeError(f"invalid Franzfer trial {folder}")
            for role, cid in clients.items():
                if docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
                    raise RuntimeError(f"{role} exited")
            result.update(limits=limits, settings=settings, lab="smokec", trial=label)
            if variant == "A" and jvm_profile:
                probe.collect(folder.resolve(), list(clients.values()))
                result["phases"] = json.loads((folder/"profile.json").read_text())["phases"]
                if not all(result["phases"].values()):
                    raise ValueError("missing JVM metrics")
            if telemetry:
                result["telemetry"] = telemetry.snapshot(docker, clients)
            result["failures"] = dict(Counter(result["failures"]))
            result.pop("latency_ns", None)
            print(label, "verified" if result["ok"] and result["complete"] else "observed",
                  round(result.get("elapsed_ns", result["observed_ns"])/1e9, 3),
                  "full_ns", result["full_ns"], result["failures"], flush=True)
            return result
        finally:
            scoped.close()
            for role, cid in clients.items():
                if variant != "A":
                    with (folder/f"{role}.log").open("wb") as f:
                        subprocess.run(["docker","logs",cid], stdout=f, stderr=f)
                docker("rm", "-fv", cid)
            docker("volume", "rm", volume)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_scenario(parser)
    parser.add_argument("--orders", nargs="+")
    parser.add_argument("--backend", choices=("sqlite", "fjall", "valkey", "valkey_ram", "offsets"),
                        default="sqlite")
    parser.add_argument("--valkey-volume", help="Existing Valkey socket volume and server container name")
    parser.add_argument("--cpus", type=int, default=1, choices=range(1, 17))
    parser.add_argument("--memory-mib", type=int, default=640, help="Per role, JVM heap uses half")
    parser.add_argument("--resources", action="store_true")
    parser.add_argument("--trace", action="store_true", help="Linux monotonic phase intervals for Franzfer")
    parser.add_argument("--before", action="store_true", help="Use pinned pre-optimization Franzfer binary")
    parser.add_argument("--net", action="store_true", help="TCP counters on both Linux clients")
    parser.add_argument("--capture-mib", type=int, choices=range(1,257), metavar="N")
    parser.add_argument("--fetch-kib", type=int)
    parser.add_argument("--jvm-profile", action="store_true", help="Use separate instrumented JAR for A")
    parser.add_argument("--ephemeral-data", action="store_true",
                        help="Remove only this run's synthetic data topic after successful verification")
    parser.add_argument("--move", action="store_true", help="move verified inbox files to exchange on the receiver only")
    parser.add_argument("--standard", action="store_true",
                        help="Franzfer standard defaults, move and Valkey retention with 1-day windows")
    parser.add_argument("--wide", action="store_true", help="D/E raise counts, F raises Kafka byte and record limits, G/H test fetch backoff")
    args = parser.parse_args()
    if args.backend in ("valkey", "valkey_ram"):
        if not re.fullmatch(r"franzfer-bench-valkey-[a-z0-9-]+", args.valkey_volume or ""):
            parser.error("Valkey requires --valkey-volume franzfer-bench-valkey-<suffix>")
    elif args.valkey_volume is not None:
        parser.error("--valkey-volume is only valid for Valkey")
    if args.orders is None:
        args.orders = ["ABC", "BCA", "CAB"] if args.backend == "sqlite" else ["BC", "CB", "BC"]
    if args.backend != "sqlite" and any("A" in order for order in args.orders):
        parser.error("JVM variant A is available only in the default SQLite comparison")
    if not 512 <= args.memory_mib <= 8192:
        parser.error("--memory-mib must be in 512..8192")
    if args.standard:
        if args.before:
            parser.error("--standard needs the current binary")
        args.move = True
    if args.move and any("A" in order for order in args.orders):
        parser.error("--move is only available to Franzfer")
    if (args.net or args.before or args.capture_mib or args.fetch_kib is not None) and any("A" in order for order in args.orders):
        parser.error("Franzfer-only options in JVM trial")
    if args.net and not args.resources:
        parser.error("--net requires --resources")
    if args.fetch_kib is not None and (args.before or not 1 <= args.fetch_kib <= 65536):
        parser.error("--fetch-kib requires the current binary and 1..65536")
    if args.scenario != "smoke" and not args.load:
        parser.error("--load required")
    if any(not order or len(order) != len(set(order)) or set(order)-set("ABCDEFGH" if args.wide else "ABC") for order in args.orders):
        parser.error("invalid order")
    dest = ROOT/".local"/("matched-"+secrets.token_hex(6))
    dest.mkdir()
    print(dest, flush=True)
    for i, order in enumerate(args.orders):
        for v in order:
            check_space(args.scenario, args.move, v == "A")
            settings = backend_settings(args.backend)
            if args.standard:
                settings.update(standard_settings())
                if args.backend in ("valkey","valkey_ram"):
                    settings.update(valkey_active_retention_secs=86400,valkey_history_ttl_secs=86400)
            if args.move:
                settings.update(move_on_delivery=True)
            if v in "DE":
                settings.update(capture_batch_files=64, receive_workers=32, upload_workers=32)
            if v in "FH":
                settings.update(KAFKA_BULK)
            if v in "GH":
                settings.update(kafka_fetch_backoff_ms=10)
            if v == "H":
                settings.update(kafka_prefetch_kib=40960)
            if args.capture_mib:
                settings.update(capture_batch_bytes=args.capture_mib * 2**20)
            if args.fetch_kib is not None:
                settings.update(kafka_fetch_partition_kib=args.fetch_kib)
            label = f"{i+1}-{v}"
            try:
                row = trial(dest, label, args.scenario, dict(D="B", E="C", F="B", G="B", H="B").get(v,v), settings,
                            args.resources, args.cpus, args.memory_mib, args.valkey_volume,
                            args.trace, args.jvm_profile, args.before, args.net)
            except RuntimeError:
                if not can_retry_warmup(dest / label, v):
                    raise
                print(label, "failed before measurement", flush=True)
                check_space(args.scenario, False, True)
                row = trial(dest, label+"-retry", args.scenario, v, settings, args.resources, args.cpus,
                            args.memory_mib, jvm_profile=args.jvm_profile)
            with (dest/"results.jsonl").open("a") as out:
                print(json.dumps(row),file=out)
            if args.ephemeral_data and row["complete"] and row["last_matching"] == row["count"]:
                remove_trial_topic(row,v)


def remove_trial_topic(row,v):
    if not row["complete"] or row["last_matching"]!=row["count"]:
        raise ValueError("unverified trial")
    run = row["run"]
    if not re.fullmatch(r"bench[0-9a-f]{16}", run):
        raise ValueError("unexpected benchmark route")
    lab = json.loads((LAB/"profile.json").read_text())
    root = json.loads((LAB/"admin/root.json").read_text())
    admin = legacy.AdminClient(legacy.kafka(lab, root))
    topic = f"legacy.synthetic.{run}.files" if v == "A" else f"franzfer.v1.data.{run}"
    admin.delete_topics([topic], request_timeout=15)[topic].result()


if __name__ == "__main__":
    main()
