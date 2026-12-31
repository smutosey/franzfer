"""Probe a disposable SQLite FULL receiver on smokec with no changes to the broker.

.local/lab-venv/Scripts/python.exe -B benchmarks/runner/health_recovery.py
Append --reconnect to repeat ten outages on one warmed receiver.
Add --idle-release for a second run with the three-second idle cache release.
"""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from coordinator_recovery import Proxy, SIGNALS, notify, wait_for
from flow_recovery import BINARY, TUNING
from offset_restart import IMAGE, NAME, OTHER, payload, publication, verify

PORT = 9080
CONFIG = dict(TUNING, monitor=f"127.0.0.1:{PORT}", receipts=False)
RECONNECTS = 10
IDLE_SECONDS = 6


def get(endpoint):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=3)
    try:
        conn.request("GET", "/" + endpoint)
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        conn.close()


def exercise(proxy, process, exchange, reconnect):
    state = exchange.parent / "state"
    samples = {}
    series = set()

    def observe(label, ready, metric=None, timeout=25):
        started = time.monotonic()

        def reached():
            try:
                live = get("live")[0]
            except ConnectionRefusedError:
                if label == "initial":
                    return False
                raise
            status = get("ready")[0]
            code, body = get("metrics")
            if code != 200 or live != 200:
                raise RuntimeError(f"{label} live={live} metrics={code}")
            values = dict(line.split() for line in body.splitlines() if line.startswith(
                ("franzfer_ready ", "franzfer_spool_headroom_bytes ", "franzfer_disk_headroom_bytes ")))
            if status != ready or values["franzfer_ready"] != str(int(ready == 200)):
                time.sleep(.15)
                return False
            if metric and values[metric] != "0":
                return False
            identities = [line.rsplit(" ", 1)[0] for line in body.splitlines() if line.startswith("franzfer_")]
            if label == "initial":
                series.update(identities)
            assert len(identities) == len(series) and set(identities) == series, label
            samples[label] = dict(live=live, ready=status, metrics=code, series=len(series),
                                  observed_after_s=round(time.monotonic() - started, 3), **values)
            if reconnect:
                counters = dict(row.split() for row in body.splitlines() if row.startswith("franzfer_")
                                and "{" not in row)
                samples[label].update(resources(process.pid, counters))
            return True

        wait_for(reached, label, timeout, process)

    def interrupt():
        previous = proxy.rejected
        interrupted = proxy.cut()
        observe("kafka_offline", 503, timeout=75)
        wait_for(lambda: proxy.rejected > previous, "client reconnect", 10, process)
        count, rejected = proxy.restore()
        observe("kafka_restored", 200, timeout=70)
        assert proxy.connected > count
        return interrupted, rejected - previous

    observe("initial", 200)
    outputs = [exchange / NAME, exchange / OTHER]
    if reconnect:
        started = time.monotonic()
        result = dict(pid=process.pid, initial=samples.pop("initial"), idle_s=IDLE_SECONDS, rounds=[])
        for i in range(RECONNECTS + 1):
            interrupted, rejected = interrupt() if i else (0, 0)
            notify(SIGNALS, f"send{i}", {})
            wait_for(lambda: all(p.exists() for p in outputs), "two files", 30, process)
            observe("delivered", 200)
            verified = {NAME: verify(outputs[0], payload()), OTHER: verify(outputs[1], payload()[::-1])}
            for output in outputs:
                output.unlink()
            time.sleep(IDLE_SECONDS)
            observe("idle", 200)
            assert samples["idle"]["delivered_total"] == (i+1)*2 and not any(p.exists() for p in outputs)
            result["rounds"].append(dict(round=i, interrupted=interrupted, rejected=rejected,
                                         verified=verified, **samples))
            samples.clear()
        result["elapsed_s"] = round(time.monotonic() - started, 3)
        return result

    # Allocate only on the private 128 MiB tmpfs. Leave the journal ample space.
    space = shutil.disk_usage(state)
    assert space.total == 128 * 1024**2 and space.free > CONFIG["reserve_free_bytes"]
    with tempfile.TemporaryFile(dir=state.parent) as hold:
        os.posix_fallocate(hold.fileno(), 0, space.free - CONFIG["reserve_free_bytes"] + 1024**2)
        observe("below_reserve", 503, "franzfer_disk_headroom_bytes")
    observe("disk_restored", 200)

    interrupted, rejected = interrupt()

    hold = state / "spool/health-reservation.tmp"
    with hold.open("xb") as f:
        f.write(bytes(CONFIG["spool_quota"]))
    notify(SIGNALS, "send0", {})
    observe("quota_exhausted", 503, "franzfer_spool_headroom_bytes")
    assert int(samples["quota_exhausted"]["franzfer_disk_headroom_bytes"]) > 0
    assert not any(p.exists() for p in outputs)
    hold.unlink()
    wait_for(lambda: all(p.exists() for p in outputs), "files after quota release", 50, process)
    observe("quota_restored", 200)
    assert int(samples["quota_restored"]["franzfer_spool_headroom_bytes"]) > 0
    verified = {NAME: verify(outputs[0], payload()), OTHER: verify(outputs[1], payload()[::-1])}
    return dict(samples=samples, interrupted=interrupted, rejected=rejected,
                verified=verified, pid=process.pid, tmpfs_bytes=space.total)


def resources(pid, metrics):
    def number(key):
        value = metrics["franzfer_" + key]
        return None if value == "NaN" else int(value)
    return dict(rss_kib=number("process_resident_bytes") // 1024,
                anon_kib=number("process_anonymous_bytes") // 1024,
                threads=number("process_threads"), fds=len(list(Path(f"/proc/{pid}/fd").iterdir())),
                sqlite_bytes=number("sqlite_memory_bytes"), releases=number("memory_releases_total"),
                fetch_records=number("fetch_queue_records"), lag=number("consumer_lag_records"),
                delivered_total=number("delivered_total"), restarts=number("restarts_total"))


def pause_and_kill(proxy, cmd, env, state):
    marker = state / "stage/retry.v1"

    def ready():
        try:
            return get("ready")[0] == 200
        except ConnectionRefusedError:
            return False

    with subprocess.Popen(cmd + ["run"], env=env) as child:
        try:
            wait_for(ready, "first session", 30, child)
            proxy.cut()
            wait_for(marker.is_file, "saved retry deadline", 45, child)
            record = marker.read_bytes()
        finally:
            child.kill()
            child.wait(timeout=10)
            proxy.restore()
    assert len(record) == 16 and child.returncode == -9 and marker.read_bytes() == record
    return dict(wait_s=int.from_bytes(record[:8], "big"),
                deadline_ms=int.from_bytes(record[8:], "big"),
                restart_ms=time.time_ns() // 1_000_000, signal="SIGKILL")


def worker(route, reconnect, restart):
    from run import configure

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    assert lab["bootstrap"] == "kafka:9094" and socket.gethostbyname("kafka") == "127.0.0.1"
    lab["route"] = route
    cmd, env, exchange = configure(lab, Path("/trial"), "archive", "B", ["archive"], False,
                                   tuning=CONFIG)
    cmd[0] = BINARY
    with Proxy(lab["bucket"] + "-kafka") as proxy:
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        try:
            subprocess.run(cmd + ["init"], check=True, env=env, timeout=45)
            if restart:
                state = exchange.parent / "state"
                deadline = pause_and_kill(proxy, cmd, env, state)
            log = exchange.parent / "receiver.log"
            with log.open("xb") as out, subprocess.Popen(
                    cmd + ["run"], env=env, stdout=out, stderr=subprocess.STDOUT) as process:
                try:
                    digest = hashlib.sha256(Path(f"/proc/{process.pid}/exe").read_bytes()).hexdigest()
                    if restart:
                        wait_for(lambda: not (state/"stage/retry.v1").exists(), "retry due", 10, process)
                        deadline["consumed_ms"] = time.time_ns() // 1_000_000
                        assert deadline["wait_s"] == 1
                        assert deadline["restart_ms"] < deadline["deadline_ms"] <= deadline["consumed_ms"]
                    result = exercise(proxy, process, exchange, reconnect)
                    if restart:
                        result["restart"] = deadline
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=25)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        raise
                assert process.returncode == 0
            if reconnect:
                events = re.findall(r'^(\d+) error paused .*?"retry_seconds":(\d+)', log.read_text(), re.M)
                result["pauses"] = [dict(unix_ms=int(ms), retry_s=int(delay)) for ms, delay in events]
                result["recovered_ms"] = [int(ms) for ms in re.findall(
                    r'^(\d+) info recovered ', log.read_text(), re.M)]
            result.update(binary_sha256=digest,
                          settings=CONFIG, route=route, exit=process.returncode)
            notify(SIGNALS, "done", result)
        finally:
            proxy.shutdown()


def main(reconnect, idle_release, restart):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/acceptance"))
    from sidecar import ROOT, docker, provision

    route = "health" + secrets.token_hex(8)
    path, network = provision([route])
    from provision import Producer, kafka
    lab = json.loads((path / "profile.json").read_text())
    with tempfile.TemporaryDirectory(dir=ROOT/".local") as tmp:
        folder = Path(tmp)
        mounts = ["-v", "franzfer-build:/build:ro", "-v", f"{folder}:/signals"]
        for item in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
            mounts += ["-v", f"{ROOT/item}:/work/{item}:ro"]
        cid = docker("run", "-d", "--network", network, "--add-host", "kafka:127.0.0.1",
                     "--tmpfs", "/trial:rw,size=128m", "--memory", "512m", "--cpus", "2",
                     "-w", "/work", *mounts, IMAGE, "python3", "-B",
                     "benchmarks/runner/health_recovery.py", "--worker", route,
                     *(["--restart"] if restart else []), *(["--reconnect"] if reconnect else []), *(["--idle-release"] if idle_release else []))
        try:
            def signal(name):
                if (folder/"failure").exists():
                    raise RuntimeError("health worker failed")
                return (folder/name).exists()
            producer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                                 "enable.idempotence": True, "message.timeout.ms": 20000})
            acks = []
            for i in range(RECONNECTS + 1 if reconnect else 1):
                wait_for(lambda: signal(f"send{i}"), "receiver", 245)
                for name in (NAME, OTHER):
                    key = uuid.uuid4().bytes
                    for record in publication(route, key, name):
                        producer.produce(f"franzfer.v1.data.{route}", key=key, value=record, partition=0,
                                         on_delivery=lambda e, m: acks.append(None if e else m.offset()))
                remaining = producer.flush(30)
                assert remaining == 0 and acks == list(range((i+1)*8)), acks
            wait_for(lambda: signal("done"), "recovery", 95)
            result = json.loads((folder/"done").read_text())
            print(json.dumps(dict(result, offsets=acks), indent=2))
        except Exception:
            subprocess.run(["docker", "logs", "--tail", "25", cid], stdout=sys.stderr, timeout=10)
            raise
        finally:
            docker("rm", "-fv", cid)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("health verification requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", help=argparse.SUPPRESS)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--reconnect", action="store_true")
    mode.add_argument("--restart", action="store_true", help="Kill during a saved pause and resume")
    parser.add_argument("--idle-release", action="store_true")
    args = parser.parse_args()
    if args.idle_release and not args.reconnect:
        parser.error("--idle-release requires --reconnect")
    if args.worker:
        try:
            if args.idle_release:
                CONFIG["memory_idle_release_secs"] = 3
            worker(args.worker, args.reconnect, args.restart)
        except Exception:
            notify(SIGNALS, "failure", {})
            raise
    else:
        main(args.reconnect, args.idle_release, args.restart)
