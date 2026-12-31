"""Interrupt only a disposable receiver's TCP links just before a due commit.

.local/lab-venv/Scripts/python -B benchmarks/runner/coordinator_recovery.py
Append --binary /build/release/franzfer-before-sync for the comparison build.
The host sends fixtures and reads offsets on its usual listener. Only the test
container resolves the advertised internal listener kafka:9094 to loopback.
TLS is end-to-end. By default the receiver stays alive. With --stop-offline
send SIGTERM during the outage and reopen the same SQLite FULL journal.
Use --drain-offline for the corresponding operator command over local IPC.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import select
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from offset_restart import IMAGE, NAME, OTHER, payload, publication, verify

BINARIES = ("/build/release/franzfer", "/build/release/franzfer-before-sync")
NAMES = (NAME, OTHER, "progress.enc")
SETTINGS = {"receive_workers": 1, "kafka_fetch_backoff_ms": 10,
            "journal_backend": "sqlite", "process_durability": False}
STOP_TIMEOUT = 30
SIGNALS = Path("/signals")


def notify(folder, name, data):
    tmp = folder / (name + ".tmp")
    tmp.write_text(json.dumps(data), encoding="utf-8")
    tmp.replace(folder / name)


class Relay(socketserver.BaseRequestHandler):
    def handle(self):
        proxy = self.server
        with proxy.lock:
            if not proxy.enabled:
                proxy.rejected += 1
                return
            epoch = proxy.epoch
        try:
            with socket.create_connection(proxy.upstream, timeout=5) as remote:
                pair = (self.request, remote)
                with proxy.lock:
                    if epoch != proxy.epoch:
                        return
                    proxy.links.add(pair)
                    proxy.connected += 1
                try:
                    while True:
                        readable, _, _ = select.select(pair, [], [], 1)
                        for src in readable:
                            data = src.recv(65536)
                            if not data:
                                return
                            # Drop only the selected direction. In the lost-ack test
                            # requests must keep flowing even after a fetch response.
                            drop = proxy.drop_reply if src is remote else proxy.drop_request
                            if drop and drop():
                                proxy.held.set()
                                continue
                            if src is remote and proxy.hold_after and proxy.hold_after.exists():
                                # The offsets init test kills the client while its reply
                                # is withheld. TLS stays end to end and bytes are opaque.
                                proxy.held.set()
                                proxy.release.wait(15)
                                return
                            (remote if src is self.request else self.request).sendall(data)
                finally:
                    with proxy.lock:
                        proxy.links.discard(pair)
        except OSError:
            # Connections are expected to close on a cut or a client reconnect.
            return


class Proxy(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, broker, hold_after=None, drop_reply=None, drop_request=None):
        self.hold_after = hold_after
        self.drop_reply = drop_reply
        self.drop_request = drop_request
        self.held = threading.Event()
        self.release = threading.Event()
        self.upstream = (broker, 9094)
        self.lock = threading.Lock()
        self.links = set()
        self.enabled = True
        self.connected = self.rejected = self.epoch = 0
        super().__init__(("127.0.0.1", 9094), Relay)

    def cut(self):
        with self.lock:
            if not self.links:
                raise RuntimeError("no active TCP connections to interrupt")
            self.enabled = False
            self.epoch += 1
            count = len(self.links)
            for pair in self.links:
                for conn in pair:
                    try:
                        conn.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
            return count

    def restore(self):
        with self.lock:
            if not self.rejected:
                raise RuntimeError("no reconnect attempts during outage")
            self.enabled = True
            return self.connected, self.rejected


def wait_for(predicate, label, timeout=75, process=None):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if process and process.poll() is not None:
            raise RuntimeError(f"receiver exited while waiting for {label}: {process.returncode}")
        if predicate():
            return
        time.sleep(.025)
    raise TimeoutError(label)


def stop_disconnected(process, proxy, cmd, method):
    wait_for(lambda: proxy.rejected > 0, "offline reconnect attempt", 15, process)
    started = time.monotonic()
    forced = False
    try:
        if method == "drain":
            answer = subprocess.check_output(cmd + ["drain"], timeout=STOP_TIMEOUT)
            if not json.loads(answer)["draining"]:
                raise RuntimeError("local drain was not accepted")
        else:
            process.terminate()
        code = process.wait(timeout=max(0, STOP_TIMEOUT - (time.monotonic() - started)))
    except subprocess.TimeoutExpired:
        # Cleanup only. A forced exit must never satisfy the shutdown check.
        forced = True
        process.kill()
        process.wait(timeout=5)
        raise TimeoutError("receiver did not exit within 30 s of shutdown request") from None
    finally:
        notify(SIGNALS, "stopped", dict(
            pid=process.pid, signal=method, forced=forced, deadline_s=STOP_TIMEOUT,
            elapsed_s=time.monotonic()-started, returncode=process.returncode, rejected=proxy.rejected))
    if code != 0:
        raise RuntimeError(f"offline {method} exit code {code}")


def gated_receiver(cmd, folder, ids, proxy, recovery_timeout, route, stop_offline):
    import fcntl

    # As in offset_restart.py, use stdout as a barrier before reader.finish.
    # Admit exactly ONE delivery log. With one worker the first file starts
    # CommitBatch's timer. The second handoff blocks in note_delivery. Waiting
    # >1s makes finish on that record call flush before publishing receipts.
    # Current text logs begin with a millisecond timestamp. Prime the pipe
    # for the exact length of one line, normalizing only that timestamp.
    if cmd[0] == BINARIES[1]:
        lines = [f"delivered {i}\n".encode() for i in ids]
    else:
        size = len(payload())
        lines = [(f"0000000000000 info delivered route={route} role=consumer "
                  f'node=archive_local transfer={i} {{"bytes":{size}}}\n').encode()
                 for i in ids]

    def normalized(data):
        return re.sub(rb"(?m)^[0-9]{13}(?= info delivered )", b"0"*13, data)

    read, write = os.pipe()
    process = None
    try:
        capacity = fcntl.fcntl(write, fcntl.F_GETPIPE_SZ)
        filler = bytes(capacity - len(lines[0]))
        if os.write(write, filler) != len(filler):
            raise RuntimeError("failed to prime delivery barrier")
        os.set_blocking(read, False)
        process = subprocess.Popen(cmd + ["run"], stdout=write)
        exchange = folder / "exchange"
        paths = [exchange / name for name in NAMES]
        wait_for(paths[1].exists, "second delivery barrier", process=process)
        first = verify(paths[0], payload())
        second = verify(paths[1], payload()[::-1])
        time.sleep(1.25)
        interrupted = proxy.cut()
        cut = time.monotonic()
        initial = os.read(read, capacity)
        if not initial.startswith(filler) or normalized(initial[len(filler):]) != lines[0]:
            raise RuntimeError("expected first delivery only at stdout barrier")

        observed = bytearray()

        def logs(expected):
            try:
                observed.extend(os.read(read, capacity))
            except BlockingIOError:
                pass
            output = normalized(observed)
            if not expected.startswith(output):
                raise RuntimeError("unexpected delivery or duplicate output")
            return output == expected

        wait_for(lambda: logs(lines[1]), "second log after cut", 10, process)
        notify(SIGNALS, "offline", dict(pid=process.pid, interrupted=interrupted,
                                        first=first, second=second))
        if stop_offline:
            wait_for(lambda: (SIGNALS/"stop").exists(), "host shutdown request", 75, process)
            stop_disconnected(process, proxy, cmd, stop_offline)
            # Simulate pickup. A duplicate install cannot hide behind an
            # existing file and the next run cannot silently overwrite it.
            for i in (0, 1):
                paths[i] = paths[i].rename(folder / NAMES[i])
        wait_for(lambda: (SIGNALS/"restore").exists(), "host outage checks", 120,
                 None if stop_offline else process)
        if paths[2].exists() or not logs(lines[1]):
            raise RuntimeError("third delivery bypassed the interrupted proxy")
        baseline, rejected = proxy.restore()
        restored = time.monotonic()
        if stop_offline:
            process = subprocess.Popen(cmd + ["run"], stdout=write)
        notify(SIGNALS, "online", dict(rejected=rejected, outage_s=restored-cut))
        expected = lines[1] + lines[2]
        wait_for(lambda: paths[2].exists() and logs(expected), "third delivery",
                 recovery_timeout, process)
        delivered = time.monotonic()
        wait_for(lambda: (SIGNALS/"confirmed").exists(), "broker confirmation",
                 recovery_timeout + 20, process)
        if proxy.connected <= baseline or not logs(expected):
            raise RuntimeError("missing TCP reconnection or log")
        remaining = NAMES[2:] if stop_offline else NAMES
        if sorted(p.name for p in exchange.iterdir() if p.name != ".franzfer.lock") != sorted(remaining):
            raise RuntimeError("unexpected receiver directory contents")
        if list((folder/"state/stage").glob("*.part")):
            raise RuntimeError("unfinished staging files")
        checks = {p.name: verify(p, payload() if i == 0 else payload()[::-1])
                  for i, p in enumerate(paths)}
        if checks[NAME] != first or checks[OTHER] != second:
            raise RuntimeError("content changed after reconnection")
        status = json.loads(subprocess.check_output(cmd + ["status"], timeout=35))
        if stop_offline and (status["journal_backend"] != "sqlite" or status["volatile_state"]
                             or status["pending"] or status["outbox"]):
            raise RuntimeError("unexpected journal state after restart")
        if process.poll() is not None or not logs(expected):
            raise RuntimeError("receiver terminated or delivered again")
        return dict(pid=process.pid, new_connections=proxy.connected-baseline,
                    exchange_files=sorted(remaining),
                    journal={k:status[k] for k in ("journal_backend","volatile_state","pending","outbox") if k in status},
                    recovery_to_file_s=delivered-restored, verified=checks,
                    timings={k: v for k, v in status["timings"].items()
                             if k.startswith("kafka_") or k == "session_retries"})
    finally:
        if process and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        os.close(write)
        os.close(read)


def worker(route, ids, binary, recovery_timeout, stop_offline, move):
    from run import configure

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    if (lab["bootstrap"] != "kafka:9094" or not re.fullmatch(r"franzfer-lab-smokec", lab["bucket"])
            or socket.gethostbyname("kafka") != "127.0.0.1" or binary not in BINARIES):
        raise ValueError("unexpected lab or missing container-local DNS override")
    root = Path("/trial")
    lab["route"] = route
    tuning = dict(SETTINGS, move_on_delivery=True) if move else SETTINGS
    cmd, env, _ = configure(lab, root, "archive", "B", ["archive"], False, tuning=tuning)
    cmd[0] = binary
    with Proxy(lab["bucket"] + "-kafka") as proxy:
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        try:
            subprocess.run(cmd + ["init"], check=True, env=env, timeout=60, stdout=sys.stderr)
            notify(SIGNALS, "ready", dict(binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest()))
            wait_for(lambda: (SIGNALS/"start").exists(), "host data")
            result = gated_receiver(cmd, root / "archive", ids, proxy, recovery_timeout,
                                    route, stop_offline)
            notify(SIGNALS, "done", result)
        finally:
            proxy.shutdown()


def run(binary, outage, timeout, stop_offline=False, move=False):
    import matched
    if stop_offline is True:
        stop_offline = "SIGTERM"
    from provision import Consumer, Producer, TopicPartition, committed, kafka, provision_route

    lab = json.loads((matched.LAB / "profile.json").read_text())
    if (lab["run_id"] != "smokec" or lab["partitions"] != 1
            or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"])):
        raise ValueError("expected local smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    route = "recovery" + secrets.token_hex(8)
    topic = lab["topic"] = f"franzfer.v1.data.{route}"
    replay = f"franzfer.v1.replay.{route}.archive"
    for role, ident in lab["roles"].items():
        ident["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                          else f"franzfer.v1.{route}.{role}")
    provision_route(lab, json.loads((matched.LAB / "admin/root.json").read_text()), route)
    archive = lab["roles"]["archive"]
    reader = Consumer({**kafka(lab, archive), "group.id": archive["group"],
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "allow.auto.create.topics": False})
    producer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                         "enable.idempotence": True, "message.timeout.ms": 20000})
    ids = [uuid.uuid4().bytes for _ in NAMES]
    values = [(key, msg) for key, name in zip(ids, NAMES) for msg in publication(route, key, name)]
    split, end = 8, 12
    if len(values) != end:
        raise ValueError("expected four records per fixture")
    results = dict(route=route, binary=binary, settings=dict(SETTINGS, move_on_delivery=move), positions={},
                   transfers=[key.hex() for key in ids])
    if stop_offline:
        results["stop_offline"] = True

    def send(start, stop):
        reports = []
        for key, msg in values[start:stop]:
            producer.produce(topic, key=key, value=msg, partition=0,
                             on_delivery=lambda err, m: reports.append((err, m.offset())))
        if producer.flush(30) or reports != [(None, i) for i in range(start, stop)]:
            raise RuntimeError(f"unexpected delivery reports {reports}")

    parts = [TopicPartition(t, 0) for t in (topic, replay)]

    def position(label, expected, high):
        offsets = committed(reader, parts)
        actual = {part.topic: part.offset for part in offsets}
        watermarks = reader.get_watermark_offsets(parts[0], timeout=10, cached=False)
        results["positions"][label] = dict(data=actual.get(topic), replay=actual.get(replay),
                                            low=watermarks[0], high=watermarks[1])
        if (any(part.error for part in offsets) or actual != {topic: expected, replay: 0}
                or watermarks != (0, high)):
            raise RuntimeError(f"{label}: offsets {actual}, watermarks {watermarks}")

    cid = None
    with tempfile.TemporaryDirectory(dir=matched.ROOT/".local") as tmp:
        folder = Path(tmp)
        mounts = ["-v", "/trial", "-w", "/work", "-v", "franzfer-build:/build:ro",
                  "-v", f"{folder}:/signals"]
        for path in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
            mounts += ["-v", f"{matched.ROOT/path}:/work/{path}:ro"]

        def check():
            if (folder/"failure").exists():
                raise RuntimeError((folder/"failure").read_text())

        def stage(name, seconds=75):
            def ready():
                check()
                try:
                    results[name] = json.loads((folder/name).read_text())
                except (FileNotFoundError, PermissionError):
                    # On Windows the bind mount can show the new name before
                    # the writer releases the rename handle.
                    return False
                return True
            wait_for(ready, name, seconds)

        try:
            cid = matched.docker(
                "run", "-d", "--network", network, "--add-host", "kafka:127.0.0.1",
                *matched.quota(2, 1536), *mounts, IMAGE,
                "python3", "-B", "benchmarks/runner/coordinator_recovery.py",
                "--worker", route, json.dumps(results["transfers"]), binary, str(timeout),
                *(["--stop", stop_offline] if stop_offline else []), *(["--move"] if move else []))
            stage("ready")
            position("initialized", 0, 0)
            send(0, split)
            notify(folder, "start", {})
            stage("offline", 90)
            position("disconnected", 0, split)
            send(split, end)
            resume_at = time.monotonic() + outage
            if stop_offline:
                notify(folder, "stop", {})
                stage("stopped", STOP_TIMEOUT + 25)
                position("stopped", 0, end)
            time.sleep(max(0, resume_at-time.monotonic()))
            position("backlog", 0, end)
            notify(folder, "restore", {})
            stage("online")
            began = time.monotonic()
            while time.monotonic() - began < timeout:
                check()
                offsets = reader.committed(parts, timeout=5)
                current = {part.topic: part.offset for part in offsets}
                results["last_offsets"] = current
                if (any(part.error for part in offsets) or current.get(replay) != 0
                        or current.get(topic) not in (0, 4, split, end)):
                    raise RuntimeError(f"unsafe Kafka offset during recovery: {current}")
                if current[topic] == end:
                    break
                time.sleep(.2)
            else:
                raise TimeoutError("no Kafka commit after reconnect")
            results["observed_commit_s"] = time.monotonic() - began
            position("recovered", end, end)
            notify(folder, "confirmed", {})
            stage("done")
            restarted = results["done"]["pid"] != results["offline"]["pid"]
            if restarted != bool(stop_offline):
                raise RuntimeError("unexpected receiver PID after recovery")
        except Exception as error:
            results["error"] = str(error)
            for event in ("offline", "stopped", "online", "failure"):
                if (folder/event).exists():
                    results[event] = json.loads((folder/event).read_text())
            print(json.dumps(results, indent=2), file=sys.stderr)
            if cid:
                subprocess.run(["docker", "logs", "--tail", "30", cid], stdout=sys.stderr, timeout=15)
            raise
        finally:
            if cid:
                matched.docker("rm", "-fv", cid)
            reader.close()
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "--worker":
        try:
            worker(sys.argv[2], json.loads(sys.argv[3]), sys.argv[4], int(sys.argv[5]),
                   sys.argv[7] if sys.argv[6:7] == ["--stop"] else None, "--move" in sys.argv[6:])
        except Exception as error:
            notify(SIGNALS, "failure", {"worker_error": str(error)})
            raise
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--binary", choices=BINARIES, default=BINARIES[0])
        parser.add_argument("--move", action="store_true", help="Move the verified inbox file into exchange")
        stop = parser.add_mutually_exclusive_group()
        stop.add_argument("--drain-offline", dest="stop_offline", action="store_const", const="drain",
                          help="Require a clean IPC drain within 30 s offline, then restart")
        stop.add_argument("--stop-offline", action="store_const", const="SIGTERM",
                            help="Require a clean SIGTERM exit within 30 s offline, then restart")
        parser.add_argument("--outage", type=int, default=12, help="Minimum seconds disconnected")
        parser.add_argument("--timeout", type=int, default=90, help="Seconds allowed after restoration")
        args = parser.parse_args()
        if not (5 <= args.outage <= 60 and 15 <= args.timeout <= 300):
            parser.error("outage must be 5..60 s and recovery timeout 15..300 s")
        run(args.binary, args.outage, args.timeout, args.stop_offline, args.move)
