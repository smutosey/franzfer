"""R4.4. One SQLite FULL receiver, two partitions on the running smokec broker.

.local/lab-venv/Scripts/python.exe -B benchmarks/runner/partition_flow.py
"""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from coordinator_recovery import SIGNALS, notify, wait_for
from offset_restart import CHUNK, IMAGE, NAME, OTHER, field, payload, publication, verify
from replay_control import BINARY, ROLES, check

ROLE = "archive"
SMALL = b"independent inline"
HELD = 3 * CHUNK
SETTINGS = dict(profile="standard", receipts=False, journal_backend="sqlite",
                process_durability=False, move_on_delivery=True, max_file_bytes=2 * CHUNK,
                spool_quota=4 * CHUNK, reserve_free_bytes=64 * 1024**2)


def transfer(part):
    key = bytearray(uuid.uuid4().bytes)
    key[3] = (key[3] & 0xfe) | part  # KFTP uses the first four bytes, big endian.
    return bytes(key)


def inline(route, key):
    manifest = field(1, OTHER.encode()) + field(2, len(SMALL)) + field(3, hashlib.sha256(SMALL).digest())
    return (field(1, 1) + field(3, route.encode()) + field(4, 1) + field(5, b"gateway")
            + field(6, key) + field(7, uuid.uuid4().bytes) + field(9, time.time_ns() // 10**6)
            + field(10, field(1, manifest) + field(2, SMALL)))


def worker(route):
    from run import configure

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(lab["bootstrap"] == "kafka:9094" and re.fullmatch("part[0-9a-f]{16}", route), "lab")
    lab.update(route=route, partitions=2)
    cmd, env, exchange = configure(lab, Path("/trial"), ROLE, "B", [ROLE], False, tuning=SETTINGS)
    cmd[0] = BINARY
    state, log = exchange.parent/"state", exchange.parent/"output"
    subprocess.run(cmd + ["init"], check=True, env=env, timeout=40, stdout=sys.stderr)
    hold = state/"spool/reservation.tmp"
    hold.write_bytes(bytes(HELD))
    check(shutil.disk_usage(state).free >= SETTINGS["reserve_free_bytes"] + SETTINGS["spool_quota"],
          "insufficient physical disk space")

    def outputs():
        return {p.name for p in exchange.iterdir()} - {".franzfer.lock"}

    def take(name, data):
        wait_for(lambda: (exchange/name).exists(), name, process=proc)
        check(outputs() == {name}, f"unexpected outputs {outputs()}")
        result = verify(exchange/name, data)
        (exchange/name).rename(exchange.parent/name)
        return result

    with log.open("xb") as out:
        proc = subprocess.Popen(cmd + ["run"], env=env, stdout=out, stderr=subprocess.STDOUT)
    try:
        notify(SIGNALS, "started", dict(binary_sha256=hashlib.sha256(Path(BINARY).read_bytes()).hexdigest(),
                                        pid=proc.pid))
        wait_for(lambda: " partition_paused " in log.read_text(), "pause", process=proc)
        check(not outputs(), "premature output")
        notify(SIGNALS, "paused", dict(held_bytes=hold.stat().st_size))
        notify(SIGNALS, "independent", take(OTHER, SMALL))
        wait_for(lambda: (SIGNALS/"release").exists(), "independent commit", process=proc)
        check(not outputs() and hold.stat().st_size == HELD, "quota guard failed")
        hold.unlink()
        wait_for(lambda: " partition_resumed " in log.read_text(), "resume", process=proc)
        notify(SIGNALS, "recovered", take(NAME, payload()))
        wait_for(lambda: (SIGNALS/"finish").exists(), "recovery commit", process=proc)
        proc.terminate()
        check(proc.wait(timeout=25) == 0, "receiver shutdown")
        with log.open("ab") as out:
            subprocess.run(cmd + ["run", "--once"], check=True, env=env, timeout=40,
                           stdout=out, stderr=subprocess.STDOUT)
        check(not outputs(), "duplicate after pickup")
        for directory in ("inbox", "stage", "quarantine"):
            check(not any((state/directory).iterdir()), f"residue in {directory}")
        logs = log.read_text()
        delivered = re.findall(r" info delivered .*? transfer=([0-9a-f]{32}) ", logs)
        notify(SIGNALS, "done", dict(delivered=delivered, outputs_after_reopen=[],
               pauses=logs.count(" partition_paused "), resumes=logs.count(" partition_resumed ")))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def main():
    import matched
    from provision import AdminClient, Consumer, Producer, TopicPartition, kafka, provision_route

    lab = json.loads((matched.LAB/"profile.json").read_text())
    check(lab["run_id"] == "smokec" and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]),
          "expected local smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    admin = json.loads((matched.LAB/"admin/root.json").read_text())
    route = "part" + secrets.token_hex(8)
    topics = AdminClient(kafka(lab, admin)).list_topics(timeout=10).topics
    check(not any(route in t.split(".") for t in topics), "route already exists")
    data, replay = f"franzfer.v1.data.{route}", f"franzfer.v1.replay.{route}.{ROLE}"
    lab.update(topic=data, partitions=2)
    for role in ROLES:
        lab["roles"][role]["group"] = f"franzfer.v1.{route}.{role}"
    lab["roles"]["gateway"]["group"] = f"franzfer.v1.receipts.{route}.gateway"
    provision_route(lab, admin, route, receipts=False)
    receiver = lab["roles"][ROLE]
    producer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                         "enable.idempotence": True, "message.timeout.ms": 20000})
    keys = [transfer(i) for i in range(2)]
    result = dict(route=route, group=receiver["group"], settings=SETTINGS, positions={},
                  transfers=[key.hex() for key in keys])

    def send(part, records):
        reports = []
        for value in records:
            producer.produce(data, partition=part, key=keys[part], value=value,
                             on_delivery=lambda e, m: reports.append((e, m.partition(), m.offset())))
        check(not producer.flush(30) and reports == [(None, part, i) for i in range(len(records))],
              f"delivery reports {reports}")

    def stage(name):
        wait_for(lambda: (folder/name).exists() or (folder/"failure").exists(), name, 85)
        if (folder/"failure").exists():
            raise RuntimeError((folder/"failure").read_text())
        result[name] = json.loads((folder/name).read_text())

    def positions(label, expected, high):
        parts = [TopicPartition(t, i) for t in (data, replay) for i in range(2)]

        def reached():
            rows = reader.committed(parts, timeout=8)
            offsets = {(p.topic, p.partition): p.offset for p in rows}
            actual = [offsets[p.topic, p.partition] for p in parts]
            result["positions"][label] = dict(data=actual[:2], replay=actual[2:])
            check(not any(p.error for p in rows) and actual[2:] == [0, 0]
                  and all(a in (0, b) for a, b in zip(actual, expected)), f"{label} commit {actual}")
            return actual[:2] == expected

        wait_for(reached, label, 45)
        marks = [reader.get_watermark_offsets(p, timeout=8) for p in parts[:2]]
        check(marks == [(0, h) for h in high], f"{label} watermarks {marks}")
        result["positions"][label]["watermarks"] = marks

    observer = Consumer({**kafka(lab, receiver), "group.id": receiver["group"],
                         "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "allow.auto.create.topics": False})
    with closing(observer) as reader, tempfile.TemporaryDirectory(dir=matched.ROOT/".local") as tmp:
        folder = Path(tmp)
        mounts = ["-v", "/trial", "-w", "/work", "-v", "franzfer-build:/build:ro", "-v", f"{folder}:/signals"]
        for path in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
            mounts += ["-v", f"{matched.ROOT/path}:/work/{path}:ro"]
        cid = matched.docker("run", "-d", "--network", network, *matched.quota(2, 1536), *mounts,
                             IMAGE, "python3", "-B", "benchmarks/runner/partition_flow.py", "--worker", route)
        try:
            stage("started")
            positions("initial", [0, 0], [0, 0])
            send(0, publication(route, keys[0]))
            stage("paused")
            positions("paused", [0, 0], [4, 0])
            send(1, [inline(route, keys[1])])
            stage("independent")
            positions("before_release", [0, 1], [4, 1])
            notify(folder, "release", {})
            stage("recovered")
            positions("recovered", [4, 1], [4, 1])
            notify(folder, "finish", {})
            stage("done")
            check(result["done"]["delivered"] == result["transfers"][::-1], "delivery order or duplicate")
            positions("reopened", [4, 1], [4, 1])
        except Exception:
            print(json.dumps(result, indent=2), file=sys.stderr)
            subprocess.run(["docker", "logs", "--tail", "30", cid], stdout=sys.stderr, timeout=10)
            raise
        finally:
            matched.docker("rm", "-fv", cid)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--worker":
        try:
            worker(sys.argv[2])
        except Exception as error:
            notify(SIGNALS, "failure", {"worker_error": str(error)})
            raise
    elif len(sys.argv) == 1:
        main()
    else:
        raise SystemExit(__doc__)
