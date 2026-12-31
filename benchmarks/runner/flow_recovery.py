"""One Kafka-only quota incident on a fresh route of the running smokec lab.

.local/lab-venv/Scripts/python.exe -B benchmarks/runner/flow_recovery.py
"""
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

from coordinator_recovery import SETTINGS, SIGNALS, notify, wait_for
from offset_restart import CHUNK, IMAGE, NAME, OTHER, payload, publication, verify

ROLES = ("archive", "crypto")
FILES = {NAME: payload(), OTHER: payload()[::-1]}
TUNING = dict(SETTINGS, move_on_delivery=True, receive_batch_records=1,
              max_file_bytes=2*CHUNK, spool_quota=4*CHUNK, reserve_free_bytes=64*1024**2)
BINARY = "/build/release/franzfer"


def worker(route, ids):
    from run import configure

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    if lab["bootstrap"] != "kafka:9094" or not re.fullmatch("flow[0-9a-f]{16}", route):
        raise ValueError("unexpected lab or route")
    lab["route"] = route
    root = Path("/trial")
    agents, live = {}, {}

    def log(role):
        return root / role / "stdout"

    def state(role):
        return root / role / "state"

    def wait(test, label):
        def check():
            for role, proc in live.items():
                if proc.poll() is not None:
                    raise RuntimeError(f"{role} exited {proc.returncode} during {label}")
            return test()
        wait_for(check, label, 60)

    def outputs(role):
        return sorted(p.name for p in agents[role][2].iterdir() if p.name != ".franzfer.lock")

    def inspect(role):
        exchange = agents[role][2]
        if set(outputs(role)) != set(FILES):
            raise RuntimeError(f"unexpected output for {role}")
        return {name: verify(exchange/name, data) for name, data in FILES.items()}

    try:
        for role in ROLES:
            cmd, env, exchange = configure(lab, root, role, "B", ROLES, False, tuning=TUNING)
            cmd[0] = BINARY
            agents[role] = cmd, env, exchange
            subprocess.run(cmd + ["init"], check=True, env=env, timeout=40, stdout=sys.stderr)
        hold = state("archive") / "spool/flow-reservation.tmp"
        with hold.open("xb") as f:
            f.write(bytes(3*CHUNK))
        for role, (cmd, env, _) in agents.items():
            with log(role).open("xb") as out:
                live[role] = subprocess.Popen(cmd + ["run"], env=env, stdout=out, stderr=subprocess.STDOUT)
        notify(SIGNALS, "started", dict(binary_sha256=hashlib.sha256(Path(BINARY).read_bytes()).hexdigest(),
                                        pids={r: p.pid for r, p in live.items()}))
        stage = state("crypto") / "stage"
        wait(lambda: any(p.stat().st_size == CHUNK for p in stage.glob("*.part"))
             and " paused " in log("archive").read_text(), "quota refusal and open assembly")
        part, = stage.glob("*.part")
        partial = verify(part, FILES[NAME][:CHUNK])
        if any(outputs(r) for r in ROLES):
            raise RuntimeError("premature output")
        notify(SIGNALS, "partial", partial)
        wait(lambda: (SIGNALS/"inspect").exists(), "independent commit")
        free = shutil.disk_usage(hold.parent).free
        if free < TUNING["reserve_free_bytes"] + TUNING["spool_quota"]:
            raise RuntimeError("insufficient actual free disk")
        if outputs("archive") or hold.stat().st_size != 3*CHUNK:
            raise RuntimeError("quota guard failed")
        quarantine = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in
                      (state("archive")/"quarantine").glob("*.bin")}
        if quarantine:
            raise RuntimeError("temporary storage pressure quarantined a valid record")
        notify(SIGNALS, "blocked", dict(held_bytes=hold.stat().st_size, disk_free=free,
               pause_events=sum(" paused " in s for s in log("archive").read_text().splitlines()),
               archive_outputs=0, quarantine=quarantine, crypto=inspect("crypto")))
        wait(lambda: (SIGNALS/"release").exists(), "release request")
        hold.unlink()
        notify(SIGNALS, "released", {})
        wait(lambda: (SIGNALS/"finish").exists(), "recovery commit")
        done = {}
        for role, (cmd, env, exchange) in agents.items():
            proc = live[role]
            proc.terminate()
            if proc.wait(timeout=25) != 0:
                raise RuntimeError(f"{role} exit {proc.returncode}")
            done[role] = dict(pid=proc.pid, files=inspect(role))
            for name in FILES:
                (exchange/name).rename(root/role/name)
            with log(role).open("ab") as out:
                subprocess.run(cmd + ["run", "--once"], check=True, timeout=35, env=env,
                               stdout=out, stderr=subprocess.STDOUT)
            delivered = re.findall(r" info delivered .*? transfer=([0-9a-f]{32}) ", log(role).read_text())
            repeated = outputs(role)
            if delivered != ids or repeated or any((state(role)/"stage").iterdir()) or any(
                    (state(role)/"inbox").iterdir()):
                raise RuntimeError(f"unexpected delivery or residue for {role}: {delivered}, {repeated}")
            done[role].update(delivered=delivered, outputs_after_reopen=repeated)
        notify(SIGNALS, "done", done)
    finally:
        for proc in live.values():
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def main():
    import matched
    from provision import Consumer, Producer, TopicPartition, kafka, provision_route

    lab = json.loads((matched.LAB/"profile.json").read_text())
    if (lab["run_id"] != "smokec" or lab["partitions"] != 1
            or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"])):
        raise ValueError("expected local smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    route = "flow" + secrets.token_hex(8)
    data = lab["topic"] = f"franzfer.v1.data.{route}"
    for role, ident in lab["roles"].items():
        ident["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                          else f"franzfer.v1.{route}.{role}")
    provision_route(lab, json.loads((matched.LAB/"admin/root.json").read_text()), route)
    readers = {r: Consumer({**kafka(lab, lab["roles"][r]), "group.id": lab["roles"][r]["group"],
                           "enable.auto.commit": False, "allow.auto.create.topics": False})
               for r in ROLES}
    producer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                         "enable.idempotence": True, "message.timeout.ms": 20000})
    ids = [uuid.uuid4().bytes for _ in FILES]
    records = [(key, value) for key, name in zip(ids, FILES) for value in publication(route, key, name)]
    result = dict(route=route, settings=TUNING, transfers=[key.hex() for key in ids], positions={},
                  groups={r: lab["roles"][r]["group"] for r in ROLES},
                  first_begin_sha256=hashlib.sha256(records[0][1]).hexdigest())

    def send(start, end):
        reports = []
        for key, value in records[start:end]:
            producer.produce(data, key=key, value=value, partition=0,
                             on_delivery=lambda e, m: reports.append((e, m.offset())))
        if producer.flush(30) or reports != [(None, n) for n in range(start, end)]:
            raise RuntimeError(f"unexpected delivery reports {reports}")

    def positions(label, high, archive, crypto):
        def reached():
            check()
            offsets = {}
            for role, reader in readers.items():
                replay = f"franzfer.v1.replay.{route}.{role}"
                parts = reader.committed([TopicPartition(t, 0) for t in (data, replay)], timeout=8)
                pos = {p.topic: p.offset for p in parts}
                if (any(p.error for p in parts) or pos[replay] != 0 or pos[data] not in (0, 4, 8)
                        or pos[data] > (archive if role == "archive" else crypto)):
                    raise RuntimeError(f"{label} unsafe commit {role} {pos}")
                offsets[role] = dict(data=pos[data], replay=pos[replay])
            if offsets["archive"]["data"] == archive and offsets["crypto"]["data"] == crypto:
                result["positions"][label] = offsets
                return True
            time.sleep(.15)
            return False
        wait_for(reached, label, 45)
        low, end = readers["archive"].get_watermark_offsets(TopicPartition(data, 0), timeout=8)
        if (low, end) != (0, high):
            raise RuntimeError(f"unexpected watermarks {(low, end)}")
        result["positions"][label].update(low=low, high=end)

    with tempfile.TemporaryDirectory(dir=matched.ROOT/".local") as tmp:
        folder = Path(tmp)
        mounts = ["-v", "/trial", "-w", "/work", "-v", "franzfer-build:/build:ro",
                  "-v", f"{folder}:/signals"]
        for path in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
            mounts += ["-v", f"{matched.ROOT/path}:/work/{path}:ro"]

        def check():
            if (folder/"failure").exists():
                raise RuntimeError((folder/"failure").read_text())

        def stage(name):
            def ready():
                check()
                return (folder/name).exists()
            wait_for(ready, name, 80)
            result[name] = json.loads((folder/name).read_text())

        cid = None
        try:
            cid = matched.docker("run", "-d", "--network", network, *matched.quota(2, 1536),
                                 *mounts, IMAGE, "python3", "-B", "benchmarks/runner/flow_recovery.py",
                                 "--worker", route, json.dumps(result["transfers"]))
            stage("started")
            positions("initial", 0, 0, 0)
            send(0, 2)
            stage("partial")
            time.sleep(1.25)
            positions("open", 2, 0, 0)
            send(2, 8)
            positions("independent", 8, 0, 8)
            notify(folder, "inspect", {})
            stage("blocked")
            positions("before_release", 8, 0, 8)
            notify(folder, "release", {})
            stage("released")
            positions("recovered", 8, 8, 8)
            notify(folder, "finish", {})
            stage("done")
            positions("reopened", 8, 8, 8)
        except Exception:
            print(json.dumps(result, indent=2), file=sys.stderr)
            if cid:
                subprocess.run(["docker", "logs", "--tail", "30", cid], stdout=sys.stderr, timeout=10)
            raise
        finally:
            if cid:
                matched.docker("rm", "-fv", cid)
            for reader in readers.values():
                reader.close()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--worker":
        try:
            worker(sys.argv[2], json.loads(sys.argv[3]))
        except Exception as error:
            notify(SIGNALS, "failure", {"worker_error": str(error)})
            raise
    elif len(sys.argv) == 1:
        main()
    else:
        raise SystemExit(__doc__)
