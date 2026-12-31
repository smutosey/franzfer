"""Revoke a live Franzfer receiver's assignment midway through a Kafka-only file.

.local/lab-venv/Scripts/python.exe -B benchmarks/runner/rebalance.py
Uses a fresh route on smokec. Only the receiver opens the disposable journal.
"""
import hashlib
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time
import uuid

from coordinator_recovery import SETTINGS, SIGNALS, notify, wait_for
from offset_restart import CHUNK, IMAGE, NAME, OTHER, payload, publication, verify

TUNING = {**SETTINGS, "kafka_group_assignment": True, "move_on_delivery": True, "receive_workers": 16}


def worker(route, ids):
    from run import configure
    from health_recovery import get, PORT

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    if lab["bootstrap"] != "kafka:9094" or not re.fullmatch("rebalance[0-9a-f]{16}", route):
        raise ValueError("unexpected lab or route")
    root = Path("/trial")
    lab["route"] = route
    cmd, env, exchange = configure(lab, root, "archive", "B", ["archive"], False, tuning=dict(TUNING, monitor=f"127.0.0.1:{PORT}"))
    cmd[0] = "/build/release/franzfer"
    state = exchange.parent/"state"
    output = root/"stdout"

    def observation(active):
        live, _ = get("live")
        ready, _ = get("ready")
        status, metrics = get("metrics")
        lines = metrics.splitlines()
        edges = [s for s in lines if s.startswith("franzfer_edge_info{")]
        if (live != 200 or status != 200 or ready != (200 if active else 503)
                or f"franzfer_ready {int(active)}" not in lines
                or len(edges) != 1 or route not in edges[0]):
            raise RuntimeError(f"inconsistent route telemetry {live}/{ready}/{status}, {edges}")
        return dict(live=live, ready=ready, metrics=status, edge=edges[0])

    def rejected(reason):
        test = subprocess.run(cmd + ["run", "--once"], capture_output=True, text=True, timeout=15)
        if test.returncode <= 0 or test.stdout or reason not in test.stderr:
            raise RuntimeError(f"expected refusal ({reason}): {test.returncode} {test.stderr[-500:]}")
        return test.returncode

    subprocess.run(cmd + ["init"], check=True, env=env, timeout=60, stdout=sys.stderr)
    with output.open("xb") as log:
        process = subprocess.Popen(cmd + ["run"], stdout=log)
    try:
        notify(SIGNALS, "ready", dict(pid=process.pid, binary_sha256=hashlib.sha256(
            Path(cmd[0]).read_bytes()).hexdigest()))
        stage = state/"stage"
        wait_for(lambda: (exchange/NAME).exists() and
                 any(p.stat().st_size == CHUNK for p in stage.glob("*.part")),
                 "partial second file", 90, process)
        first = verify((exchange/NAME).rename(root/NAME), payload())
        part, = stage.glob("*.part")
        partial = verify(part, payload()[::-1][:CHUNK])
        notify(SIGNALS, "partial", dict(first=first, part=partial, http=observation(True),
                                        second_owner_exit=rejected("directory already owned")))
        wait_for(lambda: (SIGNALS/"inspect").exists(), "split assignment", 100, process)
        if (exchange/OTHER).exists() or (exchange/NAME).exists():
            raise RuntimeError("delivery with a split assignment")
        notify(SIGNALS, "paused", dict(pid=process.pid, http=observation(False)))
        wait_for(lambda: (SIGNALS/"confirmed").exists(), "commit after peer left", 100, process)
        wait_for((exchange/OTHER).exists, "second delivery", 30, process)
        resumed = observation(True)
        process.terminate()
        if process.wait(timeout=30) != 0:
            raise RuntimeError(f"SIGTERM exit {process.returncode}")
        delivered = re.findall(r" info delivered .*? transfer=([0-9a-f]{32}) ", output.read_text())
        if delivered != ids or (exchange/NAME).exists() or list(stage.glob("*.part")):
            raise RuntimeError(f"unexpected deliveries or stale assembly: {delivered}")
        second = verify(exchange/OTHER, payload()[::-1])
        # The receiver has exited. Hide its journal only inside this anonymous volume.
        journal = state/"journal.sqlite"
        journal.rename(root/"saved.sqlite")
        missing = rejected("journal SQL")
        if journal.exists():
            raise RuntimeError("missing journal was silently replaced")
        notify(SIGNALS, "done", dict(pid=process.pid, delivered=delivered, second=second,
                                     missing_journal_exit=missing, http=resumed))
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def main():
    import matched
    from provision import AdminClient, Consumer, Producer, TopicPartition, kafka, provision_route

    lab = json.loads((matched.LAB/"profile.json").read_text())
    if (lab["run_id"] != "smokec" or lab["partitions"] != 1
            or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"])):
        raise ValueError("expected local smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    route = "rebalance" + secrets.token_hex(8)
    data = lab["topic"] = f"franzfer.v1.data.{route}"
    replay = f"franzfer.v1.replay.{route}.archive"
    for role, ident in lab["roles"].items():
        ident["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                          else f"franzfer.v1.{route}.{role}")
    root = json.loads((matched.LAB/"admin/root.json").read_text())
    provision_route(lab, root, route)
    admin = AdminClient(kafka(lab, root))
    archive = lab["roles"]["archive"]
    group = archive["group"]
    config = {**kafka(lab, archive), "group.id": group, "enable.auto.commit": False,
              "enable.auto.offset.store": False, "allow.auto.create.topics": False,
              "auto.offset.reset": "error", "partition.assignment.strategy": "roundrobin"}
    reader = Consumer(config)  # Offset queries only. Never subscribe this client.
    producer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                         "enable.idempotence": True, "message.timeout.ms": 20000})
    ids = [uuid.uuid4().bytes for _ in range(2)]
    records = [(key, value) for key, name in zip(ids, [NAME, OTHER])
               for value in publication(route, key, name)]
    result = dict(route=route, settings=TUNING, transfers=[key.hex() for key in ids],
                  positions={}, assignments={})

    def send(start, end):
        reports = []
        for key, value in records[start:end]:
            producer.produce(data, key=key, value=value, partition=0,
                             on_delivery=lambda e, m: reports.append((e, m.offset())))
        if producer.flush(30) or reports != [(None, n) for n in range(start, end)]:
            raise RuntimeError(f"unexpected delivery reports {reports}")

    def assignment(label, split=False):
        description = admin.describe_consumer_groups([group], request_timeout=10)[group].result()
        owners = {m.client_id: sorted(p.topic for p in m.assignment.topic_partitions)
                  for m in description.members}
        result["assignments"][label] = owners
        expected = {"franzfer", "000-peer"} if split else {"franzfer"}
        if (description.state.name != "STABLE" or set(owners) != expected
                or sorted(t for topics in owners.values() for t in topics) != sorted([data, replay])
                or not all(owners.values())):
            raise RuntimeError(f"{label}: unexpected group assignment {owners}")

    parts = [TopicPartition(t, 0) for t in (data, replay)]

    def position(label, target, high, previous=None):
        def reached():
            check()
            offsets = reader.committed(parts, timeout=10)
            actual = {p.topic: p.offset for p in offsets}
            result["positions"][label] = actual
            if (any(p.error for p in offsets) or actual.get(replay) != 0
                    or actual[data] not in (previous, target)):
                raise RuntimeError(f"{label}: unsafe offsets {actual}")
            if actual[data] == target:
                return True
            time.sleep(.2)
            return False
        wait_for(reached, label, 75)
        low, end = reader.get_watermark_offsets(parts[0], timeout=10, cached=False)
        result["positions"][label] = dict(data=target, replay=0, low=low, high=end)
        if (low, end) != (0, high):
            raise RuntimeError(f"{label}: unexpected watermarks {(low, end)}")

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
            wait_for(ready, name, 95)
            result[name] = json.loads((folder/name).read_text())

        cid = None
        try:
            cid = matched.docker("run", "-d", "--network", network, *matched.quota(2, 1536),
                                 *mounts, IMAGE, "python3", "-B", "benchmarks/runner/rebalance.py",
                                 "--worker", route, json.dumps(result["transfers"]))
            stage("ready")
            position("initialized", 0, 0)
            # Two four-record publications. Hold back the second Chunk and End.
            send(0, 6)
            stage("partial")
            position("partial", 4, 6, previous=0)
            assignment("before")
            peer = Consumer({**config, "client.id": "000-peer"})
            try:
                peer.subscribe([data, replay])

                def joined():
                    check()
                    msg = peer.poll(.2)
                    if msg is not None and msg.error():
                        raise RuntimeError(str(msg.error()))
                    return len(peer.assignment()) == 1

                wait_for(joined, "peer assignment", 60)
                assignment("split", True)
                send(6, 8)
                time.sleep(2)  # Cross the receiver's one-second idle flush interval.
                notify(folder, "inspect", {})
                stage("paused")
                position("split", 4, 8)
            finally:
                peer.close()
            position("resumed", 8, 8, previous=4)
            assignment("after")
            notify(folder, "confirmed", {})
            stage("done")
            if len({result[k]["http"]["edge"] for k in ("partial", "paused", "done")}) != 1:
                raise RuntimeError("rebalance changed the subscription identity")
            position("stopped", 8, 8)
            result["events"] = [line for line in subprocess.check_output(
                ["docker", "logs", cid], stderr=subprocess.STDOUT, text=True, timeout=10
            ).splitlines() if " assignment_" in line]
        except Exception:
            print(json.dumps(result, indent=2), file=sys.stderr)
            if cid:
                subprocess.run(["docker", "logs", "--tail", "30", cid], stdout=sys.stderr, timeout=10)
            raise
        finally:
            if cid:
                matched.docker("rm", "-fv", cid)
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
