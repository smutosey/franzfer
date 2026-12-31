"""R4.3. Interrupt a disposable gateway on smokec, then verify both Kafka streams.

.local/lab-venv/Scripts/python.exe -B benchmarks/runner/sender_restart.py
Use --ordered to queue an independent Inline file during a multipart outage.
Add --lost-end-ack to cut responses once the broker holds the complete file.

Only the gateway container uses the TCP relay. The independent host reader
never commits offsets. No broker or existing route is stopped or modified.
"""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading

from coordinator_recovery import Proxy, SIGNALS, notify, wait_for
from offset_restart import IMAGE, field
from replay_control import BINARY, ROLES, check

NAME = "restart.enc"
NEXT = "later.enc"
FOLLOWUP = b"next file"
SIZE = (20 << 20) + 17
CHUNK = 32 << 10
PARTS = (SIZE + CHUNK - 1) // CHUNK
SETTINGS = dict(profile="standard", journal_backend="sqlite", process_durability=False,
                chunk_bytes=CHUNK, max_file_bytes=SIZE)
LINGER_MS = 75  # Keep the first attempt observable even on fast storage.


def block(index):
    return hashlib.shake_256(b"sender-restart" + index.to_bytes(4, "big")).digest(
        min(CHUNK, SIZE - index * CHUNK))


def snapshot(state, published, ordered=False):
    with closing(sqlite3.connect((state/"journal.sqlite").as_uri()+"?mode=ro", uri=True)) as db:
        rows = db.execute("""SELECT t.id, p.id, p.plan, t.digest, t.size, t.stage, p.confirmed
                             FROM transfers t JOIN publications p ON t.id=p.transfer ORDER BY t.rowid""").fetchall()
    check(len(rows) == 1 + int(ordered and published), "unexpected number of claims")
    row = rows[0]
    transfer, publication, raw, digest, size, stage, confirmed = row
    expected = ("PUBLISHED", 1) if published else ("PLANNED", 0)
    check((stage, confirmed) == expected, "wrong publication state")
    spool = state/"spool"/(transfer.hex()+".bin")
    with spool.open("rb") as f:
        check(spool.stat().st_size == int.from_bytes(size, "big") == SIZE
              and hashlib.file_digest(f, "sha256").digest() == digest, "snapshot changed")
    return dict(transfer=transfer.hex(), publication=publication.hex(), plan=json.loads(raw),
                plan_sha256=hashlib.sha256(raw).hexdigest(), sha256=digest.hex())


def followup(state):
    with closing(sqlite3.connect((state/"journal.sqlite").as_uri()+"?mode=ro", uri=True)) as db:
        row, = db.execute("""SELECT t.id, p.id, p.plan, t.digest, t.stage, p.confirmed
                             FROM transfers t JOIN publications p ON t.id=p.transfer
                             ORDER BY t.rowid LIMIT 1 OFFSET 1""")
    transfer, publication, raw, digest, stage, confirmed = row
    check((stage, confirmed) == ("PUBLISHED", 1) and digest == hashlib.sha256(FOLLOWUP).digest(),
          "second transfer is not confirmed or content changed")
    return dict(transfer=transfer.hex(), publication=publication.hex(), plan=json.loads(raw))


def worker(route, ordered):
    from run import configure
    root = Path("/trial")
    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(re.fullmatch("sender[0-9a-f]{16}", route) and lab["bootstrap"] == "kafka:9094"
          and re.fullmatch(r"franzfer-lab-smokec", lab["bucket"])
          and socket.gethostbyname("kafka") == "127.0.0.1", "expected local relay")
    lab["route"] = route
    cmd, env, exchange = configure(lab, root, "gateway", "B", ROLES, False, tuning=SETTINGS)
    cmd[0] = str(root/"franzfer")
    shutil.copy2(BINARY, cmd[0])
    env["FRANZFER__PRODUCER__LINGER_MS"] = str(LINGER_MS)
    state = root/"gateway/state"
    with Proxy(lab["bucket"]+"-kafka") as proxy:
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        try:
            subprocess.run(cmd+["init"], env=env, check=True, timeout=60)
            tmp = root/NAME
            with tmp.open("xb") as f:
                for i in range(PARTS):
                    f.write(block(i))
            tmp.rename(exchange/NAME)
            notify(SIGNALS, "ready", dict(binary_sha256=hashlib.sha256(Path(cmd[0]).read_bytes()).hexdigest()))
            wait_for(lambda: (SIGNALS/"start").exists(), "start")
            lost_end = json.loads((SIGNALS/"start").read_text())["lost_end_ack"]
            if lost_end:
                # The host observes Kafka independently. Keep the TLS tunnel opaque.
                lock = threading.Lock()
                def gate():
                    with lock:
                        if proxy.held.is_set():
                            return True
                        (SIGNALS/"answer").unlink(missing_ok=True)
                        notify(SIGNALS, "ask", {})
                        wait_for((SIGNALS/"answer").exists, "broker watermark", 15)
                        if json.loads((SIGNALS/"answer").read_text()) == PARTS + 2:
                            proxy.held.set()
                            return True
                        return False
                proxy.drop_reply = gate
            child = subprocess.Popen(cmd+["run"], env=env)
            try:
                if lost_end:
                    wait_for(proxy.held.is_set, "End response", process=child)
                else:
                    wait_for(lambda: (SIGNALS/"cut").exists(), "partial publication", process=child)
                links = proxy.cut()
                if ordered:
                    (root/NEXT).write_bytes(FOLLOWUP)
                    (root/NEXT).rename(exchange/NEXT)
                wait_for(lambda: proxy.rejected > 0, "offline reconnect", 15, child)
                child.kill()
                check(child.wait(timeout=10) == -signal.SIGKILL, "gateway did not exit via SIGKILL")
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=10)
            original = snapshot(state, False)
            if ordered:
                check((exchange/NEXT).read_bytes() == FOLLOWUP, "second file captured while offline")
            check(not (exchange/NAME).exists(), "unexpected second input")
            notify(SIGNALS, "stopped", dict(identity=original, signal="SIGKILL", cut_links=links,
                                             rejected=proxy.rejected, stage="PLANNED", confirmed=0))
            wait_for(lambda: (SIGNALS/"restart").exists(), "independent prefix verification")
            proxy.drop_reply = None
            proxy.restore()
            subprocess.run(cmd+["run", "--once"], env=env, check=True, timeout=90)
            check(snapshot(state, True, ordered) == original, "plan or snapshot changed on restart")
            done = dict(stage="PUBLISHED", confirmed=1, unchanged_snapshot_and_plan=True)
            if ordered:
                done["later"] = followup(state)
                check(not (exchange/NEXT).exists(), "second file not claimed")
            notify(SIGNALS, "done", done)
        finally:
            proxy.shutdown()


def expected(route, identity, later=False):
    """Rebuild the exact KFTP/1 bytes independently from the fixture and persisted IDs."""
    plan = identity["plan"]
    check(plan == dict(created=plan["created"], partition=0, object=False, chunk=CHUNK)
          and plan["created"] > 0, "unexpected publication plan")
    header = (field(1, 1) + field(3, route.encode()) + field(4, 1) + field(5, b"gateway")
              + field(6, bytes.fromhex(identity["transfer"]))
              + field(7, bytes.fromhex(identity["publication"])) + field(9, plan["created"]))
    if later:
        manifest = field(1, NEXT.encode()) + field(2, len(FOLLOWUP)) + field(3, hashlib.sha256(FOLLOWUP).digest())
        yield header + field(10, field(1, manifest) + field(2, FOLLOWUP))
        return
    digest = bytes.fromhex(identity["sha256"])
    manifest = field(1, NAME.encode()) + field(2, SIZE) + field(3, digest)
    yield header + field(11, field(1, manifest) + field(2, CHUNK) + field(3, PARTS))
    sha = hashlib.sha256()
    for i in range(PARTS):
        data = block(i)
        sha.update(data)
        yield header + field(12, field(1, i) + field(2, data))
    check(sha.digest() == digest, "fixture digest mismatch")
    yield header + field(13, field(1, PARTS) + field(2, digest))


def main(lost_end=False, ordered=False):
    import matched
    from provision import Consumer, TopicPartition, kafka, provision_route
    lab = json.loads((matched.LAB/"profile.json").read_text())
    check(lab["run_id"] == "smokec" and lab["partitions"] == 1
          and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]), "expected smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    route = "sender"+secrets.token_hex(8)
    topic = lab["topic"] = f"franzfer.v1.data.{route}"
    for role, ident in lab["roles"].items():
        ident["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                          else f"franzfer.v1.{route}.{role}")
    provision_route(lab, json.loads((matched.LAB/"admin/root.json").read_text()), route)
    archive = lab["roles"]["archive"]
    reader = Consumer({**kafka(lab, archive), "group.id": archive["group"],
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "allow.auto.create.topics": False})
    result = dict(route=route, topic=topic, size=SIZE, parts=PARTS, settings=SETTINGS,
                  linger_ms=LINGER_MS)

    def high():
        lo, hi = reader.get_watermark_offsets(TopicPartition(topic, 0), timeout=10, cached=False)
        check(lo == 0, "truncated topic")
        return hi

    def verify(start, count):
        identity = result["stopped"]["identity"]
        wire = expected(route, identity)
        for offset in range(start, start+count):
            msg = reader.poll(10)
            check(msg is not None, f"timeout at {offset}")
            check(not msg.error(), f"read failed at {offset}: {msg.error()}")
            check((msg.topic(), msg.partition(), msg.offset()) == (topic, 0, offset),
                  f"wrong position {msg.topic()} [{msg.partition()}] @{msg.offset()}, expected {offset}")
            check(msg.key() == bytes.fromhex(identity["transfer"]), f"unexpected key at {offset}")
            value = next(wire)
            if msg.value() != value:
                pos = next((i for i, (x, y) in enumerate(zip(msg.value(), value)) if x != y),
                           min(len(value), len(msg.value())))
                raise RuntimeError(f"record {offset} byte {pos}: got {msg.value()[pos:pos+12].hex()}, "
                                   f"expected {value[pos:pos+12].hex()}")
        if ordered and start:
            later = result["done"]["later"]
            msg = reader.poll(10)
            check(msg is not None and not msg.error() and msg.offset() == start+count
                  and msg.key() == bytes.fromhex(later["transfer"])
                  and msg.value() == next(expected(route, later, True)), "out-of-order followup")
            result["order"] = dict(end_offset=start+count-1, later_inline_offset=msg.offset())
            count += 1
        check(high() == start+count, "unexpected extra records")

    with tempfile.TemporaryDirectory(dir=matched.ROOT/".local") as tmp:
        folder = Path(tmp)
        mounts = ["-v", "/trial", "-w", "/work", "-v", "franzfer-build:/build:ro", "-v", f"{folder}:/signals"]
        for path in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
            mounts += ["-v", f"{matched.ROOT/path}:/work/{path}:ro"]

        def healthy():
            if (folder/"failure").exists():
                raise RuntimeError((folder/"failure").read_text())
            return True

        def stage(name):
            wait_for(lambda: healthy() and (folder/name).exists(), name, 100)
            result[name] = json.loads((folder/name).read_text())

        cid = None
        try:
            cid = matched.docker("run", "-d", "--network", network, "--add-host", "kafka:127.0.0.1",
                                 *matched.quota(2, 1536), *mounts, IMAGE, "python3", "-B",
                                 "benchmarks/runner/sender_restart.py", "--worker", route, *(["--ordered"] if ordered else []))
            stage("ready")
            check(high() == 0, "expected fresh topic")
            notify(folder, "start", {"lost_end_ack": lost_end})
            if lost_end:
                def respond():
                    healthy()
                    if not (folder/"ask").exists():
                        return False
                    (folder/"ask").unlink()
                    offset = high()
                    notify(folder, "answer", offset)
                    return offset == PARTS + 2
                wait_for(respond, "complete publication before acknowledgement")
            else:
                wait_for(lambda: healthy() and high() >= 2, "Begin and first Chunk")
                notify(folder, "cut", {})
            stage("stopped")
            prefix = high()
            if lost_end:
                check(prefix == PARTS + 2, "expected full publication")
            else:
                check(2 <= prefix <= PARTS, "interrupt missed the incomplete multipart window")
            reader.assign([TopicPartition(topic, 0, 0)])
            verify(0, prefix)
            result["before_restart"] = dict(high=prefix, begin=1, chunks=prefix-1-int(lost_end),
                                             end=int(lost_end), lost_end_ack=lost_end)
            notify(folder, "restart", {})
            stage("done")
            verify(prefix, PARTS+2)
            result["after_restart"] = dict(high=prefix+PARTS+2+int(ordered), begin=1, chunks=PARTS, end=1,
                                           verified_wire_bytes=True)
        except Exception:
            if cid:
                subprocess.run(["docker", "logs", "--tail", "30", cid], stdout=sys.stderr, timeout=10)
            raise
        finally:
            reader.close()
            if cid:
                matched.docker("rm", "-fv", cid)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    ordered = "--ordered" in sys.argv
    if ordered:
        sys.argv.remove("--ordered")
        SETTINGS.update(capture_workers=1, capture_batch_files=1)
    if len(sys.argv) == 3 and sys.argv[1] == "--worker":
        try:
            worker(sys.argv[2], ordered)
        except Exception as error:
            notify(SIGNALS, "failure", {"worker_error": str(error)})
            raise
    elif sys.argv[1:] in ([], ["--lost-end-ack"]):
        main(bool(sys.argv[1:]), ordered)
    else:
        raise SystemExit(__doc__)
