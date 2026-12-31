"""On Windows run .local/lab-venv/Scripts/python -B benchmarks/runner/offset_restart.py.

Use the running smokec broker and /build/release/franzfer. A synthetic gateway
withholds the final chunk and End until the real receiver has been SIGKILLed.
Use --interrupt-init with offsets to withhold broker replies after the init intent.
Use --lost-ack --move with SQLite FULL to withhold the normal post-READY commit response.
Use --lost-request --move to block client traffic after READY and verify Kafka stays at 0.
Use --lost-receipt-ack --move to lose receipt ACKs and verify both events are replayed.
Use --retention-gap to expire the first of two publications on a new private topic.
This forces the low watermark via DeleteRecords, without waiting for segment expiry.
Use --partition-growth to grow a fresh data topic after init and check refusal on restart.
Use --quarantine-quota to retry a bad revision twice at quota and once after releasing space.
Use --pickup to take the first of two files before logging can complete.
Combine with --durable for SQLite FULL and KAFKA_BULK, or --profile-g for SQLite FULL and 10 ms backoff.
The host talks to Kafka. The same script inside Docker only manages Franzfer.
"""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import uuid


CHUNK = 512 * 1024
NAME = "restart.enc"
OTHER = "interleaved.enc"
IMAGE = "franzfer-dev:local"
# End with 32 chunks takes the checkpoint-before-output path in Reader::finish.
CHECKPOINT_CHUNKS = 32
RECEIPT_FAULT = "lost-receipt-ack"
CHECKPOINT_FAULTS = ("lost-ack", "lost-request", RECEIPT_FAULT)
TOPIC_FAULTS = {"retention-gap": "gap", "partition-growth": "growth", "quarantine-quota": "quota"}
QUOTA_STEPS = ("quota-first", "quota-retry", "quota-released")


def payload():
    return hashlib.shake_256(b"franzfer-offset-restart-v1").digest(2 * CHUNK)


def varint(n):
    out = bytearray()
    while n >= 128:
        out.append(128 | (n & 127))
        n >>= 7
    out.append(n)
    return bytes(out)


def field(number, value):
    if isinstance(value, int):
        return varint(number << 3) + varint(value)
    return varint((number << 3) | 2) + varint(len(value)) + value


def publication(route, transfer, name=NAME, *, chunks=2):
    """KFTP/1 fixture from protocol/kftp/v1/kftp.proto, including explicit index 0."""
    data = payload() if name == NAME else payload()[::-1]
    digest = hashlib.sha256(data).digest()
    header = (field(1, 1) + field(3, route.encode()) + field(4, 1) + field(5, b"gateway")
              + field(6, transfer) + field(7, uuid.uuid4().bytes) + field(9, time.time_ns() // 10**6))
    manifest = field(1, name.encode()) + field(2, len(data)) + field(3, digest)
    size, tail = divmod(len(data), chunks)
    if not size or tail:
        raise ValueError("fixture needs equal chunks")
    records = [header + field(11, field(1, manifest) + field(2, size) + field(3, chunks))]
    for index in range(chunks):
        part = data[index*size:(index+1)*size]
        records.append(header + field(12, field(1, index) + field(2, part)))
    records.append(header + field(13, field(1, chunks) + field(2, digest)))
    return records


def verify(path, expected):
    if not path.is_file() or path.is_symlink() or path.stat().st_size != len(expected):
        raise RuntimeError(f"unexpected file or size: {path}")
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    if sha != hashlib.sha256(expected).hexdigest():
        raise RuntimeError(f"digest mismatch: {path}")
    return {"size": len(expected), "sha256": sha}


def interrupt(cmd, folder):
    stage = folder / "state/stage"
    process = subprocess.Popen(cmd + ["run"], stdout=sys.stderr)
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError("receiver terminated before first chunk")
            parts = list(stage.glob("*.part"))
            if len(parts) == 1 and parts[0].stat().st_size == CHUNK:
                break
            time.sleep(.025)
        else:
            raise TimeoutError("no partial assembly")
        # Cross the normal idle flush boundary. The last two records do not exist yet.
        time.sleep(1.25)
        first = verify(parts[0], payload()[:CHUNK])
        process.kill()
        if process.wait(timeout=10) != -signal.SIGKILL:
            raise RuntimeError("did not SIGKILL a running receiver")
        verify(parts[0], payload()[:CHUNK])
        if (folder / "exchange" / NAME).exists() or list((folder / "state/inbox").glob("*.bin")):
            raise RuntimeError("partial file handed off")
        return {"signal": "SIGKILL", "stage": first}
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)


def take_before_commit(cmd, folder):
    # A full blocking stdout pipe pins note_delivery before reader.finish.
    # No test hook in the release binary, no modification of Kafka offsets.
    read, write = os.pipe()
    try:
        os.set_blocking(write, False)
        try:
            while True:
                os.write(write, bytes(4096))
        except BlockingIOError:
            pass
        os.set_blocking(write, True)
        process = subprocess.Popen(cmd + ["run"], stdout=write)
        try:
            deadline = time.monotonic() + 60
            first = folder / "exchange" / NAME
            second = folder / "exchange" / OTHER
            while not first.exists():
                if process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("no batch handoff")
                time.sleep(.025)
            first.rename(folder / "taken")
            before = verify(folder / "taken", payload())
            if second.exists():
                verify(second, payload()[::-1])
                second.rename(folder / "taken-second")
            time.sleep(.5)
            process.kill()
            if process.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("did not SIGKILL a running receiver")
            return {"signal": "SIGKILL", "taken_before_crash": before, "second_taken": (folder / "taken-second").exists()}
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
    finally:
        os.close(write)
        os.close(read)


def interrupt_init(args, env, lab, state):
    import socket
    import threading
    from coordinator_recovery import Proxy

    intent = state / "offsets-init.v1"
    if socket.gethostbyname("kafka") != "127.0.0.1" or intent.exists():
        raise RuntimeError("expected fresh state and a private listener")
    with Proxy(lab["bucket"] + "-kafka", hold_after=intent) as proxy:
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        try:
            with subprocess.Popen(args + ["init"], env=env, stdout=sys.stderr) as child:
                try:
                    if not proxy.held.wait(20):
                        raise RuntimeError("no response withheld")
                    # The host independently verifies both commits before resuming.
                    time.sleep(.5)
                finally:
                    child.kill()
                if child.wait(timeout=5) != -signal.SIGKILL:
                    raise RuntimeError("init did not exit via SIGKILL")
        finally:
            proxy.release.set()
            proxy.shutdown()
    if not intent.is_file() or (state / "backend.v1").exists():
        raise RuntimeError("missing init intent or already initialized")
    return {"init": {"intent": True, "marker": False, "held": True, "signal": "SIGKILL"}}


def checkpoint(folder, route, receipts=False):
    uri = (folder/"state/journal.sqlite").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        generation, safe, ack = db.execute(
            "SELECT generation,next_safe,committed FROM positions WHERE topic=? AND partition=0",
            (f"franzfer.v1.data.{route}",)).fetchone()
        snapshot = dict(generation=int.from_bytes(generation, "big"), safe=safe, ack=ack,
                        inbox=[row[0] for row in db.execute("SELECT stage FROM inbox")],
                        outbox=list(db.execute("SELECT stage,ack FROM outbox ORDER BY seq")))
        if receipts:
            import receipt_ack
            snapshot["events"] = receipt_ack.outbox(db)
        return snapshot


def disposable_topic_id(admin, topic, partitions=1):
    from confluent_kafka import TopicCollection, Uuid

    desc = admin.describe_topics(TopicCollection([topic]), request_timeout=15)[topic].result()
    if (desc.name != topic or desc.is_internal or len(desc.partitions) != partitions
            or not desc.topic_id or str(desc.topic_id) == str(Uuid(0, 0))):
        raise RuntimeError(f"expected a disposable topic with a broker ID and {partitions} partition(s)")
    return str(desc.topic_id)


def expect_refusal(cmd, folder, route, fault):
    quota = fault in QUOTA_STEPS
    if quota:
        # Occupy only the disposable route's logical spool quota, never the host disk.
        hold = folder / "state/spool/quota-reservation.tmp"
        if fault == "quota-first":
            with hold.open("xb") as f:
                f.write(payload())
        verify(hold, payload())
        if fault == "quota-released":
            hold.unlink()
        reason = ("unexpected route or sender" if fault == "quota-released"
                  else "spool quota or disk reserve exhausted")
    else:
        reason = ("Kafka retention gap or truncated partition" if fault == "retention-gap"
                  else f"topic franzfer.v1.data.{route}: invalid partition count or ACL")
    before = checkpoint(folder, route)
    # --once skips reconnects. A hung receiver is killed and fails the test.
    run = subprocess.run(cmd + ["run", "--once"], capture_output=True, text=True, timeout=20)
    if run.returncode != 1 or reason not in run.stderr:
        raise RuntimeError(f"expected {fault} refusal: exit={run.returncode} {run.stderr[-500:]}")
    journal = checkpoint(folder, route)
    exchange = [p.name for p in (folder / "exchange").iterdir() if p.name != ".franzfer.lock"]
    # A bad wire record is seen only after assignment, which can advance generation.
    if ((not quota and journal != before) or exchange or journal["safe"] or journal["ack"]
            or journal["inbox"] or journal["outbox"]
            or list((folder / "state/stage").glob("*.part"))
            or list((folder / "state/inbox").glob("*.bin"))):
        raise RuntimeError(f"unexpected progress after {fault}: {exchange} {before} -> {journal}")
    if quota:
        uri = (folder / "state/journal.sqlite").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            journal["incidents"] = list(db.execute("SELECT CAST(context AS TEXT),reason FROM incidents"))
        journal["quarantine"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                 for p in (folder / "state/quarantine").iterdir()}
        if fault != "quota-released":
            verify(hold, payload())
    return {fault.replace("-", "_"): dict(exit=run.returncode, reason=reason, journal=journal, exchange=exchange)}


def interrupt_checkpoint(cmd, folder, route, transfer, fault):
    import socket
    import threading
    from coordinator_recovery import Proxy, wait_for

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    if lab["bootstrap"] != "kafka:9094" or socket.gethostbyname("kafka") != "127.0.0.1":
        raise RuntimeError("expected private receiver listener")
    end = CHECKPOINT_CHUNKS + 2
    # Each TLS read in the selected direction observes the receiver's journal.
    # next_safe is persisted before issuing OffsetCommit. No TLS decoding.
    def after_ready():
        return checkpoint(folder, route)["safe"] == end

    output = folder / "exchange" / NAME
    if fault == RECEIPT_FAULT:
        import receipt_ack
        drop = {"drop_reply": receipt_ack.drop_after_append(output)}
    else:
        drop = {"drop_request": after_ready} if fault == "lost-request" else {"drop_reply": after_ready}
    with Proxy(lab["bucket"] + "-kafka", **drop) as proxy:
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        try:
            with subprocess.Popen(cmd + ["run"], stdout=sys.stderr) as child:
                try:
                    wait_for(proxy.held.is_set, f"{fault} after durable READY", 30, child)
                    # The host must verify the actual broker position before restart.
                    time.sleep(.5)
                finally:
                    child.kill()
                if child.wait(timeout=5) != -signal.SIGKILL:
                    raise RuntimeError("receiver did not exit via SIGKILL")
        finally:
            proxy.shutdown()
    snapshot = checkpoint(folder, route, fault == RECEIPT_FAULT)
    if fault == RECEIPT_FAULT:
        if (snapshot["safe"] != end or snapshot["ack"] != end or snapshot["inbox"] != ["DELIVERED"]
                or snapshot["outbox"] != [("READY", 0), ("DELIVERED", 0)]):
            raise RuntimeError(f"expected unconfirmed outbox after data commit: {snapshot}")
        return {"lost_receipt_ack": dict(signal="SIGKILL", held=True, journal=snapshot,
                                         delivered=verify(output, payload()))}
    if (snapshot["safe"] != end or snapshot["ack"] != 0 or snapshot["inbox"] != ["READY"]
            or snapshot["outbox"] != [("READY", 0)] or (folder/"exchange"/NAME).exists()):
        raise RuntimeError(f"unexpected local checkpoint after {fault}: {snapshot}")
    staged = verify(folder/"state/inbox"/(transfer+".bin"), payload())
    return {fault.replace("-", "_"): dict(signal="SIGKILL", held=True, journal=snapshot, staged=staged)}


def worker(step, route, transfer, settings, scenario):
    pickup = scenario == "pickup"
    durable = "journal_backend" not in json.loads(settings)
    prefix = TOPIC_FAULTS.get(scenario, "restart")
    if not re.fullmatch(prefix + "[0-9a-f]{16}", route) or not re.fullmatch("[0-9a-f]{32}", transfer):
        raise ValueError("invalid test identity")
    root = Path("/trial")
    folder = root / "archive"
    exe = root / "franzfer"
    cmd = [str(exe), "--config", str(folder / "franzfer.toml")]
    output = folder / "exchange" / NAME
    restored = root / "refetched"
    if step in ("retention-gap", "partition-growth") or (scenario == "quarantine-quota" and step in QUOTA_STEPS):
        return expect_refusal(cmd, folder, route, step)
    if step == "resume-init":
        subprocess.run(cmd + ["init"], check=True, stdout=sys.stderr, timeout=60)
        if (folder/"state/offsets-init.v1").exists() or not (folder/"state/backend.v1").is_file():
            raise RuntimeError("init did not complete")
        return {"init_resumed": True}
    if step in ("init", "interrupt-init"):
        from run import configure
        lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
        lab["route"] = route
        shutil.copy2("/build/release/franzfer", exe)
        args, env, _ = configure(lab, root, "archive", "B", ["archive"], False,
                                 tuning=json.loads(settings))
        report = {"binary_sha256": hashlib.sha256(exe.read_bytes()).hexdigest()}
        if step == "interrupt-init":
            report.update(interrupt_init(args, env, lab, folder / "state"))
        else:
            subprocess.run(args + ["init"], check=True, env=env, stdout=sys.stderr, timeout=60)
        return report
    if step == "interrupt":
        if pickup:
            return take_before_commit(cmd, folder)
        result = interrupt(cmd, folder)
        if scenario in CHECKPOINT_FAULTS:
            initial = checkpoint(folder, route)
            if initial["safe"] or initial["ack"] or initial["inbox"] or initial["outbox"]:
                raise RuntimeError(f"partial file crossed a journal boundary: {initial}")
            result["before_ready"] = initial
        return result
    if step in CHECKPOINT_FAULTS:
        return interrupt_checkpoint(cmd, folder, route, transfer, step)
    if step == "restart":
        subprocess.run(cmd + ["run", "--once"], check=True, stdout=sys.stderr, timeout=60)
        if list((folder / "state/stage").glob("*.part")):
            raise RuntimeError("stale partial assembly after restart")
        if scenario in CHECKPOINT_FAULTS:
            snapshot = checkpoint(folder, route, scenario == RECEIPT_FAULT)
            end = CHECKPOINT_CHUNKS + 2
            if (snapshot["safe"] != end or snapshot["ack"] != end or snapshot["inbox"] != ["DELIVERED"]
                    or snapshot["outbox"] != [("READY", 1), ("DELIVERED", 1)]):
                raise RuntimeError(f"recovery incomplete: {snapshot}")
            return {"delivered": verify(output, payload()), "recovered": snapshot}
        if not pickup:
            return {"delivered": verify(output, payload())}
        report = {}
        for label, taken, live, expected in [
            ("first", folder/"taken", output, payload()),
            ("second", folder/"taken-second", folder/"exchange"/OTHER, payload()[::-1]),
        ]:
            if taken.is_file():
                verify(taken, expected)
                if live.exists() == durable:
                    raise RuntimeError(f"unexpected pickup replay for {label}")
            report[label] = dict(taken=taken.is_file(), reappeared=taken.is_file() and live.exists(),
                                 checked=verify(live if live.exists() else taken, expected))
        return report
    if step == "refetch":
        subprocess.run(cmd + ["refetch", "--transfer", transfer, "--directory", str(restored)],
                       check=True, stdout=sys.stderr, timeout=90)
        verify(folder/"taken" if pickup and durable else output, payload())
        return {"refetched": verify(restored / (transfer + ".bin"), payload())}
    raise ValueError("unknown step")


def main(pickup, durable, profile_g, move, fetch_kib=None, cut_init=False, commit_fault=None,
         topic_fault=None):
    import matched
    from provision import Consumer, Producer, TopicPartition, committed, kafka, provision_route

    lab = json.loads((matched.LAB / "profile.json").read_text())
    if (lab["run_id"] != "smokec" or lab["partitions"] != 1
            or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"])):
        raise ValueError("expected local smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    prefix = TOPIC_FAULTS[topic_fault] if topic_fault else "restart"
    route = prefix + secrets.token_hex(8)
    topic = lab["topic"] = f"franzfer.v1.data.{route}"
    replay = f"franzfer.v1.replay.{route}.archive"
    for role, ident in lab["roles"].items():
        ident["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                          else f"franzfer.v1.{route}.{role}")
    root = json.loads((matched.LAB / "admin/root.json").read_text())
    if topic_fault:
        from provision import AdminClient, NewTopic
        # provision_route normally reuses existing topics. Require exclusive creation
        # here and abort even on TOPIC_ALREADY_EXISTS before sending any records.
        admin = AdminClient(kafka(lab, root))
        new = NewTopic(topic, 1, 1, config={"cleanup.policy": "delete", "retention.ms": "86400000"})
        admin.create_topics([new], request_timeout=15)[topic].result()
        topic_id = disposable_topic_id(admin, topic)
    provision_route(lab, root, route, initialize_offsets=durable, receipts=not topic_fault)
    archive = lab["roles"]["archive"]
    reader = Consumer({**kafka(lab, archive), "group.id": archive["group"],
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "allow.auto.create.topics": False})
    producer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                         "enable.idempotence": True, "message.timeout.ms": 20000})
    transfer = uuid.uuid4().bytes
    records = publication(route, transfer, chunks=CHECKPOINT_CHUNKS if commit_fault else 2)
    settings = matched.KAFKA_BULK if durable else matched.backend_settings("offsets")
    if profile_g:
        settings = {"kafka_fetch_backoff_ms": 10}
    if commit_fault:
        settings = dict(profile="standard", journal_backend="sqlite", process_durability=False,
                        kafka_fetch_backoff_ms=10, receive_workers=1)
    if topic_fault:
        settings = dict(profile="standard", journal_backend="sqlite", process_durability=False,
                        receipts=False, move_on_delivery=True)
    if topic_fault == "quarantine-quota":
        settings.update(max_file_bytes=2*CHUNK, spool_quota=2*CHUNK, reserve_free_bytes=64*1024**2)
        header = field(1, 1) + field(3, route.encode())
        if not records[0].startswith(header + field(4, 1)):
            raise RuntimeError("expected revision 1 in the Begin fixture")
        records[0] = header + field(4, 2) + records[0][len(header + field(4, 1)):]
    if move:
        settings = {**settings, "move_on_delivery": True, "kafka_fetch_backoff_ms": 10}
    if fetch_kib is not None:
        settings = {**settings, "kafka_fetch_partition_kib": fetch_kib}
    results = dict(route=route, transfer=transfer.hex(), settings=settings, positions={})

    def positions(label, expected, high, expected_low=0, *, grown=False):
        parts = [TopicPartition(t, 0) for t in (topic, replay)]
        offsets = committed(reader, parts)
        values = {p.topic: p.offset for p in offsets}
        low, actual = reader.get_watermark_offsets(parts[0], timeout=15, cached=False)
        if (any(p.error for p in offsets) or values != {topic: expected, replay: 0}
                or (low, actual) != (expected_low, high)):
            raise RuntimeError(f"{label}: offsets {values}, watermarks {(low, actual)}")
        results["positions"][label] = dict(data=expected, replay=0, low=low, high=actual)
        if grown:
            from confluent_kafka import OFFSET_INVALID
            if disposable_topic_id(admin, topic, partitions=2) != topic_id:
                raise RuntimeError(f"{label}: topic replaced during growth")
            # This observer was already open at init and cached one partition.
            metadata = reader.list_topics(topic, timeout=15).topics[topic]
            if metadata.error or set(metadata.partitions) != {0, 1}:
                raise RuntimeError(f"{label}: observer metadata has not reached two partitions")
            added = TopicPartition(topic, 1)
            pos, = committed(reader, [added])
            bounds = reader.get_watermark_offsets(added, timeout=15, cached=False)
            if pos.error or pos.offset != OFFSET_INVALID or bounds != (0, 0):
                raise RuntimeError(f"{label}: expected an empty uncommitted partition, "
                                   f"offset={pos.offset}, error={pos.error}, watermarks={bounds}")
            results["positions"][label]["partition_1"] = dict(committed=None, low=0, high=0)

    order = [(transfer, value) for value in records]
    if pickup or topic_fault == "retention-gap":
        other = uuid.uuid4().bytes
        results["other_transfer"] = other.hex()
        order += [(other, value) for value in publication(route, other, OTHER)]
    cut = len(order) if pickup else len(order) // 2
    end = len(order)

    def send(start, stop):
        delivered = []
        for key, value in order[start:stop]:
            producer.produce(topic, key=key, value=value, partition=0,
                             on_delivery=lambda err, msg: delivered.append((err, msg.offset())))
        if producer.flush(30) or delivered != [(None, i) for i in range(start, stop)]:
            raise RuntimeError(f"unexpected delivery reports {delivered}")

    receipt_reader = None
    volume = matched.docker("volume", "create")
    try:
        if commit_fault == RECEIPT_FAULT:
            import receipt_ack
            from provision import receipt
            gateway = lab["roles"]["gateway"]
            receipt_reader = Consumer({**kafka(lab, gateway), "group.id": gateway["group"],
                                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                                       "allow.auto.create.topics": False})
            channel = TopicPartition(receipt("archive", route), 0)
            if receipt_reader.get_watermark_offsets(channel, timeout=10, cached=False) != (0, 0):
                raise RuntimeError("expected an empty receipt channel")
        mounts = ["-v", f"{volume}:/trial", "-w", "/work"]
        for path in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
            mounts += ["-v", f"{matched.ROOT/path}:/work/{path}:ro"]

        def step(name):
            build = ["-v", "franzfer-build:/build:ro"] if name in ("init", "interrupt-init") else []
            if name == "interrupt-init" or name in CHECKPOINT_FAULTS:
                build += ["--add-host", "kafka:127.0.0.1"]
            if name == RECEIPT_FAULT:
                build += ["-i"]
            scenario = topic_fault or commit_fault or ("pickup" if pickup else "single")
            command = [
                "docker", "run", "--rm", "--network", network, *matched.quota(2, 1536),
                *mounts, *build, IMAGE, "python3", "-B", "benchmarks/runner/offset_restart.py",
                "--worker", name, route, transfer.hex(), json.dumps(settings), scenario
            ]
            if name == RECEIPT_FAULT:
                raw = receipt_ack.interrupt(command, receipt_reader, channel)
            else:
                raw = subprocess.check_output(command, text=True, timeout=120)
            results.update(json.loads(raw))

        if cut_init:
            step("interrupt-init")
            positions("after_init_kill", 0, 0)
            step("resume-init")
        else:
            step("init")
        positions("initialized", 0, 0)
        if topic_fault == "quarantine-quota":
            send(0, end)
            positions("before_quota", 0, end)
            digest = hashlib.sha256(records[0]).hexdigest()
            results["topic_id"] = topic_id
            results["record_sha256"] = digest
            for attempt in QUOTA_STEPS:
                step(attempt)
                key = attempt.replace("-", "_")
                positions("after_" + key, 0, end)
                journal = results[key]["journal"]
                expected = {digest + ".bin": digest} if attempt == "quota-released" else {}
                if (journal["incidents"] != [[f"{topic}/0/0/{digest}", "wire"]]
                        or journal["quarantine"] != expected):
                    raise RuntimeError(f"incorrect quarantine during {attempt}: {journal}")
            print(json.dumps(results, indent=2))
            return
        if topic_fault in ("retention-gap", "partition-growth"):
            send(0, end)
            grown = topic_fault == "partition-growth"
            positions("before_growth" if grown else "before_trim", 0, end)
            if (not re.fullmatch(r"franzfer\.v1\.data\." + prefix + "[0-9a-f]{16}", topic)
                    or disposable_topic_id(admin, topic) != topic_id):
                raise RuntimeError("refusing to modify an unexpected topic")
            results["topic_id"] = topic_id
            low = 0
            if grown:
                from confluent_kafka.admin import NewPartitions
                admin.create_partitions([NewPartitions(topic, 2)], operation_timeout=10,
                                        request_timeout=15)[topic].result()
                results["partitions"] = dict(configured=1, observed=2)
            else:
                # Leave a complete second transfer readable. Never delete through OFFSET_END.
                if not 0 < cut < end:
                    raise RuntimeError("refusing to trim an unexpected range")
                target = TopicPartition(topic, 0, cut)
                deleted = admin.delete_records([target], operation_timeout=10, request_timeout=15)[target].result()
                if deleted.low_watermark != cut:
                    raise RuntimeError(f"unexpected deletion low watermark {deleted.low_watermark}")
                low = cut
            positions("before_restart", 0, end, low, grown=grown)
            step(topic_fault)
            positions("after_refusal", 0, end, low, grown=grown)
            print(json.dumps(results, indent=2))
            return
        send(0, cut)
        step("interrupt")
        positions("after_kill", 0, cut)
        if cut < end:
            send(cut, end)
        if commit_fault:
            fault_key = commit_fault.replace("-", "_")
            positions(f"before_{fault_key}", 0, end)
            step(commit_fault)
        positions("before_restart", end if commit_fault in ("lost-ack", RECEIPT_FAULT) else 0, end)
        if commit_fault == RECEIPT_FAULT:
            events = results[fault_key]["journal"]["events"]
            results["original"] = receipt_ack.verify_pair(receipt_reader, channel, route, transfer, events, 0)
        step("restart")
        if commit_fault == RECEIPT_FAULT:
            if results["recovered"]["events"] != events:
                raise RuntimeError("recovery changed the receipt identities")
            results["replayed"] = receipt_ack.verify_pair(receipt_reader, channel, route, transfer, events, 2)
        if commit_fault and not (results["before_ready"]["generation"]
                                 < results[fault_key]["journal"]["generation"]
                                 < results["recovered"]["generation"]):
            raise RuntimeError("expected fresh generations on both restarts")
        positions("after_delivery", end, end)
        step("refetch")
        positions("after_refetch", end, end)
    finally:
        if receipt_reader is not None:
            receipt_reader.close()
        reader.close()
        matched.docker("volume", "rm", volume)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    if len(sys.argv) == 7 and sys.argv[1] == "--worker":
        print(json.dumps(worker(*sys.argv[2:])))
    else:
        import argparse
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--pickup", action="store_true")
        parser.add_argument("--move", action="store_true")
        parser.add_argument("--fetch-kib", type=int, choices=range(1, 65537), metavar="N")
        group = parser.add_mutually_exclusive_group()
        group.add_argument("--durable", action="store_true")
        group.add_argument("--profile-g", action="store_true")
        group.add_argument("--interrupt-init", action="store_true")
        for fault in TOPIC_FAULTS:
            group.add_argument("--" + fault, dest="topic_fault", action="store_const", const=fault)
        for fault in CHECKPOINT_FAULTS:
            group.add_argument("--" + fault, dest="commit_fault", action="store_const", const=fault)
        opts = parser.parse_args()
        if opts.topic_fault and opts.pickup:
            parser.error(f"--{opts.topic_fault} cannot be combined with --pickup")
        if opts.commit_fault and (opts.pickup or not opts.move):
            parser.error(f"--{opts.commit_fault} requires --move and cannot be combined with --pickup")
        main(opts.pickup, opts.durable or opts.profile_g or bool(opts.commit_fault or opts.topic_fault),
             opts.profile_g, opts.move, opts.fetch_kib, opts.interrupt_init, opts.commit_fault,
             opts.topic_fault)
