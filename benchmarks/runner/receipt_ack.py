"""Helpers for offset_restart.py --lost-receipt-ack --move (R4.9)."""
import hashlib
import subprocess
import threading


def drop_after_append(output):
    """Worker: ask the host before forwarding each post-handoff broker reply."""
    lock = threading.Lock()
    appended = False

    def drop():
        nonlocal appended
        if not output.exists():
            return False
        with lock:
            if not appended:
                # The host queries a separate mTLS listener. Producer setup
                # replies (metadata, PID) must pass until the first append.
                print("receipt-watermark?", flush=True)
                appended = input().strip() == "yes"
            return appended

    return drop


def outbox(db):
    rows = db.execute("SELECT event,seq,stage,publication,observed FROM outbox ORDER BY seq")
    return [dict(event_id=event.hex(), seq=int.from_bytes(seq, "big"), stage=stage,
                 publication=publication.hex(), observed_ms=int.from_bytes(observed, "big"))
            for event, seq, stage, publication, observed in rows]


def interrupt(command, reader, partition):
    """Host: gate replies synchronously over docker run -i, without timing sleeps."""
    with subprocess.Popen(command, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        while (line := proc.stdout.readline()) == "receipt-watermark?\n":
            _, high = reader.get_watermark_offsets(partition, timeout=10, cached=False)
            proc.stdin.write("yes\n" if high else "no\n")
            proc.stdin.flush()
        proc.wait(timeout=15)
        if proc.returncode:
            raise subprocess.CalledProcessError(proc.returncode, command)
        return line


def verify_pair(reader, partition, route, transfer, events, start):
    """Check exact KFTP/1 bytes against SQLite at each original and replay offset."""
    from offset_restart import field, payload
    from provision import TopicPartition

    bounds = reader.get_watermark_offsets(partition, timeout=10, cached=False)
    if bounds != (0, start + 2):
        raise RuntimeError(f"unexpected receipt watermarks {bounds} after offset {start}")
    if ([(e["seq"], e["stage"]) for e in events] != [(1, "READY"), (2, "DELIVERED")]
            or len({e["event_id"] for e in events}) != 2):
        raise RuntimeError(f"unexpected outbox identity: {events}")
    reader.assign([TopicPartition(partition.topic, 0, start)])
    digest = hashlib.sha256(payload()).digest()
    result = []
    for offset, event in enumerate(events, start):
        msg = reader.poll(10)
        if msg is None or msg.error():
            raise RuntimeError(f"cannot read receipt at {offset}: {msg and msg.error()}")
        observed = event["observed_ms"]
        header = (field(1, 1) + field(3, route.encode()) + field(4, 1) + field(5, b"gateway")
                  + field(6, transfer) + field(7, bytes.fromhex(event["publication"]))
                  + field(8, b"archive") + field(9, observed))
        receipt = (field(1, bytes.fromhex(event["event_id"])) + field(2, event["seq"])
                   + field(3, {"READY": 1, "DELIVERED": 2}[event["stage"]])
                   + field(4, digest) + field(5, 0) + field(6, observed))
        if (msg.topic() != partition.topic or msg.partition() != 0 or msg.offset() != offset
                or msg.key() != transfer or msg.value() != header + field(15, receipt)):
            raise RuntimeError(f"receipt {offset} does not match outbox event {event}")
        result.append(dict(offset=offset, event_id=event["event_id"], seq=event["seq"],
                           stage=event["stage"], sha256=hashlib.sha256(msg.value()).hexdigest()))
    return result
