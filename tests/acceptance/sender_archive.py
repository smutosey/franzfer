"""Inject two archive failures while the disposable sidecar is stopped."""
import hashlib
import json
import re
import subprocess
import time

from confluent_kafka import Consumer, TopicPartition


def check_conflict(lab, route, common, data):
    from provision import kafka  # tests/lab added by sidecar.provision

    config = json.loads((lab / "profile.json").read_text())
    topic = TopicPartition(f"franzfer.v1.data.{route}", 0)
    reader = Consumer({**kafka(config, config["roles"]["archive"]),
                       "group.id": f"franzfer.v1.{route}.archive",
                       "enable.auto.commit": False})

    def high():
        return reader.get_watermark_offsets(topic, timeout=10, cached=False)[1]

    def fail():
        result = subprocess.run(
            ["docker", "run", "--rm", *common, "--instance", "send", "run", "--once"],
            text=True, capture_output=True, timeout=60, check=False,
        )
        output = result.stdout + "\n" + result.stderr
        errors = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
        failed = [e for e in errors if e.get("event") == "file_failed"
                  and e["fields"]["operation"] == "sender_archived"]
        assert result.returncode == 1 and len(failed) == 1, output[-1500:]
        ident = failed[0]["transfer_id"]
        assert re.fullmatch("[a-f0-9]{32}", ident)
        return ident

    try:
        positions = [high()]
        data("""
root.joinpath('.franzfer-copy.tmp').mkdir()
Path('/data/exchange/send/recovery.enc').write_bytes(b'recovery')
""")
        transfer = fail()
        positions.append(high())
        data("""
root.joinpath('.franzfer-copy.tmp').rmdir()
target.write_bytes(b'conflict')
""", transfer)
        assert fail() == transfer
        positions.append(high())
        assert len(set(positions)) == 1, positions
        data("""
assert target.read_bytes() == b'conflict'
target.unlink()
""", transfer)
        return {"transfer_id": transfer, "kafka_high_watermarks": positions,
                "conflicting_bytes_preserved": True}
    finally:
        reader.close()


def check_recovery(data, result):
    deadline = time.monotonic() + 60
    while data("""
outputs = [Path('/data/exchange', role, 'recovery.enc') for role in ('recv', 'crypto')]
if all(p.exists() for p in outputs):
    assert target.read_bytes() == b'recovery'
    for p in outputs:
        assert p.read_bytes() == b'recovery'
        p.unlink()
    print('ok')
""", result["transfer_id"]) != "ok":
        if time.monotonic() > deadline:
            raise TimeoutError("missing delivery after fixing the sender archive")
        time.sleep(.2)
    result["verified_recipients"] = ["recv", "crypto"]
    return hashlib.sha256(b"recovery").hexdigest()

