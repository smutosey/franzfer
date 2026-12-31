"""Exercise the local Kafka image on the existing smokec broker. Run with the lab venv."""
import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import uuid

from sidecar import ROOT, docker, provision

sys.path.insert(0, str(ROOT / "tests/lab"))
sys.path.insert(0, str(ROOT / "benchmarks/runner"))
from coordinator_recovery import wait_for
from offset_restart import CHUNK, NAME, payload, publication
from provision import Consumer, Producer, TopicPartition, committed, kafka


def exercise(cleanup, tag, fault=None):
    image = docker("image", "inspect", "-f", "{{.Id}}", tag)
    route = "oci" + secrets.token_hex(8)
    path, network = provision([route])
    lab = json.loads((path / "profile.json").read_text())
    topic = f"franzfer.v1.data.{route}"
    group = f"franzfer.v1.{route}.archive"
    replay = f"franzfer.v1.replay.{route}.archive"
    reader = Consumer({**kafka(lab, lab["roles"]["archive"]), "group.id": group,
                       "enable.auto.commit": False, "allow.auto.create.topics": False})
    cleanup.callback(reader.close)
    producer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                         "enable.idempotence": True, "message.timeout.ms": 20000})
    key = uuid.uuid4().bytes
    records = publication(route, key)
    report = dict(image=tag, index=image, lab="smokec", route=route, transfer=key.hex(),
                  backend="SQLite FULL", move_on_delivery=True, positions={})

    def send(start, end):
        acks = []
        for value in records[start:end]:
            producer.produce(topic, key=key, value=value, partition=0,
                             on_delivery=lambda err, msg: acks.append((err, msg.offset())))
        assert producer.flush(30) == 0 and acks == [(None, i) for i in range(start, end)], acks

    def check(label, expected, high):
        parts = [TopicPartition(t, 0) for t in (topic, replay)]
        offsets = committed(reader, parts)
        values = {p.topic: p.offset for p in offsets}
        assert not any(p.error for p in offsets) and values == {topic: expected, replay: 0}, offsets
        assert reader.get_watermark_offsets(parts[0], timeout=15, cached=False) == (0, high)
        report["positions"][label] = dict(data=expected, replay=0, high=high)

    config = Path(cleanup.enter_context(tempfile.TemporaryDirectory())) / "franzfer.toml"
    template = (ROOT / "deploy/examples/franzfer.toml").read_text()
    config.write_text('recipient="archive"\nmove_on_delivery=true\njournal_backend="sqlite"\nprocess_durability=false\n'
                      + template.replace('"packages"', f'"{route}"').replace("gateway.", "archive.")
                      .replace("gateway_local", "archive_local") + '\n[observability]\nlog_format="json"\n')
    conf = "/etc/franzfer/franzfer.toml"
    mounts = ["-v", f"{config}:{conf}:ro"]
    for cert in ("ca.pem", "archive.pem", "archive.key"):
        mounts += ["-v", f"{path / cert}:/srv/franzfer/certs/{cert}:ro"]
    opts = ["--pull=never", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges"]

    def volume():
        name = docker("volume", "create")
        cleanup.callback(docker, "volume", "rm", name)
        return name + ":/srv/franzfer"

    def probe(vol, cmd):
        return docker("run", "--rm", *opts, "--network", "none", "-v", vol + ":ro",
                      "--entrypoint", "/bin/sh", image, "-ec", "cd /srv/franzfer && " + cmd)

    def start(vol, *args):
        command = ["--config", conf, *args] if args else []
        cid = docker("run", "-d", *opts, "--network", network, "-v", vol, *mounts, image, *command)
        cleanup.callback(docker, "rm", "-f", cid)
        return cid

    def finish(cid, expected=0, delivered=0):
        code = int(docker("wait", cid, timeout=60))
        logs = subprocess.check_output(["docker", "logs", cid], text=True, stderr=subprocess.STDOUT, timeout=10)
        events = [json.loads(line)["event"] for line in logs.splitlines() if line.startswith("{")]
        assert code == expected and events.count("delivered") == delivered, logs
        return events, logs

    original = volume()
    finish(start(original, "init"))
    check("initialized", 0, 0)
    if fault:
        from offset_restart import field
        if fault == "revision":
            prefix = field(1,1) + field(3,route.encode())
            assert records[0].startswith(prefix+field(4,1))
            records[0] = prefix + field(4,2) + records[0][len(prefix+field(4,1)):]
            bad, reason = 0, "wire"
        else:
            # End before chunk 1, then a late chunk. The consumer must stop at End.
            records[2], records[3] = records[3], records[2]
            bad, reason = 2, "processing"
        send(0, 4)
        sha = hashlib.sha256(records[bad]).hexdigest()
        report.update(fault=fault, quarantine=sha, attempts=[])
        for attempt in range(2):
            events, _ = finish(start(original, "run", "--once"), expected=1)
            saved = probe(original, f"test ! -e exchange/{NAME}; sha256sum state/quarantine/*.bin")
            assert saved.split()[::2] == [sha], saved
            check(f"refusal_{attempt+1}", 0, 4)
            # Inspect the closed SQLite database independently, without a service restart.
            query = """import json, sqlite3
db = sqlite3.connect("file:/srv/franzfer/state/journal.sqlite?mode=ro&immutable=1",uri=True)
print(json.dumps(dict(incidents=db.execute("select cast(context as text),reason from incidents").fetchall(),
                      inbox=db.execute("select count(*) from inbox").fetchone()[0],
                      outbox=db.execute("select count(*) from outbox").fetchone()[0])))"""
            probe(original, "test ! -s state/journal.sqlite-wal")
            state = json.loads(docker("run","--rm","--network","none","--read-only","--cap-drop=ALL",
                                      "--user","10001:10001","-v",original+":ro",
                                      "franzfer-dev:local","python3","-B","-c",query))
            assert state == dict(incidents=[[f"{topic}/0/{bad}/{sha}",reason]],inbox=0,outbox=0), state
            report["attempts"].append(dict(events=events, state=state, delivered=0))
        return report
    send(0, 2)
    cid = start(original)
    first = hashlib.sha256(payload()[:CHUNK]).hexdigest()
    wait_for(lambda: docker("exec", cid, "sh", "-c",
                            "sha256sum /srv/franzfer/state/stage/*.part 2>/dev/null || true")
             .split()[:1] == [first], "first chunk", 60)
    docker("stop", "--signal", "SIGTERM", "--time", "30", cid, timeout=40)
    events, _ = finish(cid)
    assert "stopped" in events, events
    partial = probe(original, f"test ! -e exchange/{NAME}; test -s state/journal.sqlite; sha256sum state/stage/*.part")
    assert partial.split()[::2] == [first], partial
    report["interrupted"] = dict(signal="SIGTERM", exit_code=0, events=events,
                                 staged_bytes=CHUNK, staged_sha256=first, published=False)
    check("after_sigterm", 0, 2)
    send(2, 4)
    empty = volume()
    _, failure = finish(start(empty), expected=1)
    assert "No such file or directory" in failure, failure
    probe(empty, f"test ! -e state/journal.sqlite; test ! -e exchange/{NAME}")
    report["fresh_volume"] = dict(exit_code=1, error=failure.strip(), journal=False, published=False)
    check("after_refusal", 0, 4)
    events, _ = finish(start(original, "run", "--once"), delivered=1)
    result = probe(original, f"set -- state/stage/*.part; test ! -e \"$1\"; sha256sum exchange/{NAME}")
    assert result.split()[0] == hashlib.sha256(payload()).hexdigest(), result
    check("after_restart", 4, 4)
    report["original_volume"] = dict(exit_code=0, events=events, staged_files=0,
                                     delivered_bytes=len(payload()), sha256=result.split()[0])
    return report


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Enable assertions for this test")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="Local Kafka-only image tag or digest")
    parser.add_argument("--fault", choices=("revision","early-end"))
    args = parser.parse_args()
    with ExitStack() as cleanup:
        evidence = exercise(cleanup, args.image, args.fault)
    print(json.dumps({"result": "PASS", **evidence}, indent=2))
