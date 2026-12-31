"""Read a synthetic one-partition legacy lab topic without committing offsets."""
import argparse
import base64
import subprocess
import hashlib
import json
from pathlib import Path
import re
import sys
import time

from confluent_kafka import Consumer, TopicPartition

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/lab"))
from provision import kafka

CHUNK = 666531


def inspect(run, sample):
    if not re.fullmatch(r"legacya-[0-9a-f]{12}", run):
        raise ValueError("invalid legacy run")
    name = f"synthetic-{sample:06d}.enc"
    lab = json.loads((ROOT / ".local/lab/legacya/profile.json").read_text())
    if lab["run_id"] != "legacya" or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]):
        raise ValueError("expected local legacya")
    topic = f"legacy.synthetic.{run}.files"
    consumer = Consumer({**kafka(lab, lab["roles"]["archive"]),
                         "group.id": f"legacy.synthetic.{run}.archive",
                         "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "allow.auto.create.topics": False})
    chunks = {}
    seen = set()
    duplicates = []
    digest = hashlib.sha256()
    ordered = True
    limit = 1 << 30
    next_byte = 0
    count = 0
    try:
        p = TopicPartition(topic, 0)
        low, high = consumer.get_watermark_offsets(p, timeout=15)
        if low != 0 or high <= 0:
            raise RuntimeError("empty or expired lab partition")
        previous = consumer.committed([p], timeout=15)[0].offset
        consumer.assign([TopicPartition(topic, 0, low)])
        end = time.monotonic() + 300
        last = low - 1
        while last + 1 < high:
            if time.monotonic() >= end:
                raise TimeoutError("audit timed out")
            msg = consumer.poll(2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error().name())
            last = msg.offset()
            count += 1
            row = json.loads(msg.value())
            if row["fileName"] != name:
                continue
            offset = int(row["off"])
            payload = base64.b64decode(row["msgText"], validate=True)
            if row["total"] != limit or not 0 <= offset < limit or offset % CHUNK or len(payload) != min(CHUNK,limit-offset):
                raise ValueError("invalid 1 GiB chunk")
            if offset in seen:
                duplicates.append(offset)
            seen.add(offset)
            ordered &= offset == next_byte
            if ordered:
                digest.update(payload)
            next_byte = offset + len(payload)
            chunks[offset] = dict(record=last, sha256=hashlib.sha256(payload).hexdigest(),
                                  zeros=payload.count(bytes(1)))
        after = consumer.committed([p], timeout=15)[0].offset
    finally:
        consumer.close()
    missing = sorted(set(range(0, limit, CHUNK)) - seen)
    return dict(run=run, sample=name, low=low, high=high, read=count, committed_before=previous,
                committed_after=after, unique_chunks=len(seen), missing=missing, duplicates=duplicates,
                ordered=ordered, sha256=digest.hexdigest() if ordered and not missing else None,
                chunks=chunks)


def compare_files(kafka_result):
    run = kafka_result["run"]
    name = kafka_result["sample"]
    files = json.loads(subprocess.check_output([
        "docker", "run", "--rm", "--network", "none",
        "--mount", f"type=volume,src=franzfer-build,dst=/data,volume-subpath=benchmarks/{run},readonly",
        "-v", f"{ROOT}/benchmarks/runner:/scripts:ro",
        "franzfer-dev:local", "python3", "-B", "/scripts/legacy_files.py", name, str(CHUNK)]))
    chunks = kafka_result.pop("chunks")
    for item in files["mismatches"]:
        msg = chunks.get(str(item["off"]))
        if msg is not None:
            item["record"] = msg["record"]
            if msg["sha256"] != item["sha256"][0]:
                item["broker_sha256"] = msg["sha256"]
    return dict(kafka=kafka_result, files=files)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run")
    parser.add_argument("--sample", type=int, default=0, choices=range(3))
    parser.add_argument("--compare-files", action="store_true")
    args = parser.parse_args()
    result = inspect(args.run, args.sample)
    print(json.dumps(compare_files(result) if args.compare_files else result, indent=2))
