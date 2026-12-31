"""Audit one completed/stopped matched JVM producer by reading each record once."""
import argparse
import base64
import hashlib
import json
import re
import subprocess
import time
from pathlib import Path

from legacy_audit import Consumer, TopicPartition, ROOT, kafka, CHUNK


def audit(folder):
    run = json.loads((folder/"summary.json").read_text())["run"]
    lab = json.loads((ROOT/".local/lab/smokec/profile.json").read_text())
    if (not re.fullmatch(r"bench[0-9a-f]{16}", run) or lab["run_id"] != "smokec"
            or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"])):
        raise ValueError("expected local synthetic benchmark")
    manifest = {f["name"]: f for f in map(json.loads,(folder/"manifest.jsonl").read_text().splitlines())}
    topic = f"legacy.synthetic.{run}.files"
    c = Consumer({**kafka(lab,lab["roles"]["archive"]), "group.id": f"legacy.synthetic.{run}.archive",
                  "queued.max.messages.kbytes":16384, "enable.auto.commit":False,
                  "enable.auto.offset.store":False, "allow.auto.create.topics":False})
    part = TopicPartition(topic,0)
    if set(manifest) != {f"synthetic-{i:06d}.enc" for i in range(3)}:
        raise ValueError("expected three synthetic inputs")
    cache = """
import hashlib, json
from pathlib import Path
results = {}
for path in Path('/build/franzfer-inputs/v1-large-41').glob('synthetic-*.enc'):
    h, parts = hashlib.sha256(), []
    with path.open('rb') as f:
        while chunk := f.read(666531):
            h.update(chunk)
            parts.append(hashlib.sha256(chunk).hexdigest())
    results[path.name] = [h.hexdigest(), parts]
print(json.dumps(results))
"""
    originals = json.loads(subprocess.check_output(["docker","run","--rm","--network","none",
                           "-v","franzfer-build:/build:ro","franzfer-dev:local","python3","-B","-c",cache]))
    if any(originals[name][0] != f["sha256"] for name,f in manifest.items()):
        raise ValueError("cached data differs from trial manifest")
    rows = {name:dict(first=None, last=None, chunks=0, bytes=0, duplicates=[], discontinuities=[],
                      mismatches=[]) for name in manifest}
    seen = {name:set() for name in manifest}
    next_byte = dict.fromkeys(manifest,0)
    try:
        low, high = c.get_watermark_offsets(part,timeout=15)
        if low != 0 or high <= 0:
            raise RuntimeError("empty or expired partition")
        previous = c.committed([part],timeout=15)[0].offset
        c.assign([TopicPartition(topic,0,low)])
        end = time.monotonic()+360
        pos = low
        warmup = 0
        while pos < high:
            if time.monotonic()>end:
                raise TimeoutError("audit timed out")
            msg = c.poll(2)
            if msg is None:
                continue
            if msg.error() or msg.offset()!=pos:
                raise RuntimeError("unexpected record or gap")
            pos += 1
            r = json.loads(msg.value())
            name = r["fileName"]
            if name == "warmup.enc":
                warmup += 1
                continue
            item = rows[name]
            payload = base64.b64decode(r["msgText"],validate=True)
            size = manifest[name]["size"]
            off = int(r["off"])
            if (int(r["total"])!=size or off%CHUNK or not 0<=off<size
                    or len(payload)!=min(CHUNK,size-off) or not payload
                    or hashlib.sha256(payload).hexdigest()!=originals[name][1][off//CHUNK]):
                item["mismatches"].append([msg.offset(),off,len(payload),r["total"]])
            if off != next_byte[name]:
                item["discontinuities"].append([msg.offset(),next_byte[name],off])
            if off in seen[name]:
                item["duplicates"].append([msg.offset(),off])
            seen[name].add(off)
            next_byte[name] = off + len(payload)
            if item["first"] is None:
                item["first"] = msg.offset()
            item.update(last=msg.offset(),chunks=item["chunks"]+1,bytes=item["bytes"]+len(payload))
        after = c.committed([part],timeout=15)[0].offset
        if after!=previous:
            raise RuntimeError("group position changed during audit")
    finally:
        c.close()
    for name,item in rows.items():
        item.update(expected=manifest[name]["sha256"],unique=len(seen[name]),
                    missing=sorted(set(range(0,manifest[name]["size"],CHUNK))-seen[name]))
        item["matches"] = not item["missing"] and not item["mismatches"]
    return dict(run=run,low=low,high=high,warmup=warmup,committed_before=previous,
                committed_after=after,files=rows)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("folder", type=Path)
    print(json.dumps(audit(p.parse_args().folder),indent=2))
