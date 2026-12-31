"""Build the portable timeline from the same raw traces as trace_report.py."""
import gzip
import json

from trace_report import DB, LABEL, ROLES, read_trace


def intervals(spans, start, duration):
    # Union before rounding. Keep the visualization compact, at ms resolution.
    result = []
    for a,b in sorted(spans):
        left = max(0, round((a-start)/1e6))
        right = min(duration, round((b-start)/1e6))
        if left >= right:
            continue
        if result and result[-1] >= left:
            result[-1] = max(right,result[-1])
        else:
            result.extend([left,right])
    return result


TRACKS = (
    {"sender_claim":"Journal claim", "source_sync":"Input sync",
     "capture_dirs":"Directory barriers", "sender_hash":"Source hash",
     "sender_plan":"Publication plan","sender_publish":"Publication",
     "chunk_ack":"↳ Chunk acknowledgments", "buffer_wait":"↳ Buffer wait",
     "sender_published":"Record publication","record_receipts":"Record receipts",
     "position":"Offsets", "commit":"Kafka commit"},
    {"poll":"Wait for Kafka","assembly_write":"Write chunks","assembly_sync":"File sync",
     "assembly_hash":"Assembly hash","directory_sync":"Directory barriers","ready_intent":"Delivery plan",
     "output_hash":"Output hash","delivered":"Record delivery","receipts_out":"Send receipts",
     "position":"Offsets","commit":"Kafka commit"})


def view(result):
    key = result["label"]
    data = json.loads(gzip.decompress((DB / f"{key}.json.gz").read_bytes()))
    start = data["row"]["start_ns"]
    end = round(max(result["elapsed"] or result["observed"],result.get("receipts",0),
                    result.get("published",0))/1e6)
    points = {"good":[],"short":[],"bad":[]}
    for e in map(json.loads, data["events"].splitlines()):
        if e["kind"] in ("valid", "late_fix"):
            k = "good"
        elif e["kind"] == "corrupt":
            k = "short" if e["size"] < data["row"]["size"] else "bad"
        else:
            continue
        points[k].append(round((e["checked_ns"]-start)/1e6))
    tracks = []
    if "tx" in result:
        for i,role in enumerate(ROLES):
            raw = read_trace(data,role,start)
            for phase,title in TRACKS[i].items():
                spans = intervals(raw[phase],start,end)
                if spans:
                    tracks.append([i,title,spans])
    return dict(name=LABEL[result["mode"]]+" · "+key,n=result["n"],points=points,end=end,
                tracks=tracks,ok=result["ok"],elapsed=result["elapsed"],full=result["full"])


if __name__ == "__main__":
    results = [json.loads(s) for s in (DB.parent/"trace.jsonl").read_text().splitlines()]
    packed = json.dumps([view(r) for r in results],ensure_ascii=False,separators=(",",":"))
    target = DB.parents[1]
    template = (target/"runner/trace_view.html").read_text(encoding="utf-8")
    (target/"timeline.html").write_text(template.replace("/*DATA*/[]",packed),encoding="utf-8")
