"""Generate independent fixtures with explicit field tags, without using Protobuf."""
import argparse
import hashlib
import json
from pathlib import Path


KEY = bytes.fromhex("0123456789ab4def8123456789abcdef")
PLAN = bytes.fromhex("1023456789ab4def8123456789abcdef")
EVENT = bytes.fromhex("2023456789ab4def8123456789abcdef")
FILE = b"123456789"
HASH = hashlib.sha256(FILE).digest()
DATA = "franzfer.v1.data.packages"
ACK = "franzfer.v1.receipt.packages.archive"
REPLAY = "franzfer.v1.replay.packages.archive"
OBJECT = "site/packages/source/" + KEY.hex()
OUTPUT = Path(__file__).with_name("vectors.json")


def varint(number):
    assert 0 <= number < 2**64
    result = bytearray()
    while number >= 128:
        result.append((number & 127) | 128)
        number >>= 7
    result.append(number)
    return bytes(result)


def field(tag, value):
    if isinstance(value, int):
        return varint(tag << 3) + varint(value)
    data = value.encode("utf-8") if isinstance(value, str) else value
    return varint((tag << 3) | 2) + varint(len(data)) + data


def manifest(data=FILE, name="пакет.enc", size=None, digest=None, extra=b""):
    length = len(data) if size is None else size
    sha = hashlib.sha256(data).digest() if digest is None else digest
    return field(1, name) + field(2, length) + field(3, sha) + field(4, "B1") + extra


def header(major=1, key=KEY, target=None, sender="source", created=True, plan=PLAN):
    return (field(1, major) + field(3, "packages") + field(4, 1)
            + field(5, sender) + field(6, key) + field(7, plan)
            + (field(8, target) if target is not None else b"")
            + (field(9, 0) if created else b""))


def inline(data=FILE, **kwargs):
    return field(10, field(1, manifest(data, **kwargs)) + field(2, data))


def begin(size=9, count=3, chunk=4):
    return field(11, field(1, manifest(size=size)) + field(2, chunk) + field(3, count))


def chunk(index, data):
    return field(12, field(1, index) + field(2, data))


def claim(version="v7", key=OBJECT, profile="internal"):
    return field(14, field(1, manifest()) + field(2, profile)
                 + field(3, key) + field(4, version))


def receipt(stage=2, reason=0, seq=1, event=EVENT):
    return field(15, field(1, event) + field(2, seq) + field(3, stage) + field(4, HASH)
                 + (field(5, reason) if reason is not None else b"") + field(6, 0))


def samples():
    items = []

    def add(name, value, body=None, *, topic=DATA, key=KEY, error=None, canonical=None):
        items.append(dict(id=name, topic=topic, key_hex=key.hex(), value_hex=value.hex(),
                          expected=error or "ok", body=body,
                          canonical_hex=None if error else (canonical or value).hex()))

    h = header()
    a = header(target="archive")
    end = field(13, field(1, 3) + field(2, HASH))
    add("inline", h + inline(), "inline")
    add("empty", h + inline(b""), "inline")
    add("single", h + inline(b"\x00"), "inline")
    add("utf8_limit", h + inline(name="я" * 127 + "a"), "inline")
    add("begin", h + begin(), "begin")
    add("large_begin", h + begin(2**32 + 1, 8193, 524288), "begin")
    add("chunk0", h + chunk(0, b"1234"), "chunk")
    add("chunk1", h + chunk(1, b"5678"), "chunk")
    add("chunk2", h + chunk(2, b"9"), "chunk")
    add("conflict", h + chunk(0, b"0123"), "chunk")
    add("end", h + end, "end")
    add("claim", h + claim(), "claim")
    add("receipt", a + receipt(), "receipt", topic=ACK)
    add("rejected", a + receipt(4, 1), "receipt", topic=ACK)
    add("uncertain", a + receipt(5, 5), "receipt", topic=ACK)
    add("replay", header(target="archive", plan=EVENT) + inline(), "inline", topic=REPLAY)
    add("reordered", inline() + h, "inline", canonical=h + inline())
    add("explicit_minor", h + field(2, 0) + inline(), "inline", canonical=h + inline())
    minor = field(1, 1) + field(2, 2) + h[len(field(1, 1)):]
    add("future_minor", minor + inline() + field(32, b"hello"), "inline",
        canonical=minor + inline())
    add("nested_extension", h + inline(extra=field(17, 7)), "inline", canonical=h + inline())

    for name, value in {
        "empty_value": b"",
        "truncated": h + inline()[:-1],
        "duplicate_major": h + field(1, 1) + inline(),
        "duplicate_nested": h + inline(extra=field(2, 9)),
        "two_bodies": h + inline() + begin(),
        "duplicate_body": h + inline() + inline(),
        "future_body": h + field(16, b""),
        "future_after_known": h + inline() + field(31, b""),
        "missing_body": h,
        "empty_tag": h + inline() + b"\x00",
        "wrong_wire_type": h + field(10, 4),
        "overflow_u32": h + field(2, 2**32) + inline(),
        "overflow_u64": h + inline() + varint(32 << 3) + b"\x80" * 9 + b"\x02",
    }.items():
        add(name, value, error="wire")

    for name, value in {
        "unsupported_major": header(major=2) + inline(),
        "missing_time": header(created=False) + inline(),
        "invalid_sender": header(sender="source/path") + inline(),
        "missing_index": h + field(12, field(2, b"1234")),
        "empty_chunk": h + chunk(0, b""),
        "empty_version": h + claim(""),
        "null_version": h + claim("null"),
        "oversized_version": h + claim("v" * 1025),
        "wrong_size": h + inline(size=10),
        "wrong_digest_width": h + inline(digest=b"x"),
        "oversized_utf8": h + inline(name="я" * 128),
        "path_name": h + inline(name="../file"),
        "missing_data": h + field(10, field(1, manifest(b""))),
        "missing_size": h + field(10, field(1, field(1, "x") + field(3, HASH)) + field(2, b"")),
        "zero_chunk_size": h + begin(chunk=0),
        "wrong_count": h + begin(count=4),
        "oversized_count": h + begin(size=2**64-1, count=2**32-1, chunk=1),
    }.items():
        add(name, value, error="semantic")

    for name, value in {
        "unknown_stage": receipt(stage=71),
        "unknown_reason": receipt(4, 78),
        "missing_reason": receipt(reason=None),
        "missing_cause": receipt(stage=4),
        "success_with_error": receipt(reason=1),
        "zero_seq": receipt(seq=0),
        "short_event": receipt(event=b"x"),
    }.items():
        add(name, a + value, topic=ACK, error="semantic")

    add("wrong_key", h + inline(), key=PLAN, error="context")
    add("wrong_route", h + inline(), topic="franzfer.v1.data.other", error="context")
    add("missing_target", h + inline(), topic=REPLAY, error="context")
    add("broadcast_target", a + inline(), error="context")
    add("foreign_target", header(target="crypto") + receipt(), topic=ACK, error="context")
    add("receipt_in_data", h + receipt(), error="context")
    add("payload_in_receipts", a + inline(), topic=ACK, error="context")
    invalid_uuid = bytes(16)
    add("bad_uuid", header(key=invalid_uuid) + inline(), key=invalid_uuid, error="semantic")

    sequences = [
        dict(ids=["begin", "chunk0", "chunk1", "chunk2", "end"], expected="ready"),
        dict(ids=["begin", "chunk2", "end"], expected="incomplete"),
        dict(ids=["begin", "end"], expected="incomplete"),
        dict(ids=["begin", "chunk2", "chunk1", "begin", "chunk0", "chunk0", "end"], expected="ready"),
        dict(ids=["begin", "chunk0", "conflict", "end"], expected="conflict"),
        dict(ids=["begin", "conflict", "chunk1", "chunk2", "end"], expected="integrity"),
    ]
    return dict(vectors=items, sequences=sequences)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    output = json.dumps(samples(), indent=2) + "\n"
    if args.check:
        if OUTPUT.read_text(encoding="utf-8") != output:
            raise SystemExit("vectors.json differs from the independent generator")
    else:
        OUTPUT.write_text(output, encoding="utf-8", newline="\n")
