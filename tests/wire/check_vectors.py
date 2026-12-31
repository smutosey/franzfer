"""Compile the checked-in schema, apply strict KFTP validation and replay the corpus."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile
import uuid

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.message import DecodeError
from grpc_tools import protoc


HERE = Path(__file__).resolve().parent
PROTO = HERE.parents[1] / "protocol"


def compile_envelope():
    with tempfile.TemporaryDirectory() as work:
        result = Path(work) / "schema.bin"
        rc = protoc.main(["protoc", f"-I{PROTO}", f"--descriptor_set_out={result}",
                          "kftp/v1/kftp.proto"])
        if rc:
            raise RuntimeError(f"protoc exited with {rc}")
        descriptor = descriptor_pb2.FileDescriptorSet.FromString(result.read_bytes())
        pool = descriptor_pool.DescriptorPool()
        pool.Add(descriptor.file[0])
        return message_factory.GetMessageClass(pool.FindMessageTypeByName("kftp.v1.Envelope"))


class Reject(Exception):
    pass


def require(condition, reason="semantic"):
    if not condition:
        raise Reject(reason)


def number(data, pos):
    value = 0
    for shift in range(0, 70, 7):
        require(pos < len(data), "wire")
        byte = data[pos]
        pos += 1
        value |= (byte & 127) << shift
        if byte < 128:
            require(value < 2**64, "wire")
            return value, pos
    raise Reject("wire")


def preflight(data, descriptor):
    pos = 0
    envelope = descriptor.full_name == "kftp.v1.Envelope"
    seen = set()
    body = False
    while pos < len(data):
        tag, pos = number(data, pos)
        index, kind = divmod(tag, 8)
        require(0 < index < 2**29, "wire")
        spec = descriptor.fields_by_number.get(index)
        if envelope and 10 <= index <= 31:
            require(spec is not None and not body, "wire")
            body = True
        if spec is not None:
            require(index not in seen, "wire")
            seen.add(index)
            binary = spec.type in (spec.TYPE_STRING, spec.TYPE_BYTES, spec.TYPE_MESSAGE)
            require(kind == (2 if binary else 0), "wire")
        if kind == 0:
            value, pos = number(data, pos)
            if spec is not None and spec.type != spec.TYPE_UINT64:
                require(value < 2**32, "wire")
        elif kind == 2:
            n, pos = number(data, pos)
            require(n <= len(data) - pos, "wire")
            if spec is not None and spec.message_type is not None:
                preflight(data[pos:pos+n], spec.message_type)
            pos += n
        else:
            require(kind in (1, 5), "wire")
            pos += 8 if kind == 1 else 4
            require(pos <= len(data), "wire")
    require(not envelope or body, "wire")


def valid_id(value):
    return re.fullmatch("[a-z][a-z0-9_-]{0,62}", value) is not None


def validate(msg, topic, key):
    tag = msg.WhichOneof("body")
    b = getattr(msg, tag)
    require(msg.major == 1 and msg.revision and msg.HasField("created_ms"))
    require(valid_id(msg.route) and valid_id(msg.sender))
    require(len(msg.transfer_id) == 16 and uuid.UUID(bytes=msg.transfer_id).version == 4)
    require(len(msg.publication_id) == 16)
    require(msg.transfer_id == key, "context")
    if msg.HasField("target"):
        require(valid_id(msg.target))
        channel = "receipt" if tag == "receipt" else "replay"
        expected = f"franzfer.v1.{channel}.{msg.route}.{msg.target}"
    else:
        require(tag != "receipt", "context")
        expected = f"franzfer.v1.data.{msg.route}"
    require(topic == expected, "context")

    if tag in ("inline", "begin", "claim"):
        require(b.HasField("manifest"))
        m = b.manifest
        require(m.HasField("size") and len(m.sha256) == 32)
        require(0 < len(m.name.encode()) <= 255 and m.name not in (".", ".."))
        require(not any(c in m.name for c in "/\\:\x00"))
        require(len(m.business_id.encode()) <= 128)
    if tag == "inline":
        require(b.HasField("data") and len(b.data) == m.size)
        require(hashlib.sha256(b.data).digest() == m.sha256)
    elif tag == "begin":
        require(m.size and b.chunk_bytes and b.part_count == 1 + (m.size - 1) // b.chunk_bytes)
    elif tag == "chunk":
        require(b.HasField("index") and b.data)
    elif tag == "end":
        require(b.part_count and len(b.sha256) == 32)
    elif tag == "claim":
        require(valid_id(b.profile) and b.object_key)
        require(0 < len(b.version_id.encode()) <= 1024 and b.version_id != "null")
    elif tag == "receipt":
        require(len(b.event_id) == 16 and b.seq and len(b.sha256) == 32)
        require(b.HasField("reason") and b.HasField("observed_ms"))
        require(1 <= b.stage <= 5 and 0 <= b.reason <= 7)
        require((b.stage <= 3) == (b.reason == 0))
    return tag


def check_record(cls, v):
    raw = bytes.fromhex(v["value_hex"])
    result = "ok"
    try:
        require(len(raw) <= 1024 * 1024, "wire")
        preflight(raw, cls.DESCRIPTOR)
        msg = cls.FromString(raw)
        body = validate(msg, v["topic"], bytes.fromhex(v["key_hex"]))
    except DecodeError:
        result = "wire"
    except Reject as err:
        result = str(err)
    if result != v["expected"]:
        raise ValueError(f"{v['id']}: got {result}, expected {v['expected']}")
    if result == "ok":
        msg.DiscardUnknownFields()
        canonical = cls.FromString(bytes.fromhex(v["canonical_hex"]))
        if body != v["body"] or canonical != msg:
            raise ValueError(f"{v['id']}: decoded fields differ")
        return msg


def assemble(records):
    first = records[0]
    begin = first.begin
    parts = {}
    ended = False
    for msg in records:
        if (msg.transfer_id, msg.publication_id) != (first.transfer_id, first.publication_id):
            return "conflict"
        if msg.HasField("begin") and msg.begin != begin:
            return "conflict"
        if msg.HasField("chunk"):
            i, data = msg.chunk.index, msg.chunk.data
            length = min(begin.chunk_bytes, begin.manifest.size - i * begin.chunk_bytes)
            if i >= begin.part_count or len(data) != length or parts.setdefault(i, data) != data:
                return "conflict"
        if msg.HasField("end"):
            if msg.end.part_count != begin.part_count or msg.end.sha256 != begin.manifest.sha256:
                return "conflict"
            ended = True
    if not ended or len(parts) != begin.part_count:
        return "incomplete"
    digest = hashlib.sha256()
    for i in range(begin.part_count):
        digest.update(parts[i])
    return "ready" if digest.digest() == begin.manifest.sha256 else "integrity"


def check(path, rust):
    suite = json.loads(path.read_text(encoding="utf-8"))
    cls = compile_envelope()
    messages = {}
    for item in suite["vectors"]:
        if item["id"] in messages:
            raise ValueError(f"duplicate vector {item['id']}")
        messages[item["id"]] = check_record(cls, item)
        if rust is not None and item["expected"] == "ok":
            serialized = (rust / (item["id"] + ".bin")).read_bytes()
            check_record(cls, dict(item, value_hex=serialized.hex()))
    if not messages:
        raise ValueError("empty corpus")
    for seq in suite["sequences"]:
        if assemble([messages[i] for i in seq["ids"]]) != seq["expected"]:
            raise ValueError(f"assembly mismatch: {seq}")
    count = sum(x is not None for x in messages.values())
    print(f"{len(messages)} vectors ({count} accepted, {len(messages)-count} rejected), "
          f"{len(suite['sequences'])} assembly sequences: PASS")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--suite", type=Path, default=HERE / "vectors.json")
    parser.add_argument("--rust", type=Path, help="directory exported by the Rust golden test")
    args = parser.parse_args()
    check(args.suite, args.rust)
