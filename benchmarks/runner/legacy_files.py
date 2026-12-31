"""Compare synthetic files in an archived, read-only legacy benchmark directory."""
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re
import sys


def compare(root, name, size):
    if not re.fullmatch(r"synthetic-[0-9]{6}\.enc", name) or not 1 <= size <= 1048576:
        raise ValueError("invalid legacy sample")
    order = ["gateway/archive", "archive/archive", "archive/exchange"]
    digests = [hashlib.sha256() for _ in order]
    bad = []
    offset = 0
    with ExitStack() as stack:
        streams = [stack.enter_context((root / d / name).open("rb")) for d in order]
        while True:
            data = [stream.read(size) for stream in streams]
            if not any(data):
                break
            if len(set(map(len, data))) != 1:
                raise ValueError("file lengths differ")
            for digest, block in zip(digests, data):
                digest.update(block)
            if len(set(data)) != 1:
                bad.append(dict(off=offset, bytes=len(data[0]),
                                sha256=[hashlib.sha256(b).hexdigest() for b in data],
                                zeros=[b.count(bytes(1)) for b in data]))
            offset += len(data[0])
    return dict(name=name, bytes=offset, order=order,
                sha256=[d.hexdigest() for d in digests], mismatches=bad)


if __name__ == "__main__":
    print(json.dumps(compare(Path("/data"), sys.argv[1], int(sys.argv[2]))))
