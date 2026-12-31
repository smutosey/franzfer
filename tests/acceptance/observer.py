"""Black-box observer for synthetic deliveries. Uses no Franzfer library or journal."""
import hashlib
import json
import time


def digest(path):
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        while block := f.read(1024 * 1024):
            h.update(block)
            size += len(block)
    return size, h.hexdigest()


def write_sample(path, seed, index, size):
    """Write the v1 byte stream, hashing each 64 KiB block before publication."""
    if size < 0:
        raise ValueError("specify nonnegative file sizes in bytes")
    block_size = 65536
    h = hashlib.sha256()
    with path.open("xb") as stream:
        for offset in range(0, size, block_size):
            prefix = f"franzfer-v1/{seed}/{index}/{offset}".encode("ascii")
            data = hashlib.shake_256(prefix).digest(min(size - offset, block_size))
            stream.write(data)
            h.update(data)
    return h.hexdigest()


def corpus(folder, recipients, seed, sizes):
    folder.mkdir()
    rows = []
    with (folder / "manifest.jsonl").open("x", encoding="utf-8") as log:
        for index, size in enumerate(sizes):
            name = f"synthetic-{index:06d}.enc"
            sha = write_sample(folder / name, seed, index, size)
            row = dict(id=index, name=name, size=size, sha256=sha, seed=seed,
                       recipients=list(recipients))
            log.write(json.dumps(row) + "\n")
            rows.append(row)
    return rows


class Observer:
    def __init__(self, rows, outputs):
        self.outputs = outputs
        self.expected = {}
        self.by_name = {}
        for row in rows:
            for role in row["recipients"]:
                key = role, row["name"]
                if key in self.expected:
                    raise ValueError("ambiguous filename for independent observation")
                self.expected[key] = row
                self.by_name.setdefault(row["name"], []).append(key)
        self.present = {}
        self.seen = set()
        self.valid = {}
        self.starts = {}
        self.events = []
        self.max_scan_ns = 0
        self.scan_count = 0

    def publish(self, row, source, exchange):
        name = row["name"]
        start = time.monotonic_ns()
        (source / name).rename(exchange / name)
        self.starts[name] = start
        self.events.append(dict(kind="publish", name=name, at_ns=start,
                                rename_end_ns=time.monotonic_ns()))

    def scan(self, changes=None):
        started = time.monotonic_ns()
        current = {} if changes is None else self.present
        for role, directory in self.outputs.items():
            paths = directory.iterdir() if changes is None else (
                directory / name for name in changes.get(role, ()))
            for path in paths:
                if path.name.startswith("."):
                    continue
                key = role, path.name
                visible = time.monotonic_ns()
                try:
                    stat = path.stat()
                    stamp = stat.st_ino, stat.st_size, stat.st_mtime_ns
                    previous = self.present.get(key)
                    current[key] = stamp
                    if previous == stamp:
                        continue
                    size, sha = digest(path)
                except OSError:
                    self.events.append(dict(kind="read_error", at_ns=visible,
                                            recipient=role, name=path.name))
                    current.pop(key, None)
                    continue
                end = time.monotonic_ns()
                row = self.expected.get(key)
                if row is None or path.name not in self.starts:
                    kind = "unexpected"
                elif key in self.valid:
                    kind = "duplicate"
                elif (size, sha) != (row["size"], row["sha256"]):
                    kind = "corrupt"
                else:
                    kind = "late_fix" if key in self.seen else "valid"
                    self.valid[key] = end
                self.events.append(dict(kind=kind, at_ns=visible, checked_ns=end,
                                        recipient=role, name=path.name, size=size, sha256=sha))
                self.seen.add(key)
        self.present = current
        self.max_scan_ns = max(self.max_scan_ns, time.monotonic_ns() - started)
        self.scan_count += 1

    def summary(self):
        missing = sorted(self.expected.keys() - self.valid.keys())
        failures = [e["kind"] for e in self.events if e["kind"] not in ("publish", "valid")]
        complete = []
        for name, start in self.starts.items():
            keys = self.by_name.get(name, ())
            if keys and all(k in self.valid for k in keys):
                complete.append((name, max(self.valid[k] for k in keys) - start))
        return dict(ok=not missing and not failures, missing=missing, failures=failures,
                    deliveries=len(self.valid), files=len(complete),
                    verified_bytes=sum(self.expected[k]["size"] for k in self.valid),
                    latency_ns=dict(complete), max_scan_ns=self.max_scan_ns, scans=self.scan_count)
