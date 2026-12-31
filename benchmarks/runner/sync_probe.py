"""Linux scratch-volume control for the matched Kafka trials. No broker needed."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time


def elapsed_ns(fn, *args):
    start = time.monotonic_ns()
    fn(*args)
    return time.monotonic_ns() - start


def measure(root):
    # Keep one page hot and grow both logs. Avoid autocheckpoint during sampling.
    block = os.urandom(4096)
    payload = os.urandom(1 << 20)
    left, right = root / "in", root / "out"
    left.mkdir()
    right.mkdir()
    with ExitStack() as stack:
        db = stack.enter_context(closing(sqlite3.connect(root / "test.db")))
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
            raise RuntimeError("WAL unavailable")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("CREATE TABLE sample (n INTEGER)")
        db.execute("INSERT INTO sample VALUES (0)")
        db.commit()
        raw = stack.enter_context((root / "log").open("xb", buffering=0))
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=16))
        dirs = [os.open(path, os.O_DIRECTORY) for path in (left, right)]
        for fd in dirs:
            stack.callback(os.close, fd)

        def append():
            if raw.write(block) != len(block):
                raise OSError("short append")
            return elapsed_ns(os.fdatasync, raw.fileno())

        def commit():
            db.execute("UPDATE sample SET n=n+1")
            return elapsed_ns(db.commit)

        def sync_files(files):
            list(pool.map(os.fsync, files))

        samples = []
        for i in range(65):
            row = {}
            # Reverse order each round. The first round warms the pool.
            if i % 2:
                row["append"] = append()
                row["commit"] = commit()
            else:
                row["commit"] = commit()
                row["append"] = append()
            with ExitStack() as batch:
                files = [batch.enter_context((left / str(n)).open("wb")) for n in range(16)]
                for f in files:
                    f.write(payload)
                    f.flush()
                handles = [f.fileno() for f in files]
                row["dirty_batch"] = elapsed_ns(sync_files, handles)
                row["clean_batch"] = elapsed_ns(sync_files, handles)
            for f in files:
                os.rename(f.name, right / Path(f.name).name)
            row["target_dir"] = elapsed_ns(os.fsync, dirs[1])
            row["source_dir"] = elapsed_ns(os.fsync, dirs[0])
            if i:
                samples.append(row)
            left, right = right, left
            dirs.reverse()
        return dict(sqlite=sqlite3.sqlite_version, synchronous=db.execute("PRAGMA synchronous").fetchone()[0],
                    page_size=db.execute("PRAGMA page_size").fetchone()[0], samples_ns=samples)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir="/trial") as folder:
        result = measure(Path(folder))
        result["filesystem"] = next(line.split(" - ")[1].split()[0] for line in
                                    Path("/proc/self/mountinfo").read_text().splitlines()
                                    if line.split()[4] == "/trial")
        print(json.dumps(result, indent=2))
