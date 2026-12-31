"""Cost of durable local insertions, not a feature-equivalence benchmark."""
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import time


ROWS = [(f"{i:016x}".encode(), bytes([i]) * 256) for i in range(64)]


def frame(*parts):
    return b"*%d\r\n" % len(parts) + b"".join(
        b"$%d\r\n" % len(p) + p + b"\r\n" for p in parts)


def server(path):
    sock = path / "local.sock"
    proc = subprocess.Popen(["valkey-server", "--port", "0", "--unixsocket", str(sock),
                             "--dir", str(path), "--appendonly", "yes", "--appendfsync", "always",
                             "--save", "", "--auto-aof-rewrite-percentage", "0"],
                            stdout=subprocess.DEVNULL)
    client = None
    response = None
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and proc.poll() is None:
            client = socket.socket(socket.AF_UNIX)
            client.settimeout(10)
            try:
                client.connect(str(sock))
                client.sendall(frame(b"PING"))
                response = client.recv(256)
                if response == b"+PONG\r\n":
                    return proc, client
            except (FileNotFoundError, ConnectionRefusedError):
                pass
            client.close()
            time.sleep(0.01)
        raise RuntimeError(f"Valkey unavailable: {proc.poll()}, {response!r}")
    except BaseException:
        if client:
            client.close()
        proc.kill()
        proc.wait()
        raise


def trial(path, mode, width):
    groups = [ROWS[i:i+width] for i in range(0, len(ROWS), width)]
    if mode == "valkey":
        batches = [frame(b"MSETNX", *(v for row in group for v in row)) for group in groups]
        proc, sock = server(path)
        try:
            with sock, sock.makefile("rb") as reader:
                start = time.monotonic_ns()
                for batch in batches:
                    sock.sendall(batch)
                    if reader.readline() != b":1\r\n":
                        raise RuntimeError("unexpected MSETNX result")
                elapsed = time.monotonic_ns() - start
        finally:
            proc.kill()
            proc.wait()
        proc, sock = server(path)
        try:
            with sock, sock.makefile("rb") as reader:
                for key, value in ROWS:
                    sock.sendall(frame(b"GET", key))
                    if reader.readline() != b"$256\r\n" or reader.read(258) != value + b"\r\n":
                        raise RuntimeError("lost Valkey data")
        finally:
            proc.kill()
            proc.wait()
        return elapsed
    if mode == "sqlite":
        db = sqlite3.connect(path / "journal.db")
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
            raise RuntimeError("WAL not enabled")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE entries(k BLOB PRIMARY KEY,v BLOB NOT NULL)")
        start = time.monotonic_ns()
        for group in groups:
            with db:
                db.executemany("INSERT INTO entries VALUES(?,?)", group)
        elapsed = time.monotonic_ns() - start
        db.close()
        db = sqlite3.connect(path / "journal.db")
        if db.execute("SELECT k,v FROM entries ORDER BY k").fetchall() != ROWS:
            raise RuntimeError("lost SQLite data")
        db.close()
        return elapsed
    batches = [b"".join(v for row in group for v in row) for group in groups]
    with (path / "raw").open("xb", buffering=0) as f:
        os.fsync(f.fileno())
        start = time.monotonic_ns()
        for batch in batches:
            if f.write(batch) != len(batch):
                raise RuntimeError("short write")
            os.fsync(f.fileno())
        elapsed = time.monotonic_ns() - start
    if (path / "raw").read_bytes() != b"".join(batches):
        raise RuntimeError("lost file data")
    return elapsed


if __name__ == "__main__":
    modes = [(mode, width) for width in (1, 8) for mode in ("sqlite", "valkey", "raw")]
    results = []
    for r in range(len(modes)):
        for mode, width in modes[r:] + modes[:r]:
            with tempfile.TemporaryDirectory(dir="/build") as tmp:
                elapsed = trial(Path(tmp), mode, width)
                results.append(dict(round=r, mode=mode, batch=width, elapsed_ns=elapsed))
    print(json.dumps(dict(sqlite=sqlite3.sqlite_version, rows=len(ROWS), value_bytes=256,
                          valkey=subprocess.check_output(["valkey-server", "--version"], text=True).strip(),
                          results=results), indent=2))
