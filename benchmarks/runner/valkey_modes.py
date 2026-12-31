"""Isolated Linux probe of synchronous commits vs bounded pipelining, no packages."""
import json
import os
from pathlib import Path
import platform
import signal
import socket
import sqlite3
from statistics import median
import subprocess
import sys
import tempfile
import time

# Two values (state and event) per logical transfer, both keyed by the same id.
ROWS = [(i.to_bytes(8, "big"), bytes([i]) * 256, bytes([i]) * 128) for i in range(128)]
DURABLE = ("sql1", "aof32", "pipe64", "sql32", "aof1", "sql64", "pipe32", "aof64")
VOLATILE = ("ram1", "ram32", "ramPipe32")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def encode(*args):
    return b"*%d\r\n" % len(args) + b"".join(
        b"$%d\r\n" % len(arg) + arg + b"\r\n" for arg in args)


def launch(path, ram):
    sock = path / "valkey.sock"
    server = subprocess.Popen(
        ["valkey-server", "--port", "0", "--unixsocket", str(sock), "--dir", str(path),
         "--save", "", "--appendonly", "no" if ram else "yes", "--appendfsync", "always",
         "--auto-aof-rewrite-percentage", "0"], stdout=subprocess.DEVNULL)
    try:
        until = time.monotonic() + 10
        while server.poll() is None and time.monotonic() < until:
            client = socket.socket(socket.AF_UNIX)
            client.settimeout(30)
            try:
                client.connect(str(sock))
                client.sendall(encode(b"PING"))
                with client.makefile("rb") as reader:
                    reply = reader.readline()
                if reply.startswith(b"-LOADING"):
                    client.close()
                    time.sleep(0.01)
                    continue
                require(reply == b"+PONG\r\n", f"bad PING reply {reply!r}")
                return server, client
            except (FileNotFoundError, ConnectionRefusedError):
                client.close()
                time.sleep(0.01)
        raise RuntimeError("Valkey startup failed")
    except BaseException:
        server.kill()
        server.wait()
        raise


def kill(proc):
    proc.kill()
    require(proc.wait(timeout=10) == -signal.SIGKILL, "unexpected process exit")


def pairs(rows):
    return [(prefix + key, value) for key, state, event in rows
            for prefix, value in ((b"s", state), (b"e", event))]


def insert(rows):
    return encode(b"MSETNX", *(v for row in pairs(rows) for v in row))


def valkey(path, groups, ram, pipeline):
    batches = [(b"".join(insert([row]) for row in g), len(g)) if pipeline else
               (insert(g), 1) for g in groups]
    expected = pairs(ROWS)
    proc, sock = launch(path, ram)
    try:
        with sock, sock.makefile("rb") as reader:
            start = time.monotonic_ns()
            for payload, n in batches:
                sock.sendall(payload)
                require(reader.read(4 * n) == b":1\r\n" * n, "MSETNX rejected")
            elapsed = time.monotonic_ns() - start
            if ram:
                verify(sock, reader, expected)
    finally:
        kill(proc)
    proc, sock = launch(path, ram)
    try:
        with sock, sock.makefile("rb") as reader:
            sock.sendall(encode(b"DBSIZE"))
            count = 0 if ram else len(expected)
            require(reader.readline() == b":%d\r\n" % count, "incorrect recovered key count")
            if not ram:
                verify(sock, reader, expected)
    finally:
        kill(proc)
    return elapsed, count


def verify(sock, reader, expected):
    sock.sendall(encode(b"MGET", *(k for k, _ in expected)))
    require(reader.readline() == b"*%d\r\n" % len(expected), "MGET failed")
    for _, value in expected:
        require(reader.readline() == b"$%d\r\n" % len(value) and
                reader.read(len(value) + 2) == value + b"\r\n", "invalid value")


def sqlite_worker(path, groups):
    db = sqlite3.connect(path)
    require(db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal", "no WAL")
    db.execute("PRAGMA synchronous=FULL")
    require(db.execute("PRAGMA synchronous").fetchone() == (2,), "not FULL")
    for table in ("state", "event"):
        db.execute(f"CREATE TABLE {table}(k BLOB PRIMARY KEY,v BLOB NOT NULL) WITHOUT ROWID")
    start = time.monotonic_ns()
    for group in groups:
        with db:
            db.executemany("INSERT INTO state VALUES(?, ?)", ((k, s) for k, s, _ in group))
            db.executemany("INSERT INTO event VALUES(?, ?)", ((k, e) for k, _, e in group))
    print(time.monotonic_ns() - start, flush=True)
    signal.pause()  # Keep the connection open until SIGKILL.


def sqlite(path, width):
    db_path = path / "probe.db"
    with subprocess.Popen([sys.executable, "-B", __file__, "worker", str(db_path), str(width)],
                          stdout=subprocess.PIPE) as proc:
        try:
            elapsed = int(proc.stdout.readline())
        finally:
            kill(proc)
    db = sqlite3.connect(db_path)
    for i, table in enumerate(("state", "event"), start=1):
        require(db.execute(f"SELECT k,v FROM {table} ORDER BY k").fetchall() ==
                [(row[0], row[i]) for row in ROWS], "invalid SQLite recovery")
    db.close()
    return elapsed, 2 * len(ROWS)


def groups(width):
    return [ROWS[i:i+width] for i in range(0, len(ROWS), width)]


def run():
    manifest = dict(sqlite=sqlite3.sqlite_version, python=platform.python_version(),
                    valkey=subprocess.check_output(["valkey-server", "--version"], text=True).strip(),
                    cpu=Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
                    memory=int(Path("/sys/fs/cgroup/memory.max").read_text()),
                    swap=int(Path("/sys/fs/cgroup/memory.swap.max").read_text()))
    print(json.dumps(manifest), flush=True)
    for r in range(len(DURABLE)):
        order = DURABLE[r:] + DURABLE[:r] + VOLATILE
        for mode in order:
            width = int("".join(c for c in mode if c.isdigit()))
            with tempfile.TemporaryDirectory(dir="/build") as root:
                if mode.startswith("sql"):
                    elapsed, count = sqlite(Path(root), width)
                else:
                    elapsed, count = valkey(Path(root), groups(width), mode.startswith("ram"),
                                            "pipe" in mode.lower())
            print(json.dumps(dict(round=r+1, mode=mode, elapsed_ns=elapsed,
                                  recovered_values=count)), flush=True)


def report(path):
    head, *samples = map(json.loads, path.read_text(encoding="utf-8-sig").splitlines())
    require((head["cpu"], head["memory"], head["swap"]) == ("200000 100000", 1024**3, 0),
            "unexpected cgroup limits")
    expected = [(i + 1, mode) for i in range(len(DURABLE))
                for mode in DURABLE[i:] + DURABLE[:i] + VOLATILE]
    require([(r["round"], r["mode"]) for r in samples] == expected, "incorrect trial order")
    ns = {mode: [] for mode in DURABLE + VOLATILE}
    for r in samples:
        mode = r["mode"]
        count = 0 if mode in VOLATILE else len(ROWS) * 2
        require(r["elapsed_ns"] > 0 and r["recovered_values"] == count, "invalid trial")
        ns[mode].append(r["elapsed_ns"])
    print("# Valkey and SQLite in eight rounds\n")
    print("[Conditions](../valkey-modes.md) · [Measurements](valkey-modes.jsonl)\n")
    print("| Mode | Median, ms | min., ms | Max., ms | Value after stop |")
    print("|---|---:|---:|---:|---:|")
    for mode in ("sql1", "aof1", "sql32", "aof32", "pipe32", "sql64", "aof64", "pipe64",
                 *VOLATILE):
        v = ns[mode]
        print(f"| {mode} | {median(v)/1e6:.3f} | {min(v)/1e6:.3f} | {max(v)/1e6:.3f} | "
              f"{0 if mode in VOLATILE else 2 * len(ROWS)} |")
    print("\nMedian of changes by pairs in one round. Negative values mean "
          "reduction of time. Latest comparisons show the cost of synchronous writing.\n")
    print("| Variant | Control | Change | The variant is faster |")
    print("|---|---|---:|---:|")
    for mode, control in (("aof1", "sql1"), ("aof32", "sql32"), ("pipe32", "sql32"),
                          ("aof64", "sql64"), ("pipe64", "sql64"), ("pipe32", "aof32"),
                          ("pipe32", "aof1"), ("aof32", "aof1"), ("ram32", "aof32"),
                          ("ramPipe32", "pipe32")):
        ratios = [a / b for a, b in zip(ns[mode], ns[control])]
        print(f"| {mode} | {control} | {100*(median(ratios)-1):+.2f}% | "
              f"{sum(x < 1 for x in ratios)}/{len(ratios)} |")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        run()
    elif sys.argv[1] == "worker":
        sqlite_worker(sys.argv[2], groups(int(sys.argv[3])))
    elif sys.argv[1:] == ["--report"]:
        report(Path(__file__).resolve().parents[1] / "evidence" / "valkey-modes.jsonl")
    else:
        raise SystemExit("use --report to recompute the recorded trial")
