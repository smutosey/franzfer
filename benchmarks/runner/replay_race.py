"""Race a published file and its directed retry in a late-starting receiver.

.local/lab-venv/Scripts/python.exe -B benchmarks/runner/replay_race.py
The test requires two overlapping assemblies, regardless of which finishes first.
"""
from contextlib import closing, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import sys
import time

from replay_control import BINARY, ROLES, check, verify_offsets, main as provision_and_run

CHUNK = 512 * 1024
CHUNKS = 16
NAME = "package.enc"
SETTINGS = dict(profile="standard", journal_backend="sqlite", process_durability=False,
                chunk_bytes=CHUNK)
# Fit one full chunk per partition per fetch. Both streams are ready at startup.
RECEIVE = dict(move_on_delivery=True, receive_batch_records=1, kafka_fetch_partition_kib=544,
               kafka_prefetch_kib=2048, kafka_fetch_backoff_ms=20)


def worker(route):
    from run import configure

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(lab["bootstrap"] == "kafka:9094" and re.fullmatch("ipc[0-9a-f]{16}", route), "lab")
    lab["route"] = route
    root = Path("/trial")
    commands, children = {}, {}
    payload = hashlib.shake_256(b"franzfer-replay-race").digest(CHUNKS * CHUNK)
    digest = hashlib.sha256(payload).hexdigest()
    result = dict(route=route, binary_sha256=hashlib.sha256(Path(BINARY).read_bytes()).hexdigest(),
                  settings=SETTINGS, receiver=RECEIVE, bytes=len(payload), sha256=digest)

    def call(role, *args):
        cmd, env, _ = commands[role]
        proc = subprocess.run(cmd+list(args), env=env, timeout=40, capture_output=True, text=True)
        check(proc.returncode == 0, f"{role}/{args[0]}: {proc.stderr[-300:]}")
        return json.loads(proc.stdout)

    def start(role):
        cmd, env, _ = commands[role]
        with (root/role/"output").open("xb") as out:
            children[role] = subprocess.Popen(cmd+["run"], env=env, stdout=out)

    def wait(fn, label, interval=.1):
        until = time.monotonic() + 40
        while time.monotonic() < until:
            check(all(p.poll() is None for p in children.values()), "client stopped")
            value = fn()
            if value:
                return value
            time.sleep(interval)
        raise TimeoutError(label)

    def status():
        return {r["recipient"]: r for r in call("gateway", "status")["deliveries"]
                if r["stage"] == "Delivered"}

    def query(role, sql):
        path = root/role/"state/journal.sqlite"
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as db:
            return db.execute(sql).fetchall()

    def pickup(role):
        output = commands[role][2]/NAME
        wait(output.exists, role + " output", .001)
        picked = output.rename(root/role/NAME)
        data = picked.read_bytes()
        check(data == payload, "wrong application bytes")
        return hashlib.sha256(data).hexdigest()

    try:
        for role in (*ROLES, "gateway"):
            tuning = dict(SETTINGS)
            if role in ROLES:
                tuning.update(RECEIVE)
            cmd, env, exchange = configure(lab, root, role, "B", ROLES, False, tuning=tuning)
            cmd[0] = BINARY
            commands[role] = cmd, env, exchange
            subprocess.run(cmd+["init"], env=env, stdout=subprocess.DEVNULL, check=True, timeout=40)

        start("crypto")
        start("gateway")
        (root/NAME).write_bytes(payload)
        (root/NAME).rename(commands["gateway"][2]/NAME)
        result["picked_sha256"] = {"crypto": pickup("crypto")}
        first = result["before"] = wait(status, "original receipt")
        check(set(first) == {"crypto"} and first["crypto"]["seq"] == 2, "unexpected recipient")
        transfer = result["transfer"] = first["crypto"]["transfer"]
        request = result["request"] = secrets.token_hex(16)
        retry = ["retry", "--transfer", transfer, "--request-id", request,
                 "--reason", "overlapping-publications", "--recipient", "archive"]
        for _ in range(2):
            check(call("gateway", *retry) == {"published": True, "request": request}, "retry")

        stage = root/"archive/state/stage"
        output = commands["archive"][2]/NAME

        def overlap():
            check(not output.exists(), "no observed overlap before delivery")
            parts = list(stage.glob("*.part"))
            if len(parts) != 2 or any(p.stat().st_size < CHUNK for p in parts):
                return None
            sizes = [p.stat().st_size for p in parts]
            check(max(sizes) < len(payload), "assembly already complete")
            for path in parts:
                with path.open("rb") as f:
                    check(f.read(CHUNK) == payload[:CHUNK], "unrelated staged bytes")
            check(not output.exists(), "overlap not witnessed before delivery")
            return dict(partial_sizes=sorted(sizes), first_chunk_sha256=hashlib.sha256(payload[:CHUNK]).hexdigest(),
                        output_present=False)

        start("archive")
        result["overlap"] = wait(overlap, "two concurrent assemblies", .001)
        result["picked_sha256"]["archive"] = pickup("archive")
        wait(lambda: not any(stage.iterdir()), "second assembly")

        def both():
            rows = status()
            return set(rows) == set(ROLES) and rows["archive"]["seq"] == final_seq and rows

        inbox, = call("archive", "inspect", "--transfer", transfer)["inbox"]
        final_seq = inbox["seq"]
        check(inbox["stage"] == "DELIVERED" and final_seq in (2, 3), "incomplete handoff")
        result["after"] = wait(both, "both receipts")
        check(result["after"]["crypto"] == first["crypto"], "changed unrelated receipt")
        for role in (*ROLES, "gateway"):
            check(call(role, "drain")["draining"] and children[role].wait(timeout=35) == 0, "drain")

        original, = query("gateway", "SELECT lower(hex(id)), lower(hex(transfer)), confirmed FROM publications")
        replay, = query("gateway", "SELECT lower(hex(id)), lower(hex(transfer)), recipient FROM replays")
        check(original[1:] == (transfer, 1) and replay[1:] == (transfer, "archive")
              and original[0] != replay[0], "publication binding")
        data_id, replay_id = original[0], replay[0]
        result.update(original=data_id, replay=replay_id, recipients={})
        check(inbox["publication"] in (data_id, replay_id), "unknown winning publication")
        result["winner"] = "data" if inbox["publication"] == data_id else "replay"
        for role in ROLES:
            events = query(role, "SELECT lower(hex(publication)), stage, hex(seq), ack FROM outbox ORDER BY seq")
            owner = inbox["publication"] if role == "archive" else data_id
            expected = [(owner, "READY", 1), (owner, "DELIVERED", 2)]
            if role == "archive" and owner == data_id:
                expected.append((replay_id, "DELIVERED", 3))
            check([(p, s, int(n, 16)) for p, s, n, _ in events] == expected
                  and all(ack for _, _, _, ack in events), "receipt sequence or ACK")
            check(query(role, "SELECT lower(hex(transfer)), lower(hex(publication)), stage FROM inbox")
                  == [(transfer, owner, "DELIVERED")], "inbox identity")
            cmd, env, exchange = commands[role]
            with (root/role/"output").open("ab") as out:
                subprocess.run(cmd+["run", "--once"], check=True, env=env, stdout=out, timeout=35)
            log = (root/role/"output").read_text()
            delivered = re.findall(r" info delivered .*? transfer=([0-9a-f]{32}) ", log)
            check(delivered == [transfer] and not any(p.name != ".franzfer.lock" for p in exchange.iterdir()),
                  "unexpected redelivery")
            check(all(not any((root/role/"state"/d).iterdir()) for d in ("stage", "inbox", "quarantine")),
                  "unexpected receiver residue")
            result["recipients"][role] = dict(deliveries=delivered, events=events, outputs_after_reopen=[])
        print(json.dumps(result))
    finally:
        for child in children.values():
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)


def main():
    # Use replay_control's isolated provisioning, mounts and disposable volume.
    with redirect_stdout(io.StringIO()) as output:
        provision_and_run("replay_race.py")
    result = json.loads(output.getvalue())
    verify_offsets(result, CHUNKS+2, "archive")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main() if len(sys.argv) == 1 else worker(sys.argv[1])
