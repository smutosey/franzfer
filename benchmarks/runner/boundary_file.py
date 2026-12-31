"""R4.11, Kafka-only, two independent groups, 4 GiB plus one byte. Opt in with --load."""
from contextlib import redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

from replay_control import BINARY, ROLES, check, verify_offsets, main as provision_and_run

SIZE = (4 << 30) + 1
CHUNK = 512 << 10
NAME = "boundary.enc"


def worker(route):
    from run import configure, process_usage
    root = Path("/trial")
    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(lab["bootstrap"] == "kafka:9094" and re.fullmatch("ipc[0-9a-f]{16}", route), "lab")
    lab["route"] = route
    free = shutil.disk_usage(root).free
    check(free > (40 << 30) + SIZE * 4, "low space in Docker")
    settings = dict(profile="standard", journal_backend="sqlite", process_durability=False,
                    chunk_bytes=CHUNK, kafka_fetch_backoff_ms=10)
    result = dict(route=route, size=SIZE, settings=settings, free_before=free, recipients={},
                  binary_sha256=hashlib.sha256(Path(BINARY).read_bytes()).hexdigest())
    commands, children = {}, {}
    tmp = root / NAME
    digest = hashlib.sha256()
    with tmp.open("xb") as f:
        for index in range(SIZE >> 20):
            block = hashlib.shake_256(b"boundary"+index.to_bytes(4,"big")).digest(1 << 20)
            f.write(block)
            digest.update(block)
        f.write(b"!")
        digest.update(b"!")
    result["sha256"] = digest.hexdigest()
    try:
        for role in (*ROLES, "gateway"):
            tuning = dict(settings)
            if role in ROLES:
                tuning.update(move_on_delivery=True, kafka_fetch_partition_kib=4160)
            cmd, env, exchange = configure(lab, root, role, "B", ROLES, False, tuning=tuning)
            cmd[0] = BINARY
            commands[role] = cmd
            subprocess.run(cmd+["init"], env=env, check=True, stdout=sys.stderr, timeout=60)
            with (root/role/"output").open("xb") as out:
                children[role] = subprocess.Popen(cmd+["run"], env=env, stdout=out)
        began = time.monotonic()
        tmp.rename(exchange/NAME)
        pending = set(ROLES)
        while True:
            check(time.monotonic()-began < 600, "transfer timeout")
            check(all(p.poll() is None for p in children.values()), "client stopped")
            for role in list(pending):
                output = root/role/"exchange"/NAME
                if output.exists():
                    elapsed = time.monotonic()-began
                    length = output.stat().st_size
                    check(length == SIZE, "incomplete first visibility")
                    output.rename(root/role/NAME)
                    result["recipients"][role] = dict(first_size=length, first_seconds=elapsed)
                    pending.remove(role)
            if not pending:
                status = json.loads(subprocess.check_output(commands["gateway"]+["status"], timeout=35))
                delivered = [r for r in status["deliveries"] if r["stage"]=="Delivered"]
                if len(delivered) == 2 and {r["recipient"] for r in delivered} == set(ROLES):
                    check(len({r["transfer"] for r in delivered}) == 1, "transfer id mismatch")
                    result["receipts"] = delivered
                    break
            time.sleep(.005 if pending else .25)
        result["usage"] = {r:process_usage(p) for r,p in children.items()}
        for role, child in children.items():
            answer = subprocess.check_output(commands[role]+["drain"], timeout=35)
            check(json.loads(answer)["draining"] and child.wait(timeout=35)==0, "drain")
        for role in ROLES:
            with (root/role/NAME).open("rb") as f:
                sha = hashlib.file_digest(f,"sha256").hexdigest()
            check(sha == result["sha256"], "wrong bytes")
            check((root/role/"output").read_text().count(" info delivered ") == 1
                  and not (root/role/"exchange"/NAME).exists(), "unexpected delivery count")
            result["recipients"][role].update(sha256=sha, deliveries=1)
        print(json.dumps(result))
    finally:
        for p in children.values():
            if p.poll() is None:
                p.kill()
                p.wait(timeout=10)


def main():
    import matched
    free = shutil.disk_usage(matched.ROOT).free
    check(free > (40 << 30) + SIZE * 4, "low host space")
    with redirect_stdout(io.StringIO()) as output:
        provision_and_run("boundary_file.py")
    result = json.loads(output.getvalue())
    verify_offsets(result, SIZE//CHUNK + 3)
    result["host_free_before"] = free
    # Retire only this verified run's large synthetic data topic.
    lab = json.loads((matched.LAB/"profile.json").read_text())
    root = json.loads((matched.LAB/"admin/root.json").read_text())
    topic = "franzfer.v1.data." + result["route"]
    admin = matched.legacy.AdminClient(matched.legacy.kafka(lab,root))
    admin.delete_topics([topic],request_timeout=15)[topic].result()
    result["removed_verified_topic"] = topic
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    if sys.argv[1:] == ["--load"]:
        main()
    elif len(sys.argv)==2 and re.fullmatch("ipc[0-9a-f]{16}",sys.argv[1]):
        worker(sys.argv[1])
    else:
        sys.exit("Pass --load to exercise the 4 GiB boundary")

