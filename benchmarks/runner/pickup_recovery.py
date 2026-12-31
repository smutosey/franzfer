"""Interrupt the journal after move, then reconcile in an isolated smokec volume."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time

from replay_control import BINARY, check, main


def worker(route):
    from run import configure
    root = Path("/trial")
    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(lab["bootstrap"] == "kafka:9094" and re.fullmatch("ipc[0-9a-f]{16}",route), "lab")
    lab["route"] = route
    commands, children = {}, {}
    archive = root/"archive"
    journal = archive/"state/journal.sqlite"
    proof = root/"case.json"
    output = archive/"exchange/package.enc"
    data = b"synthetic test package"
    digest = hashlib.sha256(data).hexdigest()
    result = dict(route=route,binary_sha256=hashlib.sha256(Path(BINARY).read_bytes()).hexdigest())

    def call(role, *args, reject=False):
        cmd, env, _ = commands[role]
        p = subprocess.run(cmd+list(args), env=env, timeout=40, capture_output=True, text=True)
        if reject:
            check(p.returncode == 1, f"expected rejection of {args[0]}")
            return p.returncode
        check(p.returncode == 0, f"{args[0]}: {p.stderr[-300:]}")
        return json.loads(p.stdout)

    def start(role):
        cmd, env, _ = commands[role]
        with (root/role/"output").open("ab") as out:
            children[role] = subprocess.Popen(cmd+["run"],env=env,stdout=out)

    def drain(role):
        check(call(role,"drain")["draining"] and children[role].wait(timeout=35) == 0,"drain")

    def wait(fn):
        until = time.monotonic()+45
        while time.monotonic()<until:
            value = fn()
            if value:
                return value
            time.sleep(.15)
        raise TimeoutError("expected state not reached")

    try:
        for role in ["archive","gateway"]:
            tuning = dict(profile="standard")
            if role == "archive":
                tuning.update(move_on_delivery=True)
            cmd, env, exchange = configure(lab,root,role,"B",["archive"],False,tuning=tuning)
            cmd[0] = BINARY
            commands[role] = cmd, env, exchange
            subprocess.run(cmd+["init"],env=env,check=True,timeout=40,stdout=subprocess.DEVNULL)
        with closing(sqlite3.connect(journal)) as db:
            db.execute("""CREATE TRIGGER interrupt_delivery BEFORE UPDATE OF stage ON inbox
                WHEN NEW.stage='DELIVERED' BEGIN SELECT RAISE(ABORT,'synthetic'); END""")
        start("archive")
        start("gateway")
        (root/"payload").write_bytes(data)
        (root/"payload").rename(commands["gateway"][2]/output.name)
        wait(output.exists)
        check(output.rename(root/"picked.enc").read_bytes()==data, "wrong application bytes")
        def uncertain():
            rows = call("archive","status")["inbox"]
            return rows and rows[0]["stage"]=="UNCERTAIN" and rows[0]
        record = result["uncertain"] = wait(uncertain)
        check(record["sha256"] == digest and record["size"] == len(data), "wrong receipt")
        args = ["confirm-pickup","--transfer",record["transfer"],"--evidence",str(proof)]
        receipt = {k:v for k,v in record.items() if k != "stage"}
        receipt.update(result="picked_up",case_id="case_1")
        proof.write_text(json.dumps(receipt))
        result["live_exit"] = call("archive",*args,reject=True)
        drain("archive")
        with closing(sqlite3.connect(journal)) as db:
            db.execute("DROP TRIGGER interrupt_delivery")
        proof.write_text(json.dumps({**receipt,"sha256":"0"*64}))
        result["wrong_digest_exit"] = call("archive",*args,reject=True)
        proof.write_text(json.dumps(receipt))
        result["confirmed"] = call("archive",*args)
        result["repeated"] = call("archive",*args)
        check(result["confirmed"]["changed"] and not result["repeated"]["changed"], "idempotency")
        start("archive")
        next_file = output.with_name("next.enc")
        (root/"second").write_bytes(b"next")
        (root/"second").rename(commands["gateway"][2]/next_file.name)
        wait(next_file.exists)
        check(next_file.read_bytes()==b"next", "second delivery failed")
        def done():
            rows = call("gateway","status")["deliveries"]
            return len(rows)==2 and sorted(r["stage"] for r in rows)==["Delivered","Uncertain"] and rows
        result["sender"] = wait(done)
        check(any(r["stage"]=="Uncertain" and r["transfer"]==record["transfer"] for r in result["sender"]), "false ACK")
        for role in children:
            drain(role)
        check(not output.exists(), "issued twice")
        with closing(sqlite3.connect(journal)) as db:
            result["audit"] = db.execute("SELECT operation,result FROM audit").fetchall()
            check(result["audit"]==[("pickup/"+hashlib.sha256(proof.read_bytes()).hexdigest().upper()+"/case_1","OK")],"audit")
            db.execute("DELETE FROM audit")
            db.commit()
        result["lost_audit_exit"] = call("archive","status", reject=True)
        result["second_verified"] = True
        print(json.dumps(result,indent=2))
    finally:
        for child in children.values():
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)


if __name__ == "__main__":
    main("pickup_recovery.py") if len(sys.argv)==1 else worker(sys.argv[1])
