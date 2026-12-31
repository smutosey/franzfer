"""Two independent Kafka recipients, targeted replay and idempotent IPC on smokec."""
import hashlib
import json
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import sys
import time
from contextlib import closing

ROLES = ("archive", "crypto")
BINARY = "/build/release/franzfer"


def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def worker(route, empty=False, retire=False):
    from run import configure
    root = Path("/trial")
    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(lab["bootstrap"] == "kafka:9094" and re.fullmatch("ipc[0-9a-f]{16}", route), "lab")
    lab["route"] = route
    commands, children = {}, {}

    def call(role, *args, reject=False):
        cmd, env, _ = commands[role]
        proc = subprocess.run(cmd+list(args), env=env, timeout=40, capture_output=True, text=True)
        if reject:
            check(proc.returncode == 1 and "control request rejected" in proc.stderr, "expected rejection")
            return proc.returncode
        check(proc.returncode == 0, f"{role}/{args[0]}: {proc.stderr[-300:]}")
        return json.loads(proc.stdout)

    def start(role):
        cmd, env, _ = commands[role]
        log = root/role/"startup.log"
        # Waiting for the connected event avoids taking a competing state lock
        # with an early status command. Truncate the log on each new process.
        with (root/role/"output").open("ab") as out, log.open("wb") as err:
            child = subprocess.Popen(cmd+["run"], env=env, stdout=out, stderr=err)
            children[role] = child
        limit = time.monotonic()+40
        while b" info connected " not in log.read_bytes():
            check(child.poll() is None and time.monotonic()<limit,
                  f"{role} startup failed: {log.read_bytes()[-300:]!r}")
            time.sleep(.05)

    def confirmed(seq):
        limit = time.monotonic()+40
        while time.monotonic() < limit:
            check(all(p.poll() is None for p in children.values()), "client stopped")
            rows = call("gateway", "status")["deliveries"]
            done = {r["recipient"]: r for r in rows if r["stage"] == "Delivered"}
            if set(done) == set(ROLES) and done["archive"]["seq"] >= seq:
                return done
            time.sleep(.2)
        raise TimeoutError("receipts")

    def query(role, sql):
        path = root/role/"state/journal.sqlite"
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as db:
            return db.execute(sql).fetchall()

    result = dict(route=route, binary_sha256=hashlib.sha256(Path(BINARY).read_bytes()).hexdigest())
    name = "package.enc"
    try:
        for role in (*ROLES, "gateway"):
            tuning = dict(profile="standard")
            if role in ROLES:
                tuning.update(move_on_delivery=True, receipt_batch_files=24)
            else:
                (root/"kept").mkdir()
                tuning.update(sender_archive_dir=str(root/"kept"),archive_layout="utc_ymd")
            cmd, env, exchange = configure(lab, root, role, "B", ROLES, False, tuning=tuning)
            cmd[0] = BINARY
            commands[role] = cmd, env, exchange
            subprocess.run(cmd+["init"], env=env, stdout=subprocess.DEVNULL, check=True, timeout=40)
            # Diagnostic opens must not take over a consumer generation.
            sql = "SELECT topic,partition,hex(generation),next_safe,committed,broker_ack_seen FROM positions ORDER BY topic,partition"
            initial = query(role, sql)
            check(initial, "expected initialized partitions")
            diagnostic = subprocess.check_output(cmd+["doctor"]+(["--json"] if retire else []), env=env, text=True, timeout=40)
            if retire:
                report = json.loads(diagnostic)
                check(report["ok"] and report["kafka_write"] == "unverified", "doctor failed")
            check(query(role, sql) == initial, "doctor changed the journal position")
            result.setdefault("doctor", {})[role] = dict(positions_unchanged=len(initial), output=diagnostic.strip())
            if empty and role == "gateway":
                # Scan a closed, atomically installed file with admission disabled.
                # Reopen the same journal with the default policy and the same input.
                result["recipients"] = {r:{} for r in ROLES}
                partial = exchange/"unfinished.enc.part"
                partial.touch(exist_ok=False)
                (root/name).touch(exist_ok=False)
                source = (root/name).rename(exchange/name)
                filtered = dict(env, FRANZFER__SKIP_EMPTY_FILES="true")
                subprocess.run(cmd+["run","--once"], env=filtered, stdout=sys.stderr,
                               check=True, timeout=40)
                check(source.is_file() and source.stat().st_size == 0, "empty input removed")
                check(query(role,"SELECT count(*) FROM transfers") == [(0,)], "claimed empty input")
                check(not list((root/"kept").rglob("*.bin")), "unexpected archive")
                result["skip_empty_files"] = dict(source_preserved=True, transfers=0, archives=0)
            start(role)
        payload = b"" if empty else bytes(range(256))*4096
        if not empty:
            (root/name).write_bytes(payload)
            (root/name).rename(commands["gateway"][2]/name)
        result["sha256"] = hashlib.sha256(payload).hexdigest()
        first = result["before"] = confirmed(1)
        transfer = first["archive"]["transfer"]
        for role in ROLES:
            path = commands[role][2]/name
            check(path.read_bytes() == payload and first[role]["transfer"] == transfer, "initial delivery")
            if empty:
                result["recipients"][role]["first_size"] = path.stat().st_size
            path.rename(root/role/name)
        # With both receipts confirmed, examine the stopped publisher before
        # and after a replay. No data or journal entries may be removed.
        def review():
            drain = call("gateway", "drain")
            check(drain["draining"] and children["gateway"].wait(timeout=35) == 0, "drain publisher")
            decision = call("gateway", "retention-dry-run", "--before-ms", str(time.time_ns()//1000000))
            check(decision["dry_run"] and decision["unverified"] == 0, "archive not verified")
            spool = root/"gateway/state/spool"/(transfer+".bin")
            saved, = (root/"kept").rglob("*.bin")
            check(spool.read_bytes() == saved.read_bytes() == payload, "retention mutated payload")
            if empty:
                result.update(archive_bytes=saved.stat().st_size, spool_bytes=spool.stat().st_size)
            if not retire:
                start("gateway")
            return decision
        result["retention"] = review()
        check([r["transfer"] for r in result["retention"]["candidates"]] == [transfer], "missing candidate")
        if retire:
            args = ["retire-spool", "--transfer", transfer,
                    "--before-ms", str(result["retention"]["before_ms"]), "--reason", "synthetic_retirement"]
            result["retire"] = [call("gateway", *args) for _ in range(2)]
            check(result["retire"] == [{"transfer":transfer,"retired":True}]*2, "repeat retirement")
            spool = root/"gateway/state/spool"/(transfer+".bin")
            saved, = (root/"kept").rglob("*.bin")
            check(not spool.exists() and saved.read_bytes() == payload, "retirement file state")
            result["archive_sha256"] = hashlib.sha256(saved.read_bytes()).hexdigest()
            result["audit"] = query("gateway","SELECT lower(hex(subject)),result FROM audit ORDER BY id")
            check(result["audit"] == [(transfer,"STARTED"),(transfer,"OK")], "unexpected audit")
            start("gateway")
            result["retry_exit"] = call("gateway", "retry", "--transfer", transfer,
                                        "--recipient", "archive", "--reason", "synthetic_retry",
                                        "--request-id", secrets.token_hex(16), reject=True)
            for role, child in children.items():
                check(call(role, "drain")["draining"] and child.wait(timeout=30) == 0, "drain")
                check(not (commands[role][2]/name).exists(), "unexpected re-delivery")
            result["review"] = {r:call(r, "review-inbox") for r in ROLES}
            check(all(review == {"unregistered":0, "other_entries":0, "sample":[]}
                      for review in result["review"].values()), "unregistered receiver files")
            check(not query("gateway","SELECT id FROM replays"), "unexpected replay")
            check(not spool.exists() and saved.read_bytes() == payload, "unexpected change on restart")
            result["after_restart"] = dict(replays=0, spool_present=False)
            print(json.dumps(result, indent=2))
            return
        request = secrets.token_hex(16)
        retry = ["retry", "--transfer",transfer,"--request-id",request,"--reason","synthetic-replay","--recipient"]
        expected = {"published":True, "request":request}
        for _ in range(2):
            check(call("gateway", *retry, "archive") == expected, "idempotent request")
        result["changed_scope_exit"] = call("gateway", *retry, "crypto", reject=True)
        result["after"] = confirmed(first["archive"]["seq"]+1)
        check(result["after"]["crypto"] == first["crypto"], "unrelated recipient changed")
        result["inspect"] = {r:call(r,"inspect","--transfer",transfer)["inbox"] for r in ROLES}
        for role, child in children.items():
            check(call(role, "drain")["draining"] and child.wait(timeout=30) == 0, "drain")
        result["drained"] = list(children)
        result["after_retry"] = call("gateway", "retention-dry-run", "--before-ms", str(time.time_ns()//1000000))
        check(not result["after_retry"]["candidates"],"replay history must veto retirement")
        for role in ROLES:
            check(not (commands[role][2]/name).exists(), "unexpected re-delivery")
            if empty:
                check(partial.is_file() and not partial.stat().st_size, "temporary file claimed")
                cmd, env, exchange = commands[role]
                with (root/role/"output").open("ab") as out:
                    subprocess.run(cmd+["run","--once"],env=env,stdout=out,check=True,timeout=40)
                check(not (exchange/name).exists(), "unexpected re-delivery on restart")
                result["recipients"][role].update(deliveries=1, after_restart=0)
                result["temporary_preserved"] = True
            lines = (root/role/"output").read_text()
            check(lines.count(" info delivered ") == 1, "unexpected delivery count")
        result["audit"] = query("gateway","SELECT lower(hex(subject)),result FROM audit ORDER BY id")
        check(result["audit"] == [(request,"STARTED"),(request,"OK")], "unexpected audit")
        events = result["events"] = {r:query(r,"SELECT lower(hex(publication)), stage, hex(seq), ack FROM outbox ORDER BY seq") for r in ROLES}
        replay = result["replay"] = query("gateway","SELECT lower(hex(id)), lower(hex(transfer)),recipient FROM replays")
        check(len(replay) == 1 and replay[0][1:] == (transfer,"archive"), "unexpected replay")
        check(len(events["archive"]) == 3 and len(events["crypto"]) == 2, "wrong receipt count")
        check(events["archive"][-1][0] == replay[0][0] != events["archive"][0][0], "publication identity")
        check(all(row[-1] == 1 for batch in events.values() for row in batch), "unconfirmed receipt")
        print(json.dumps(result, indent=2))
    finally:
        for child in children.values():
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)


def verify_offsets(result, records, replay_target=None):
    import matched
    from provision import Consumer, TopicPartition, kafka
    lab = json.loads((matched.LAB/"profile.json").read_text())
    route = result["route"]
    check(re.fullmatch("ipc[0-9a-f]{16}", route), "unexpected route")
    for role in ROLES:
        topics = {f"franzfer.v1.data.{route}": records,
                  f"franzfer.v1.replay.{route}.{role}": records if role == replay_target else 0}
        reader = Consumer({**kafka(lab, lab["roles"][role]), "group.id": f"franzfer.v1.{route}.{role}",
                           "enable.auto.commit": False, "allow.auto.create.topics": False})
        try:
            positions = result["recipients"][role]["positions"] = {}
            for part in reader.committed([TopicPartition(t, 0) for t in topics], timeout=10):
                lo, hi = reader.get_watermark_offsets(part, timeout=10)
                check(not part.error and lo == 0 and hi == part.offset == topics[part.topic], "unsafe offset")
                positions[part.topic] = dict(committed=part.offset, low=lo, high=hi)
            check(positions.keys() == topics.keys(), "missing partition")
        finally:
            reader.close()


def verify_receipt_acl(result):
    """Check that the two lab principals can only attest for their own recipient."""
    import matched
    from provision import KafkaError, Producer, kafka, receipt
    lab = json.loads((matched.LAB/"profile.json").read_text())
    route = result["route"]
    check(lab["run_id"] == "smokec" and re.fullmatch("ipc[0-9a-f]{16}", route)
          and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]), "unexpected test route")
    denied = result["cross_recipient_acl"] = {}
    for role, other in (ROLES, ROLES[::-1]):
        check(result["before"][role]["stage"] == "Delivered", "positive receipt missing")
        producer = Producer({**kafka(lab,lab["roles"][role]), "message.timeout.ms":10000})
        errors = []
        producer.produce(receipt(other,route), value=b"forbidden-lab-probe",
                         on_delivery=lambda err,msg: errors.append(err.code() if err else 0))
        check(producer.flush(15) == 0 and errors == [KafkaError.TOPIC_AUTHORIZATION_FAILED],
              f"expected topic authorization denial, got {errors}")
        denied[role] = dict(target=other, error="TOPIC_AUTHORIZATION_FAILED", code=errors[0])


def main(script='replay_control.py', *, empty=False, retire=False):
    import matched
    from provision import provision_route
    lab = json.loads((matched.LAB/"profile.json").read_text())
    check(lab["run_id"] == "smokec" and lab["partitions"] == 1
          and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]), "expected smokec")
    route = "ipc"+secrets.token_hex(8)
    lab["topic"] = f"franzfer.v1.data.{route}"
    for role, identity in lab["roles"].items():
        identity["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                             else f"franzfer.v1.{route}.{role}")
    provision_route(lab, json.loads((matched.LAB/"admin/root.json").read_text()), route)
    mounts = ["-v","/trial","-v","franzfer-build:/build:ro","-w","/work"]
    for path in ["benchmarks/runner","deploy/examples","tests/acceptance",".local/lab/smokec"]:
        mounts += ["-v",f"{matched.ROOT/path}:/work/{path}:ro"]
    output = matched.docker("run","--rm","--network",matched.legacy.lab_network(lab,"smokec"),
                         *matched.quota(2,1536),*mounts,"franzfer-dev:local","python3","-B",
                         f"benchmarks/runner/{script}",route,*(["--empty"] if empty else ["--retire"] if retire else []))
    if empty:
        result = json.loads(output)
        verify_offsets(result, 1, "archive")
        verify_receipt_acl(result)
        output = json.dumps(result, indent=2)
    print(output)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--retire", action="store_true", help="Retire the verified spool and reject later retry")
    mode.add_argument("--empty", action="store_true", help="Exercise a zero-byte file and restart both receivers")
    parser.add_argument("route", nargs="?", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.route:
        worker(args.route, args.empty, args.retire)
    else:
        main(empty=args.empty, retire=args.retire)
