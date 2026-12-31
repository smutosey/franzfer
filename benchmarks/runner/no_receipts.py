"""Kafka only, SQLite FULL, two subscribers and no return channel on smokec.

.local/lab-venv/Scripts/python.exe -B benchmarks/runner/no_receipts.py
"""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import sys

from offset_restart import CHUNK, IMAGE, NAME, checkpoint, payload, take_before_commit, verify
from replay_control import BINARY, ROLES, check, verify_offsets

# The shared fixture is 1 MiB. Begin, two chunks and End form one publication.
RECORDS = 4


def worker(route):
    from run import configure, status_of

    root = Path("/trial")
    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(lab["bootstrap"] == "kafka:9094" and re.fullmatch("ipc[0-9a-f]{16}", route), "lab")
    lab["route"] = route
    agents = {}
    result = dict(route=route, binary_sha256=hashlib.sha256(Path(BINARY).read_bytes()).hexdigest(),
                  doctor={}, recipients={}, status={})

    def call(role, *args):
        cmd, env, _ = agents[role]
        return subprocess.check_output(cmd + list(args), env=env, text=True, timeout=60).strip()

    def gateway(sql):
        path = root / "gateway/state/journal.sqlite"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(sql).fetchall()

    for role in (*ROLES, "gateway"):
        tuning = dict(profile="standard", receipts=False, journal_backend="sqlite",
                      process_durability=False, chunk_bytes=CHUNK)
        if role in ROLES:
            tuning["move_on_delivery"] = True
        else:
            (root/"kept").mkdir()
            tuning.update(sender_archive_dir=str(root/"kept"), archive_layout="utc_ymd")
        agents[role] = configure(lab, root, role, "B", ROLES, False, tuning=tuning)
        agents[role][0][0] = BINARY
        call(role, "init")
        result["doctor"][role] = call(role, "doctor")

    check(not gateway("SELECT 1 FROM positions"), "unexpected sender offsets after init")
    data = payload()
    tmp = root / NAME
    tmp.write_bytes(data)
    tmp.rename(agents["gateway"][2] / NAME)
    call("gateway", "run", "--once")
    (transfer,), = gateway("SELECT lower(hex(id)) FROM transfers")
    result["transfer"] = transfer
    saved, = (root/"kept").rglob("*.bin")
    result["sender_archive"] = verify(saved, data)

    # Block the first subscriber's delivery log after pickup, then crash it.
    # Only the local acknowledgement is observable here. Check broker offsets
    # independently on the host after both receivers have restarted.
    fault = take_before_commit(agents["archive"][0], root / "archive")
    snapshot = checkpoint(root / "archive", route)
    check(snapshot["ack"] == 0 and snapshot["inbox"] == ["DELIVERED"], "missed crash window")
    result["crash"] = dict(**fault, journal=snapshot)
    call("crypto", "run", "--once")
    (agents["crypto"][2] / NAME).rename(root / "crypto/taken")

    # Both files have left exchange. A duplicate cannot hide behind an
    # existing destination. Restart the publisher first to catch republishes.
    for role in ("gateway", *ROLES):
        exchange = agents[role][2]
        check(not [p for p in exchange.iterdir() if not p.name.startswith(".")], f"{role} before restart")
        call(role, "run", "--once")
        check(not [p for p in exchange.iterdir() if not p.name.startswith(".")], f"{role} duplicate")
        status = status_of(agents[role])
        check(status["journal_backend"] == "sqlite" and not status["volatile_state"]
              and status["receipts_enabled"] is False, f"{role} mode")
        fields = ("receipts", "outbox", "pending", "unfinished")
        check(all(status[k] == 0 for k in fields) and status["deliveries"] == [], f"{role} status")
        result["status"][role] = {k: status[k] for k in (*fields, "receipts_enabled", "journal_backend")}
        inspected = json.loads(call(role, "inspect", "--transfer", transfer))
        if role == "gateway":
            check(inspected["state"] == "PUBLISHED" and not inspected["deliveries"], "sender state")
            check(not gateway("SELECT 1 FROM positions"), "unexpected sender offsets after run")
            result["sender_state"] = inspected["state"]
            check(verify(saved, data) == result["sender_archive"], "changed archive")
            cmd, env, _ = agents[role]
            changed = subprocess.run(cmd + ["status"], env={**env, "FRANZFER__RECEIPTS": "true"},
                                     capture_output=True, timeout=30)
            check(changed.returncode != 0, "route policy changed on existing journal")
            result["changed_policy_exit"] = changed.returncode
            continue
        receipt = verify(root / role / "taken", data)
        inbox, = inspected["inbox"]
        check(inbox["transfer"] == transfer and inbox["sha256"] == receipt["sha256"]
              and inbox["stage"] == "DELIVERED", f"{role} inbox")
        final = checkpoint(root / role, route)
        check(final["ack"] == final["safe"] == RECORDS and final["inbox"] == ["DELIVERED"]
              and final["outbox"] == [("READY", 2), ("DELIVERED", 2)], f"{role} journal: {final}")
        result["recipients"][role] = dict(file=receipt, journal=final, redeliveries=0)
    print(json.dumps(result))


def main():
    import matched
    from confluent_kafka.admin import AclBindingFilter
    from provision import (AclOperation, AclPermissionType, AdminClient, ResourcePatternType,
                           ResourceType, kafka, provision_route, receipt)

    lab = json.loads((matched.LAB / "profile.json").read_text())
    check(lab["run_id"] == "smokec" and lab["partitions"] == 1
          and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]), "expected smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    root = json.loads((matched.LAB / "admin/root.json").read_text())
    admin = AdminClient(kafka(lab, root))
    route = "ipc" + secrets.token_hex(8)
    lab["topic"] = f"franzfer.v1.data.{route}"
    for role in ROLES:
        lab["roles"][role]["group"] = f"franzfer.v1.{route}.{role}"
    group = lab["roles"]["gateway"]["group"] = f"franzfer.v1.receipts.{route}.gateway"

    def topics():
        # Listing the whole catalog avoids an auto-create request for a missing topic.
        return {t for t in admin.list_topics(timeout=10).topics if route in t.split(".")}

    check(not topics(), "route already exists")
    provision_route(lab, root, route, receipts=False)
    expected = {lab["topic"], *(f"franzfer.v1.replay.{route}.{r}" for r in ROLES)}
    check(topics() == expected, "unexpected provisioned topics")
    mounts = ["-v", "/trial", "-v", f"{matched.legacy.build_volume()}:/build:ro", "-w", "/work"]
    for path in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
        mounts += ["-v", f"{matched.ROOT/path}:/work/{path}:ro"]
    output = matched.docker("run", "--rm", "--network", network, *matched.quota(2, 1536),
                            *mounts, IMAGE, "python3", "-B", "benchmarks/runner/no_receipts.py", route)
    result = json.loads(output)
    check(result["route"] == route, "worker route mismatch")
    verify_offsets(result, RECORDS)
    final = topics()
    check(final == expected, "unexpected topics after restart")
    resources = [(ResourceType.TOPIC, receipt(r, route)) for r in ROLES]
    for kind, name in resources + [(ResourceType.GROUP, group)]:
        acl = AclBindingFilter(kind, name, ResourcePatternType.MATCH, None, None,
                               AclOperation.ANY, AclPermissionType.ANY)
        check(not admin.describe_acls(acl, request_timeout=15).result(), f"unexpected ACL for {name}")
    result.update(topics=sorted(final), receipt_topics=0, receipt_acls=0)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    if len(sys.argv) == 1:
        main()
    elif len(sys.argv) == 2:
        worker(sys.argv[1])
    else:
        raise SystemExit(__doc__)
