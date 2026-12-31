"""R6.2: run with the lab venv and -B. Unique smokec route, one disposable Linux client."""
from contextlib import closing
import json
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import tempfile
import time

import matched
from provision import provision_route
from replay_control import check

IMAGE = "franzfer:k49-current"
OWNER, OTHER = "10001:10001", "10002:10001"
CLI = ["franzfer", "--config", "/trial/franzfer.toml"]


def docker(*args, data=None, deny=False):
    p = subprocess.run(["docker", *args], input=data, capture_output=True, timeout=60)
    if deny:
        check(p.returncode == 1 and not p.stdout and b"control directory must be private" in p.stderr,
              "expected IPC directory rejection")
        return p.returncode
    check(p.returncode == 0, p.stderr.decode(errors="replace")[-300:])
    return p.stdout.decode().strip()


def main():
    lab = json.loads((matched.LAB / "profile.json").read_text())
    check(lab["run_id"] == "smokec" and lab["partitions"] == 1
          and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]), "expected smokec")
    network = matched.legacy.lab_network(lab, "smokec")
    image = docker("image", "inspect", "-f", "{{.Id}}", IMAGE)
    route = "ipc" + secrets.token_hex(8)
    lab["topic"] = f"franzfer.v1.data.{route}"
    for role, identity in lab["roles"].items():
        identity["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                             else f"franzfer.v1.{route}.{role}")
    provision_route(lab, json.loads((matched.LAB / "admin/root.json").read_text()), route)
    config = (matched.ROOT / "deploy/examples/franzfer.toml").read_text()
    config = config.replace("/srv/franzfer", "/trial").replace('"packages"', f'"{route}"')
    cid = docker("create", "--pull=never", "--network", network, "--cap-drop=ALL", "--read-only",
                 "--tmpfs", "/trial:uid=10001,gid=10001,mode=755,size=256m", *matched.quota(1, 512),
                 "--entrypoint", "/bin/bash", image, "-ec", """
        cd /trial
        until test -e go; do sleep .1; done
        mkdir -m 755 exchange state
        umask 077
        franzfer init
        printf 'synthetic IPC check' > sample
        mv sample exchange/sample.enc
        franzfer run
        touch drained
        exec sleep 60
    """)

    def run(*cmd, uid=OWNER, **kwargs):
        return docker("exec", "-i", "--user", uid, cid, *cmd, **kwargs)

    try:
        docker("start", cid)
        run("bash", "-ec", "mkdir -m 700 /trial/certs; cat >/trial/franzfer.toml; chmod 644 /trial/franzfer.toml",
            data=config.encode())
        gateway = lab["roles"]["gateway"]
        for name, src in [("ca.pem", lab["ca"]), ("gateway.pem", gateway["cert"]), ("gateway.key", gateway["key"])]:
            run("bash", "-ec", f"umask 077; cat >/trial/certs/{name}", data=Path(src).read_bytes())
        run("touch", "/trial/go")
        transfer = run("bash", "-ec", """
            for i in {1..200}; do
                for f in /trial/state/spool/*.bin; do
                    if test -f "$f"; then basename "$f" .bin; exit 0; fi
                done
                sleep .2
            done; exit 1""")
        check(re.fullmatch("[a-f0-9]{32}", transfer), "missing transfer")
        inspect = ["inspect", "--transfer", transfer]
        deadline = time.monotonic() + 30
        while json.loads(run(*CLI, *inspect))["state"] != "PUBLISHED":
            check(time.monotonic() < deadline, "expected published file")
            time.sleep(.2)
        mode = run("stat", "-c", "%u:%g %a", "/trial/state/control")
        check(mode == OWNER + " 700", "control mode")
        run("bash", "-ec", """
            test "$(id -u):$(id -g)" = 10002:10001
            test -r /trial/franzfer.toml
            test -x /trial/state
            test ! -r /trial/certs/gateway.key
            test ! -r /trial/state/journal.sqlite
            test ! -x /trial/state/control
            test ! -w /trial/state/control
        """, uid=OTHER)
        denied = {}
        for cmd in [["status"], inspect, ["retry", "--transfer", transfer, "--recipient", "archive",
                     "--request-id", secrets.token_hex(16), "--reason", "access-test"], ["drain"]]:
            denied[cmd[0]] = run(*CLI, *cmd, uid=OTHER, deny=True)
        status = json.loads(run(*CLI, "status"))
        check(status["journal_backend"] == "sqlite" and not status["unfinished"], "owner unavailable")
        check(json.loads(run(*CLI, "drain"))["draining"], "owner drain failed")
        run("bash", "-ec", "until test -e /trial/drained; do sleep .1; done; test ! -s /trial/state/journal.sqlite-wal")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "journal.sqlite"
            path.write_bytes(subprocess.check_output(
                ["docker", "exec", "--user", OWNER, cid, "cat", "/trial/state/journal.sqlite"], timeout=10))
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                counts = {t: db.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                          for t in ["publications", "replays", "audit"]}
                check(counts == {"publications": 1, "replays": 0, "audit": 0}, "unexpected mutation")
        result = dict(image=IMAGE, image_id=image, route=route, transfer=transfer, stage="PUBLISHED",
                      control=mode, owner=OWNER, other=OTHER, rejected_exit=denied,
                      rejection="control directory must be private", config_readable=True,
                      other_control_writable=False, other_journal_readable=False, other_key_readable=False,
                      owner_status=True, owner_drain=True, journal=counts, lab="smokec")
    finally:
        docker("rm", "-fv", cid)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
