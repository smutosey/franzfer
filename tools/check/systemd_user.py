"""Run from the repository root in WSL Ubuntu. No installation or privileged unit.

python3 -B tools/check/systemd_user.py .local/k48base/franzfer
"""
import hashlib
import json
import os
import platform
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
LAB = ROOT/".local/lab/smokec"
sys.path.insert(0, str(ROOT/"benchmarks/runner"))
from offset_restart import CHUNK, NAME, payload, publication, verify


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def broker(route, key, phase):
    """Windows lab venv. Keep Kafka admin and gateway credentials out of the service."""
    sys.path.insert(0, str(ROOT/"tests/lab"))
    from provision import Consumer, Producer, TopicPartition, kafka, provision_route

    lab = json.loads((LAB/"profile.json").read_text())
    require(lab["run_id"] == "smokec" and lab["partitions"] == 1
            and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"])
            and re.fullmatch("systemd[0-9a-f]{16}", route), "unexpected lab or route")
    data = lab["topic"] = f"franzfer.v1.data.{route}"
    replay = f"franzfer.v1.replay.{route}.archive"
    for role, ident in lab["roles"].items():
        ident["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                          else f"franzfer.v1.{route}.{role}")
    expected, high = {"init": (0, 0), "partial": (0, 2), "stopped": (0, 2), "tail": (0, 4),
                      "denied": (0, 4), "recovery": (4, 4), "pickup": (4, 4)}[phase]
    if phase == "init":
        provision_route(lab, json.loads((LAB/"admin/root.json").read_text()), route)
    if phase in ("partial", "tail"):
        p = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks": "all",
                      "enable.idempotence": True, "message.timeout.ms": 20000})
        reports = []
        for value in json.load(sys.stdin):
            p.produce(data, key=bytes.fromhex(key), value=bytes.fromhex(value), partition=0,
                      on_delivery=lambda e, m: reports.append((e, m.offset())))
        require(not p.flush(25) and reports == [(None, high-2), (None, high-1)], repr(reports))
    archive = lab["roles"]["archive"]
    reader = Consumer({**kafka(lab, archive), "group.id": archive["group"],
                       "enable.auto.commit": False, "enable.auto.offset.store": False})
    try:
        parts = [TopicPartition(t, 0) for t in (data, replay)]
        offsets = reader.committed(parts, timeout=10)
        actual = {p.topic: p.offset for p in offsets}
        low, end = reader.get_watermark_offsets(parts[0], timeout=10, cached=False)
        require(not any(p.error for p in offsets) and actual == {data: expected, replay: 0}
                and (low, end) == (0, high), f"{phase}: {actual}, watermarks {(low, end)}")
        print(json.dumps(dict(data=actual[data], replay=actual[replay], high=end, low=low)))
    finally:
        reader.close()


def command(*args, timeout=40):
    return subprocess.check_output(args, timeout=timeout, text=True).strip()


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def trial(root, source):
    from run import configure
    require(os.getuid() != 0, "use an ordinary user manager")
    route = "systemd" + secrets.token_hex(8)
    key = uuid.uuid4().bytes
    result = dict(route=route, transfer=key.hex(), uid=os.getuid(), positions={}, runs=[],
                  os=platform.freedesktop_os_release()["PRETTY_NAME"], kernel=os.uname().release,
                  systemd=command("systemctl", "--user", "show", "-p", "Version", "--value"),
                  filesystem=command("findmnt", "-n", "-o", "FSTYPE", "-T", root))

    def fixture(phase, values=()):
        raw = subprocess.check_output(
            [".local/lab-venv/Scripts/python.exe", "-B", "tools/check/systemd_user.py",
             "--broker", route, key.hex(), phase], text=True, timeout=90,
            input=json.dumps([v.hex() for v in values]))
        result["positions"][phase] = json.loads(raw)

    command("sh", "deploy/linux/build-deb.sh", source, root)
    deb, = root.glob("*.deb")
    pkg = root/"pkg"
    command("dpkg-deb", "-x", deb, pkg)
    exe = pkg/"usr/bin/franzfer"
    unit = pkg/"lib/systemd/system/franzfer.service"
    require(sha(source) == sha(exe) and sha(unit) == sha(ROOT/"deploy/linux/franzfer.service"),
            "packaged binary or unit mismatch")
    # Ubuntu searches /usr/lib for units. Resolve it to Debian's lib in the scratch root.
    (pkg/"usr/lib").symlink_to("../lib")
    command("systemd-analyze", f"--root={pkg}", "--recursive-errors=no", "--man=no",
            "verify", "franzfer.service")
    result.update(package=deb.name, package_sha256=sha(deb), binary_sha256=sha(exe),
                  unit_sha256=sha(unit), verify_exit=0, version=command(exe, "--version"))
    lab = json.loads((LAB/"profile.json").read_text())
    require(lab["run_id"] == "smokec" and lab["partitions"] == 1
            and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]), "unexpected lab")
    for name in ("ca.pem", "archive.pem", "archive.key"):
        shutil.copyfile(LAB/name, root/name)
    lab.update(route=route, ca=str(root/"ca.pem"))
    lab["roles"]["archive"].update(cert=str(root/"archive.pem"), key=str(root/"archive.key"))
    settings = dict(journal_backend="sqlite", process_durability=False, receive_workers=1)
    cmd, _, exchange = configure(lab, root, "archive", "B", ["archive"], False, tuning=settings)
    cmd[0] = str(exe)
    state = exchange.parent/"state"
    journal = state/"journal.sqlite"
    result["settings"] = settings
    props = [s for s in unit.read_text().splitlines() if s.startswith((
        "Type=", "UMask=", "Restart", "KillSignal=", "TimeoutStopSec=", "NoNewPrivileges=",
        "Protect", "Private", "CapabilityBoundingSet=", "RestrictAddressFamilies=", "LockPersonality="))]
    # A shared writable mount preserves hard links between inbox and exchange.
    props.extend([f"BindPaths={root}", f"ReadWritePaths={exchange.parent}",
                  f"ReadOnlyPaths={cmd[2]} {root}/archive.key"])
    result["properties"] = [s.replace(str(root), "<trial>") for s in props]
    fixture("init")
    require("initialized" in command(*cmd, "init", timeout=70), "init failed")
    inode = journal.stat().st_ino
    records = publication(route, key)
    fixture("partial", records[:2])
    output = exchange/NAME

    for step in ("partial", "recovery", "pickup"):
        name = f"franzfer-{route}-{step}.service"
        row = dict(step=step, unit=name)
        result["runs"].append(row)
        log = root/f"{step}.log"
        if step == "recovery":
            fixture("tail", records[2:])
            exchange.chmod(0o500)
        if step == "pickup":
            output.rename(root/NAME)
        ctl = ["systemctl", "--user"]

        def show():
            return dict(line.split("=", 1) for line in command(*ctl, "show", name,
                "-p", "ActiveState,SubState,MainPID,NRestarts,ExecMainStatus,KillSignal,Result").splitlines())

        def until(predicate, label):
            deadline = time.monotonic() + 55
            while time.monotonic() < deadline:
                require(process.poll() is None, f"early exit waiting for {label}")
                if predicate():
                    return
                time.sleep(.1)
            raise TimeoutError(label)

        with log.open("xb") as sink:
            process = subprocess.Popen(["systemd-run", "--user", "--pipe", "--wait", "--collect",
                "--unit", name, *[f"--property={p}" for p in props], *cmd, "run"],
                stdin=subprocess.DEVNULL, stdout=sink, stderr=sink)
        try:
            if step == "partial":
                until(lambda: any(p.stat().st_size == CHUNK for p in (state/"stage").glob("*.part")),
                      "first chunk")
                part, = (state/"stage").glob("*.part")
                row["staged"] = verify(part, payload()[:CHUNK])
                require(not output.exists(), "incomplete handoff")
            elif step == "recovery":
                until(lambda: "Permission denied" in log.read_text(), "access denial")
                row["denied"] = show()
                fixture("denied")
                require(not output.exists(), "delivery while access denied")
                exchange.chmod(0o700)
                until(output.exists, "automatic restart and delivery")
                row["delivered"] = verify(output, payload())
                require(int(show()["NRestarts"]) >= 1, "no automatic restart")
            else:
                until(lambda: " starting " in log.read_text(), "restart after pickup")
                time.sleep(2)
                require(not output.exists(), "duplicate delivery")
            row["active"] = show()
            require(row["active"]["ActiveState"] == "active" and row["active"]["KillSignal"] == "15",
                    f"unexpected unit state {row['active']}")
            started = time.monotonic()
            command(*ctl, "stop", name, timeout=95)
            row["exit"] = process.wait(timeout=10)
            row["stop_seconds"] = round(time.monotonic()-started, 3)
            text = log.read_text()
            require(row["exit"] == 0 and "status=0/SUCCESS" in text
                    and row["stop_seconds"] < 90, "unclean stop")
            row["delivered_events"] = text.count(" info delivered ")
            require(row["delivered_events"] == int(step == "recovery"), "unexpected delivery count")
            require(journal.stat().st_ino == inode, "journal replaced")
            row["journal_inode"] = inode
            if step == "partial":
                fixture("stopped")
            else:
                require(not list((state/"stage").glob("*.part")), "partial assembly remains")
                fixture(step)
        except Exception:
            print(log.read_text()[-2000:], file=sys.stderr)
            raise
        finally:
            exchange.chmod(0o700)
            if process.poll() is None:
                subprocess.run([*ctl, "stop", name], timeout=95)
                process.wait(timeout=10)
        row["collected"] = command(*ctl, "list-units", "--all", "--no-legend", name) == ""
        require(row["collected"], "transient unit still loaded")
    return result


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--broker":
        broker(*sys.argv[2:])
    elif len(sys.argv) == 2 and sys.platform == "linux":
        os.umask(0o077)
        with tempfile.TemporaryDirectory(dir="/var/tmp", prefix="franzfer-") as tmp:
            print(json.dumps(trial(Path(tmp), Path(sys.argv[1])), indent=2))
    else:
        raise SystemExit(__doc__)
