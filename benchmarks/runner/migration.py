"""Rehearse one synthetic Kafka handoff on the existing legacya and smokec labs."""
from contextlib import ExitStack, closing
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def utc():
    return datetime.now(timezone.utc).isoformat()


def name(i):
    return f"sample-{i}.enc"


def data(i):
    return hashlib.shake_256(name(i).encode()).digest(16384)


def verify(path, i):
    raw = path.read_bytes()
    check(raw == data(i), "wrong output bytes")
    return dict(name=name(i), size=len(raw), sha256=hashlib.sha256(raw).hexdigest())


def worker(route, phase):
    from run import configure

    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    check(lab["bootstrap"] == "kafka:9094", "unexpected worker lab")
    lab["route"] = route
    root = Path("/trial")
    binary = root/"franzfer"
    if phase == "shadow":
        shutil.copy("/build/release/franzfer", binary)
    report = dict(phase=phase, binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())

    def call(role, *args):
        subprocess.run([binary, "--config", root/role/"franzfer.toml", *args],
                       check=True, stdout=subprocess.DEVNULL, timeout=60)

    def rows(role, sql):
        db = root/role/"state/journal.sqlite"
        with closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as conn:
            return conn.execute(sql).fetchall()

    src, dst = (root/role/"exchange" for role in ("gateway", "archive"))
    if phase == "shadow":
        for role in ("archive", "gateway"):
            tuning = dict(profile="standard", receipts=False, journal_backend="sqlite",
                          process_durability=False)
            if role == "archive":
                tuning["move_on_delivery"] = True
            configure(lab, root, role, "B", ["archive"], False, tuning=tuning)
            call(role, "init")
    indices = [0] if phase == "shadow" else [1, 2]
    for i in indices:
        (root/name(i)).write_bytes(data(i))
        (root/name(i)).rename(src/name(i))
    for role in ("gateway", "archive"):
        call(role, "run", "--once")
    check(sorted(p.name for p in dst.glob("*.enc")) == [name(i) for i in indices],
          "unexpected receiver output")
    check(not list(src.glob("*.enc")), "sender did not drain")
    report["outputs"] = []
    for i in indices:
        row = verify(dst/name(i), i)
        path = root/("isolated" if i == 2 else "accepted")/name(i)
        path.parent.mkdir(exist_ok=True)
        (dst/name(i)).rename(path)
        row["application"] = ["shadow", "confirmed", "uncertain"][i]
        report["outputs"].append(row)
    if phase == "cutover":
        # Both one-shot processes have exited. No submission of the fourth original.
        (src/name(3)).write_bytes(data(3))
        report["held"] = verify(src/name(3), 3)
        (src/name(3)).rename(root/"held")
    sent = rows("gateway", """SELECT lower(hex(t.id)),lower(hex(p.id)),lower(hex(t.digest))
        FROM transfers t JOIN publications p ON t.id=p.transfer
        WHERE t.stage='PUBLISHED' AND p.confirmed=1 AND p.target='' ORDER BY t.id""")
    received = rows("archive", """SELECT lower(hex(transfer)),lower(hex(publication)),lower(hex(digest))
        FROM inbox WHERE stage='DELIVERED' ORDER BY transfer""")
    total = max(indices)+1
    check(sent == received and len(sent) == total
          and rows("gateway", "SELECT count(*) FROM transfers") == [(total,)]
          and rows("archive", "SELECT count(*) FROM inbox") == [(total,)], "unresolved transfer")
    ids = {sha: (transfer, publication) for transfer, publication, sha in sent}
    for row in report["outputs"]:
        row["transfer"], row["publication"] = ids[row["sha256"]]
    report.update(published=total, delivered=total, stopped=utc())
    print(json.dumps(report))


def main(source):
    import matched
    from matched import docker, legacy
    from provision import Consumer, TopicPartition, kafka, provision_route

    zip_sha = legacy.digest(source)[1]
    check(zip_sha == "20f241e175111d5b6a58e2e5f2aed2ffca3a3b07612f8bd7c18a5763cc070f1a"
          and legacy.digest(legacy.JAR)[1] == legacy.SHA, "baseline mismatch")
    route = "migration" + secrets.token_hex(7)
    a, b = [json.loads((p/"profile.json").read_text()) for p in (legacy.LAB, matched.LAB)]
    for lab, tag in [(a, "legacya"), (b, "smokec")]:
        check(lab["run_id"] == tag and lab["partitions"] == 1
              and lab["bootstrap"].startswith("127.0.0.1:"), "unexpected profile")
    topic, group = (f"legacy.synthetic.{route}.{suffix}" for suffix in ("files", "archive"))
    legacy.provision(a, topic, group)
    b["topic"] = f"franzfer.v1.data.{route}"
    for role, ident in b["roles"].items():
        ident["group"] = (f"franzfer.v1.receipts.{route}.gateway" if role == "gateway"
                          else f"franzfer.v1.{route}.{role}")
    provision_route(b, json.loads((matched.LAB/"admin/root.json").read_text()), route, receipts=False)
    new_group = b["roles"]["archive"]["group"]
    report = dict(route=route, source_sha256=zip_sha, jar_sha256=legacy.SHA, image=legacy.JVM,
                  legacy=dict(topic=topic, group=group), franzfer=dict(topic=b["topic"], group=new_group))

    def drained(lab, channel, owner, total):
        with closing(Consumer({**kafka(lab, lab["roles"]["archive"]), "group.id": owner,
                               "enable.auto.commit": False, "allow.auto.create.topics": False})) as reader:
            until = time.monotonic()+35
            while time.monotonic() < until:
                pos, = reader.committed([TopicPartition(channel, 0)], timeout=10)
                low, high = reader.get_watermark_offsets(pos, timeout=10)
                check(not pos.error and high <= total and low == 0, "unexpected watermark")
                if pos.offset == high == total:
                    return dict(committed=pos.offset, low=low, high=high)
                time.sleep(.2)
            raise TimeoutError(f"group did not drain to {total}")

    with ExitStack() as stack:
        base = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=legacy.LOCAL)))
        mounts = ["-v", "/trial", "-v", "franzfer-build:/build:ro", "-w", "/work"]
        for p in ["benchmarks/runner", "deploy/examples", "tests/acceptance", ".local/lab/smokec"]:
            mounts += ["-v", f"{legacy.ROOT/p}:/work/{p}:ro"]
        host = docker("run", "-d", "--rm", "--network", legacy.lab_network(b, "smokec"),
                      *mounts, "franzfer-dev:local", "sleep", "600")
        stack.callback(docker, "rm", "-f", host)
        old = {}
        for role in legacy.ROLES:
            legacy.configure(base/role, a, role, topic, group)
            store = base/"data"/role
            for sub in ("exchange", "tmp", "archive"):
                (store/sub).mkdir(parents=True)
            old[role] = docker("create", "--network", legacy.lab_network(a, "legacya"),
                               *matched.quota(1, 640), "-v", f"{base/role}:/run-a:ro",
                               "-v", f"{legacy.JAR}:/app/client.jar:ro", "-v", f"{store}:/data",
                               "-w", "/data", legacy.JVM, "java", "-Xmx320m",
                               "-Dlogback.configurationFile=/run-a/logback.xml",
                               "-Dmicronaut.config.files=/run-a/application.yml",
                               "-Dmicronaut.config-client.enabled=false", "-jar", "/app/client.jar")
            stack.callback(docker, "rm", "-f", old[role])

        def jvm(i, count):
            check(legacy.digest(legacy.JAR)[1] == legacy.SHA, "changed JAR")
            verify(base/name(i), i)
            docker("start", *old.values())
            version = docker("exec", old["gateway"], "java", "--version").splitlines()[0]
            row = dict(started=utc(), version=version)
            (base/name(i)).rename(base/"data/gateway/exchange"/name(i))
            copies = [base/"data"/p/name(i) for p in ("gateway/archive", "archive/archive", "archive/exchange")]
            until = time.monotonic()+90
            while not all(p.is_file() and p.read_bytes() == data(i) for p in copies):
                if time.monotonic() > until:
                    raise TimeoutError("JVM output or archive incomplete")
                time.sleep(.1)
            row["position"] = drained(a, topic, group, count)
            docker("stop", "-t", "12", old["gateway"], old["archive"])
            check(all(docker("inspect", "-f", "{{.State.Running}}", cid) == "false"
                      for cid in old.values()), "legacy client still running")
            for p in copies:
                verify(p, i)
            row.update(output=verify(copies[-1], i), stopped=utc())
            copies[-1].rename(base/name(i))
            for folder in ("gateway/exchange", "archive/exchange", "archive/tmp"):
                check(not any((base/"data"/folder).iterdir()), "unexpected JVM backlog")
            return row

        def franzfer(phase, count):
            out = json.loads(docker("exec", host, "python3", "-B", "benchmarks/runner/migration.py",
                                    route, phase))
            out["position"] = drained(b, b["topic"], new_group, count)
            return out

        (base/name(0)).write_bytes(data(0))
        report["last_legacy"] = jvm(0, 1)
        report["shadow"] = franzfer("shadow", 1)
        check(report["last_legacy"]["output"]["sha256"] == report["shadow"]["outputs"][0]["sha256"],
              "shadow mismatch")
        report["switch"] = dict(utc=utc(), last_legacy=0, next_owner="franzfer")
        report["cutover"] = franzfer("cutover", 3)
        check(report["cutover"]["binary_sha256"] == report["shadow"]["binary_sha256"], "changed build")
        # A transport handoff without application confirmation also excludes replay.
        registry = {report["last_legacy"]["output"]["name"]: ("legacy", "confirmed")}
        for row in report["cutover"]["outputs"]:
            check(row["name"] not in registry, "more than one owner")
            registry[row["name"]] = ("franzfer", row["application"])
        held = report["cutover"]["held"]
        candidates = [i for i in range(4) if name(i) not in registry and name(i) == held["name"]]
        check(len(registry) == 3 and candidates == [3], "unsafe rollback")
        i, = candidates
        docker("cp", host+":/trial/held", str(base/name(i)))
        check(verify(base/name(i), i) == held, "held original changed")
        report["rollback"] = dict(utc=utc(), held=i, next_owner="legacy",
                                  excluded=sorted(registry))
        report["returned"] = jvm(i, 2)
        check(report["returned"]["output"] == held, "wrong rollback")
        registry[name(i)] = ("legacy", "confirmed")
        report["after_rollback"] = drained(b, b["topic"], new_group, 3)
        report["registry"] = [dict(name=file, owner=owner, outcome=outcome)
                              for file, (owner, outcome) in registry.items()]
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    if len(sys.argv) == 2:
        main(Path(sys.argv[1]))
    elif len(sys.argv) == 3 and sys.argv[2] in ("shadow", "cutover"):
        worker(*sys.argv[1:])
    else:
        sys.exit("Pass the local kafka-client-master.zip path")
