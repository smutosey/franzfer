"""Run the pinned JVM client on an existing legacya lab. Invoke from the repo root."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile

from cryptography import x509
from cryptography.hazmat.primitives import serialization as ser
from cryptography.hazmat.primitives.serialization import pkcs12

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/lab"))
sys.path.insert(0, str(ROOT / "tests/acceptance"))
from observer import digest
from provision import (kafka, AdminClient, NewTopic, AclBinding, AclOperation,
                       AclPermissionType, ResourceType, ResourcePatternType)

LOCAL = ROOT / ".local/legacy-build"
LAB = ROOT / ".local/lab/legacya"
JAR = LOCAL / "artifact/kafkafiletransport-1.0.0-local-all.jar"
SHA = "e860795bd3a3cb774db6f78c3bfd8e7fadb2261b4e1c8b07c1ae2c01d75e57e1"
JVM = "gradle:7.6.4-jdk11@sha256:06c99a26fc18becd96b848324f21729e30a77dc1c4ac719edd2747c78a951347"
ROLES = ("archive", "gateway")


def lab_network(profile, run):
    name = profile["bucket"]
    prefix = os.environ.get("FRANZFER_LAB_PREFIX", "franzfer")
    if not re.fullmatch(r"[a-z][a-z0-9]{0,30}", prefix) or name != f"{prefix}-lab-{run}":
        raise ValueError("unexpected lab network")
    return name


def build_volume():
    volume = os.environ.get("FRANZFER_BUILD_VOLUME", "franzfer-build")
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]+", volume):
        raise ValueError("expected named build volume")
    return volume


def provision(p, topic, group, lab=LAB):
    if lab not in (LAB, LAB.parent / "smokec") or p["run_id"] != lab.name or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", p["bootstrap"]):
        raise ValueError("expected local legacya")
    root = json.loads((lab / "admin/root.json").read_text())
    admin = AdminClient(kafka(p, root))
    admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)[topic].result()
    rules = []
    for name, resource, what, op in [
        ("gateway", ResourceType.TOPIC, topic, AclOperation.WRITE),
        ("archive", ResourceType.TOPIC, topic, AclOperation.READ),
        ("archive", ResourceType.GROUP, group, AclOperation.READ),
    ]:
        rules.append(AclBinding(resource, what, ResourcePatternType.LITERAL,
                                "User:CN=" + name, "*", op, AclPermissionType.ALLOW))
    for f in admin.create_acls(rules, request_timeout=10).values():
        f.result()


def configure(folder, p, role, topic, group):
    folder.mkdir()
    identity = p["roles"][role]
    password = secrets.token_hex(18)
    data = pkcs12.serialize_key_and_certificates(
        role.encode(), ser.load_pem_private_key(Path(identity["key"]).read_bytes(), None),
        x509.load_pem_x509_certificate(Path(identity["cert"]).read_bytes()),
        [x509.load_pem_x509_certificate(Path(p["ca"]).read_bytes())],
        ser.BestAvailableEncryption(password.encode()))
    (folder / "identity.p12").write_bytes(data)
    subprocess.run(["keytool", "-importcert", "-noprompt", "-storetype", "JKS",
                    "-file", p["ca"], "-keystore", str(folder / "trust.jks"),
                    "-storepass:env", "FRANZFER_TEMP_PASS"], check=True,
                   env={**os.environ, "FRANZFER_TEMP_PASS": password})
    (folder / "logback.xml").write_text('<configuration><root level="OFF"/></configuration>')
    cfg = f"""micronaut:
  config-client:
    enabled: false
kafka:
  connection-property:
    bootstrap.servers: kafka:9094
    security.protocol: SSL
    ssl.keystore.location: /run-a/identity.p12
    ssl.keystore.type: PKCS12
    ssl.keystore.password: "{password}"
    ssl.key.password: "{password}"
    ssl.truststore.location: /run-a/trust.jks
    ssl.truststore.type: JKS
    ssl.truststore.password: "{password}"
application-property:
  delay-checking-file: 10ms
"""
    if role == "gateway":
        cfg += f"""  list-producer:
    - path-to-dir-for-monitoring: /data/exchange
      regex-to-find-files-in-dir: '.*[.]enc$'
      view-sub-folders: false
      path-template-archive-directory: /data/archive
      file-processing-queue-size: 100
      cron-str-for-monitoring: "* * * * * *"
      topic-name: {topic}
      chunk-size: 666531
      property:
        acks: all
"""
    else:
        cfg += f"""  list-consumer:
    - topic-name: {topic}
      cron-str-for-listener: "* * * * * *"
      timeout-pool: 1s
      path-from-tmp-file: /data/tmp
      path-from-copy-file: /data/exchange
      path-template-archive-directory: /data/archive
      override-files: false
      property:
        group.id: {group}
        enable.auto.commit: false
        max.partition.fetch.bytes: 52428800
        auto.offset.reset: earliest
        allow.auto.create.topics: false
"""
    (folder / "application.yml").write_text(cfg)

def main(before_remove=None):
    os.chdir(ROOT)
    worker = ["docker", "run", "--rm", "--network", "none",
              "-v", "franzfer-build:/build", "-v", f"{ROOT}/benchmarks/runner:/work/benchmarks/runner:ro",
              "-v", f"{ROOT}/tests/acceptance:/work/tests/acceptance:ro",
              "-w", "/work", "franzfer-dev:local", "python3", "-B", "benchmarks/runner/legacy_observe.py"]
    if {"-h", "--help"}.intersection(sys.argv):
        return subprocess.run(worker + ["--help"]).returncode
    if digest(JAR)[1] != SHA:
        raise ValueError("expected the A artifact documented in R7.3")
    run = "legacya-" + secrets.token_hex(6)
    topic = f"legacy.synthetic.{run}.files"
    group = f"legacy.synthetic.{run}.archive"
    print(f"run={run} topic={topic} group={group}", flush=True)
    subprocess.run(worker + ["prepare", run, *sys.argv[1:]], check=True)
    p = json.loads((LAB / "profile.json").read_text())
    result = LOCAL / run
    result.mkdir()
    with tempfile.TemporaryDirectory(dir=LOCAL) as tmp:
        for role in ROLES:
            configure(Path(tmp) / role, p, role, topic, group)
        provision(p, topic, group)
        ids = []
        try:
            for role in ROLES:
                cmd = ["docker", "run", "-d", "--network", lab_network(p, "legacya"),
                       "--name", f"franzfer-{run}-{role}", "--cpus", "1", "--memory", "640m",
                       "-v", f"{Path(tmp) / role}:/run-a:ro", "-v", f"{JAR}:/app/client.jar:ro",
                       "--mount", "type=volume,src=franzfer-build,dst=/data,"
                       f"volume-subpath=benchmarks/{run}/{role}",
                       "-w", "/data", JVM, "java", "-Xmx320m",
                       "-Dlogback.configurationFile=/run-a/logback.xml",
                       "-Dmicronaut.config.files=/run-a/application.yml",
                       "-Dmicronaut.config-client.enabled=false", "-jar", "/app/client.jar"]
                ids.append(subprocess.check_output(cmd, text=True).strip())
            observe = worker[:5] + ["-v", f"{result}:/result"] + worker[5:]
            return subprocess.run(observe + ["observe", run, SHA, *sys.argv[1:]]).returncode
        finally:
            if ids:
                try:
                    if before_remove:
                        before_remove(run, ids)
                finally:
                    subprocess.run(["docker", "rm", "-f", *ids], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    sys.exit(main())
