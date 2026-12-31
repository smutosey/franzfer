"""Isolated single-broker Franzfer lab, no global Docker state changes."""
import argparse
import json
import os
from pathlib import Path
import re
import secrets
import subprocess

from setup_lab import setup, save

HOME = Path(__file__).resolve().parents[2] / ".local" / "lab"
KAFKA = "apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40"
S3 = "rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620"
RC = "rustfs/rc:v0.1.40@sha256:2efea3a709947d58b6d501aa62272dad09970de8225664875e7b3f733d558f43"


def docker(*args, env=None, quiet=False):
    result = subprocess.run(["docker", *args], env=env, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError("Docker failed: " + ("check lab IAM configuration" if quiet else result.stderr.strip()))
    return result.stdout.strip()


def owned(network, label):
    return docker("ps", "-aq", "--no-trunc", "--filter", "label=" + label).split(), docker(
        "network", "ls", "-q", "--no-trunc", "--filter", "label=" + label,
        "--filter", "name=^" + network + "$").split()


def launch(folder, network, label, profile, admin):
    existing, networks = owned(network, label)
    if not networks:
        docker("network", "create", "--label", label, network)
    elif len(networks) != 1:
        raise ValueError("ambiguous network")
    kafka_script = """set -eu
cd /opt/kafka
if [ ! -e /tmp/franzfer-data/meta.properties ]; then
  bin/kafka-storage.sh format -t "$(bin/kafka-storage.sh random-uuid)" -c /lab/server.properties
fi
exec bin/kafka-server-start.sh /lab/server.properties"""
    config = {
        "kafka": (profile["bootstrap"], 9092, ["--entrypoint", "/bin/sh", "-e", "KAFKA_HEAP_OPTS=-Xms256m -Xmx512m",
                                               KAFKA, "-c", kafka_script]),
        "s3": (profile["endpoint"], 9000, ["-e", "RUSTFS_ACCESS_KEY", "-e", "RUSTFS_SECRET_KEY",
                "-e", "RUSTFS_CONSOLE_ENABLE=false", "-e", "RUSTFS_TLS_PATH=/lab", "-e", "RUSTFS_VOLUMES=/tmp/franzfer-data", S3])}
    for service, (endpoint, port, args) in config.items():
        if service == "s3" and profile.get("kafka_only"):
            continue
        name = f"{network}-{service}"
        found = [cid for cid in existing if docker("inspect", "-f", "{{.Name}}", cid) == "/" + name]
        if found:
            docker("start", found[0])
            continue
        if (folder / "initialized").exists():
            raise ValueError("missing container, choose a fresh run_id")
        docker("run", "-d", "--network", network, "--network-alias", service, "--label", label,
               "--name", name, "-p", f"127.0.0.1:{endpoint.split(':')[-1]}:{port}",
               "-v", f"{folder / service}:/lab:ro", *args, env=dict(os.environ,
               RUSTFS_ACCESS_KEY=admin["access_key"], RUSTFS_SECRET_KEY=admin["secret_key"]))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["start", "probe", "stop", "cleanup"])
    parser.add_argument("run_id")
    parser.add_argument("--partitions", type=int, choices=[1, 3])
    parser.add_argument("--confirm")
    args = parser.parse_args()
    if not re.fullmatch("[a-z][a-z0-9-]{0,20}[a-z0-9]|[a-z]", args.run_id):
        parser.error("invalid run_id")
    folder = HOME / args.run_id
    if folder.resolve() != folder or folder.parent.resolve() != HOME:
        parser.error("unexpected run path")
    if not folder.exists():
        if args.command != "start":
            parser.error("unknown run_id")
        folder.mkdir(parents=True, mode=0o700)
        setup(folder, args.partitions or 1)
        save(folder / "owner.json", secrets.token_hex(16))
    token = json.loads((folder / "owner.json").read_text())
    if not isinstance(token, str) or not re.fullmatch("[a-f0-9]{32}", token):
        parser.error("invalid ownership marker")
    profile = json.loads((folder / "profile.json").read_text())
    network = profile["bucket"]
    if network != f"franzfer-lab-{args.run_id}":
        parser.error("unexpected lab network")
    prefix = network.split("-", 1)[0]
    label = f"{prefix}.lab={args.run_id}-{token}"
    if args.command in ("cleanup", "stop"):
        ids, networks = owned(network, label)
        print(f"run={args.run_id}, containers={ids}, networks={networks}", flush=True)
        if args.command == "stop":
            if ids:
                docker("stop", *ids)
            return
        # A run can contain reports and user files. Only remove known lab files.
        files = ["ca.pem", "linux.json", "profile.json", "initialized", "owner.json",
                 "kafka/broker.pem", "kafka/ca.pem", "kafka/server.properties",
                 "kafka/ui-ca.pem", "kafka/ui-broker.pem",
                 "s3/rustfs_cert.pem", "s3/rustfs_key.pem", "admin/ca.pem",
                 "admin/admin.key", "admin/admin.pem", "admin/root.json", "admin/init.sh",
                 "admin/cleanup.json", "admin/auditor.json"]
        for role in ("gateway", "archive", "crypto"):
            files.extend([f"{role}.pem", f"{role}.key", f"admin/{role}.json"])
        for file in files:
            path = folder / file
            if not path.resolve().is_relative_to(folder):
                raise ValueError("unexpected path in lab directory")
        volumes = docker("volume", "ls", "-q", "--filter", "label=" + label).split()
        if not set(volumes) <= {network + "-kafka-data", network + "-s3-data"}:
            parser.error("unexpected lab data volume")
        print("Generated keys and configuration in", folder, files, "volumes", volumes, flush=True)
        if args.confirm != args.run_id:
            print("Dry run. To remove listed resources, repeat with --confirm", args.run_id)
            return
        for net in networks:
            attached = json.loads(docker("network", "inspect", "-f", "{{json .Containers}}", net))
            if set(attached or {}) - set(ids):
                parser.error("detach external clients such as Kafbat before lab cleanup")
        if ids:
            docker("rm", "-f", "-v", *ids)
        if volumes:
            docker("volume", "rm", *volumes)
        if networks:
            docker("network", "rm", *networks)
        for file in files:
            (folder / file).unlink(missing_ok=True)
        for path in [folder / "kafka", folder / "s3", folder / "admin", folder]:
            if path.exists() and not any(path.iterdir()):
                path.rmdir()
        return
    admin = json.loads((folder / "admin/root.json").read_text())
    if args.partitions and args.partitions != profile["partitions"]:
        parser.error("partitions differ, choose a fresh run_id")
    from provision import wait_ready, provision, probe
    if args.command == "start":
        launch(folder, network, label, profile, admin)
    wait_ready(profile, admin)
    if args.command == "start" and not (folder / "initialized").exists():
        docker("run", "--rm", "--network", network, "--label", label,
               "-v", f"{folder / 'admin'}:/lab:ro", "--entrypoint", "/bin/sh", RC, "/lab/init.sh", quiet=True)
        provision(profile, admin)
        (folder / "initialized").touch()
    print(folder / "profile.json")
    if args.command == "probe":
        probe(profile, admin)


if __name__ == "__main__":
    main()
