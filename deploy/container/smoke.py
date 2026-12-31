"""Exercise disposable lab images. Supply a dedicated, already started lab run."""
import argparse
import json
from pathlib import Path
import re
import secrets
import subprocess

parser = argparse.ArgumentParser()
parser.add_argument("run")
parser.add_argument("image")
args = parser.parse_args()
if not re.fullmatch("[a-z][a-z0-9-]{0,21}", args.run):
    parser.error("invalid run_id")
lab = Path(".local/lab", args.run).resolve(strict=True)
network = json.loads((lab / "profile.json").read_text())["bucket"]
if network != f"franzfer-lab-{args.run}":
    parser.error("unexpected lab network")
config = Path("deploy/examples").resolve(strict=True)
volume = "franzfer-smoke-" + secrets.token_hex(16)


def docker(*command):
    subprocess.run(["docker", *command], check=True)


def franzfer(*command, fail=False):
    mounts = ["-v", f"{volume}:/srv/franzfer", "-v", f"{config}:/etc/franzfer:ro"]
    for cert in ["ca.pem", "gateway.key", "gateway.pem"]:
        mounts += ["-v", f"{lab / cert}:/srv/franzfer/certs/{cert}:ro"]
    result = subprocess.run(["docker", "run", "--rm", "--read-only", "--cap-drop=ALL",
                             "--security-opt=no-new-privileges", "--network", network,
                             *mounts, args.image, "--config", "/etc/franzfer/franzfer.toml", *command])
    if result.returncode not in ([1] if fail else [0]):
        raise RuntimeError(f"unexpected status {result.returncode} for {command}")


docker("volume", "create", volume)
try:
    franzfer("check-config")
    franzfer("run", "--once", fail=True)
    franzfer("init")
    franzfer("init", fail=True)
    franzfer("run", "--once")
    franzfer("status")
finally:
    docker("volume", "rm", volume)
