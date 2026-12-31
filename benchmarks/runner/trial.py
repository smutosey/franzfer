"""Provision only per-trial Kafka resources on an existing local lab."""
import argparse
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
from scenarios import add_options, resolve

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "lab"))
from provision import provision_route


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lab")
    parser.add_argument("variant", choices=("B", "C"))
    parser.add_argument("--groups", type=int, choices=(1, 2), default=1)
    parser.add_argument("--restart", action="store_true")
    parser.add_argument("--crash-outbox", action="store_true")
    parser.add_argument("--archive-local", action="store_true")
    parser.add_argument("--process-durability", action="store_true")
    parser.add_argument("--release", action="store_true")
    parser.add_argument("--wsl-engine", help="isolated Ubuntu engine directory containing docker.sock and runtime")
    parser.add_argument("--reference", help="run ID of a prior release trial in the same lab")
    add_options(parser)
    args = resolve(parser, parser.parse_args())
    if args.wsl_engine and (not args.release or not re.fullmatch(r"/var/tmp/franzfer-engine-[0-9]+", args.wsl_engine)):
        parser.error("use an isolated Franzfer WSL engine with --release")
    if not re.fullmatch("[a-z0-9-]+", args.lab) or str(args.cache).replace("\\", "/") != "/build/franzfer-inputs":
        parser.error("expected a local lab and the default Docker cache")
    if args.reference and (args.release or not re.fullmatch(
            re.escape(f"{args.lab}-{args.variant}-smoke-") + r"[0-9]+", args.reference)):
        parser.error("reference must be a release smoke run on the same lab")
    folder = ROOT / ".local/lab" / args.lab
    lab = json.loads((folder / "profile.json").read_text())
    if lab["run_id"] != args.lab or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]):
        parser.error("invalid local lab")
    route = "bench" + secrets.token_hex(8)
    lab["topic"] = f"franzfer.v1.data.{route}"
    for name in ("archive", "crypto", "gateway"):
        lab["roles"][name]["group"] = (f"franzfer.v1.receipts.{route}.gateway" if name == "gateway"
                                      else f"franzfer.v1.{route}.{name}")
    provision_route(lab, json.loads((folder / "admin/root.json").read_text()), route)
    command = (f"python3 -B benchmarks/runner/run.py --route {route} --variant {args.variant} "
               f"--scenario {args.scenario} --groups {args.groups} --seed {args.seed} --timeout {args.timeout}")
    if args.reference:
        command += f" --reference {args.reference}"
    if args.release:
        command += " --binary /build/release/franzfer"
    if args.restart:
        command += " --restart"
    if args.crash_outbox:
        command += " --crash-outbox"
    if args.archive_local:
        command += " --archive-local"
    if args.process_durability:
        command += " --process-durability"
    if args.load:
        command += " --load"
    if args.wsl_engine:
        work = subprocess.check_output(["wsl.exe", "-d", "Ubuntu", "--exec", "pwd"], cwd=ROOT, text=True).strip()
        if not work.startswith("/mnt/") or ":" in work:
            parser.error("expected a WSL-mounted project")
        runtime = args.wsl_engine + "/runtime"
        image = "python:3.13-slim-bookworm"
        docker = ["wsl.exe", "-d", "Ubuntu", "-u", "root", "--exec", "docker",
                  "--host", "unix://" + args.wsl_engine + "/docker.sock",
                  "run", "--rm", "--network", "host", "--pull", "never", "-w", "/work",
                  "-v", runtime + ":/build",
                  "-e", f"FRANZFER_LAB=/work/.local/lab/{args.lab}/linux.json"]
        for item in ("benchmarks/runner", "tests/acceptance", "deploy/examples", f".local/lab/{args.lab}"):
            docker.extend(["-v", f"{work}/{item}:/work/{item}:ro"])
        return subprocess.call([*docker, image, *command.split(), "--host-lab"], cwd=ROOT)
    return subprocess.call(["pwsh", "-NoProfile", "-File", "tools/check/linux.ps1",
                            "-Lab", args.lab, "-Command", command], cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main())
