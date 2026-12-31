"""Offline Helm checks only. Never contacts a Kubernetes API or applies a manifest."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import textwrap
import tomllib

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy/helm/franzfer"
HELM = "alpine/helm@sha256:aef9b56f64e866207d9591d0abd8f6d767b36aadd12edf68f8a719716d9d29c9"
PYTHON = "python@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7"
DOCKER = ["docker", "run", "--pull=never", "--rm", "--network", "none", "--read-only"]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def probe_test(rendered):
    """Run the actual rendered Bash probe against local HTTP responses in isolation."""
    script = textwrap.dedent(rendered.split("- |\n", 1)[1].split("periodSeconds:", 1)[0])
    harness = """
from pathlib import Path
import socket, subprocess, sys
command = ["/bin/bash", "-ec", sys.argv[1]]
state = Path("/srv/franzfer/state")
state.mkdir()
with socket.socket() as listener:
    listener.bind(("127.0.0.1", 9090))
    listener.listen()
    listener.settimeout(4)
    if subprocess.run(command, timeout=5).returncode == 0:
        raise ValueError("missing journal accepted")
    (state / "journal.sqlite").write_bytes(b"fixture")
    for code in (503, 200):
        with subprocess.Popen(command) as process:
            with listener.accept()[0] as client:
                client.settimeout(4)
                if client.makefile("rb").readline() != b"GET /ready HTTP/1.1\\r\\n":
                    raise ValueError("wrong endpoint")
                client.sendall(f"HTTP/1.1 {code} Test\\r\\nConnection: close\\r\\n\\r\\n".encode())
            if (process.wait(timeout=5) == 0) != (code == 200):
                raise ValueError(f"unexpected probe result for {code}")
"""
    subprocess.run([*DOCKER, "--user", "10001:10001", "--tmpfs", "/srv/franzfer:mode=1777",
                    PYTHON, "python", "-B", "-c", harness, script], check=True, timeout=40)


def render(docker, probe):
    base = [*DOCKER, "--mount", f"type=bind,source={CHART},target=/chart,readonly", HELM] if docker else ["helm"]
    chart = "/chart" if docker else str(CHART)

    def helm(*args, reject=None):
        p = subprocess.run([*base, *args], text=True, capture_output=True, timeout=90)
        if reject:
            require(p.returncode and reject in p.stderr, f"expected rejection of {args}: {p.stderr}")
        else:
            require(p.returncode == 0, f"{p.stdout}\n{p.stderr}")
        return p.stdout.strip()

    report = {"helm": helm("version", "--short"), "image": HELM if docker else None,
              "lint": helm("lint", "--strict", chart).splitlines()[-1], "cluster_tested": False}
    config = tomllib.loads((CHART.parent / "franzfer.toml").read_text(encoding="utf-8"))
    require(config["mode"] == "kafka_only" and config["journal_backend"] == "sqlite"
            and not config["process_durability"] and config["move_on_delivery"]
            and config["monitor"] == "127.0.0.1:9090"
            and config["state"] == "/srv/franzfer/state" and config["exchange"] == "/srv/franzfer/exchange",
            "unexpected receiver profile")
    template = ["template", "packages", chart]
    for mode in ("stopped", "init", "run"):
        extra = [] if mode == "stopped" else ["--set", f"workload={mode}"]
        output = helm(*template, *extra)
        checks = ["automountServiceAccountToken: false", "fsGroupChangePolicy: OnRootMismatch",
                  "runAsUser: 10001", "allowPrivilegeEscalation: false", "readOnlyRootFilesystem: true",
                  'claimName: "franzfer-data"', 'secretName: "franzfer-certs"', 'name: "franzfer-config"']
        if mode == "init":
            checks += ["kind: Job", "parallelism: 1", "completions: 1", "backoffLimit: 0",
                       "restartPolicy: Never", "app.kubernetes.io/name: franzfer-init", '"init"]']
            require("readinessProbe:" not in output and '"run"]' not in output, mode)
        else:
            checks += ["kind: Deployment", f"replicas: {int(mode == 'run')}", "type: Recreate", '"run"]',
                       "readinessProbe:", "GET /ready HTTP/1.1", "/dev/tcp/127.0.0.1/9090"]
            require("livenessProbe:" not in output and '"init"]' not in output, mode)
        require(output.count("\nkind: ") == 1 and "emptyDir:" not in output, mode)
        for check in checks:
            require(check in output, f"{mode}: missing {check}")
        report[mode] = {"checks": checks, "render_sha256": hashlib.sha256(output.encode()).hexdigest()}
        if mode == "run" and probe:
            probe_test(output)
            report["probe"] = {"image": PYTHON, "missing_journal": "fail", "503": "fail", "200": "pass"}
    custom = helm(*template, "--set", "workload=run,monitorPort=9080,claim=packages-data")
    require('claimName: "packages-data"' in custom and "/dev/tcp/127.0.0.1/9080" in custom, "overrides")
    invalid = ["replicas=2", "workload=restart", "monitorPort=65536", "terminationGracePeriodSeconds=90"]
    for setting in invalid:
        helm(*template, "--set", setting, reject=setting.split("=")[0])
    report["rejected"] = invalid
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=["render"], default="render")
    parser.add_argument("--docker", action="store_true", help="use locally cached Helm without network")
    parser.add_argument("--probe", action="store_true", help="exercise rendered probe in local Python container")
    args = parser.parse_args()
    render(args.docker, args.probe)
