"""Offline SQLite init under systemd --user. Write only to a private 16 MiB tmpfs."""
import errno
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

LIMIT = 16 * 1024**2


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def probe(root, binary):
    require(os.getuid() != 0 and root.is_mount(), "expected an unprivileged mount")
    mount = subprocess.check_output(
        ["findmnt", "-rn", "-T", root, "-o", "TARGET,FSTYPE,OPTIONS"], text=True).split()
    fs = os.statvfs(root)
    capacity = fs.f_frsize * fs.f_blocks
    require(mount[:2] == [str(root), "tmpfs"] and capacity == LIMIT
            and root.stat().st_uid == os.getuid() and root.stat().st_mode & 0o777 == 0o700,
            "refusing to write outside the bounded private tmpfs")
    for subdir in ["state", "exchange", "certs"]:
        (root/subdir).mkdir()
    config = root/"test.toml"
    sample = Path(__file__).resolve().parents[2]/"deploy/examples/franzfer.toml"
    config.write_text('recipient = "archive"\njournal_backend = "sqlite"\nprocess_durability = false\n'
                      + sample.read_text().replace("/srv/franzfer", str(root))
                      .replace("kafka:9094", "127.0.0.1:1"))
    cmd = [binary, "--config", config]
    subprocess.run([*cmd, "check-config"], check=True, stdout=subprocess.DEVNULL, timeout=10)
    report = dict(uid=os.getuid(), filesystem=mount[1], options=mount[2], capacity_bytes=capacity,
                  binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
    filler = root/"filler"
    with filler.open("xb", buffering=0) as f:
        try:
            for _ in range(LIMIT // 4096 + 1):
                f.write(bytes(4096))
        except OSError as error:
            require(error.errno == errno.ENOSPC, repr(error))
            report["errno"] = error.errno
    require("errno" in report and os.statvfs(root).f_bavail == 0, "expected ENOSPC")
    report["filled_bytes"] = filler.stat().st_size
    failed = subprocess.run([*cmd, "init"], capture_output=True, text=True, timeout=20)
    journal = root/"state/journal.sqlite"
    report.update(exit=failed.returncode, journal_exists=journal.exists(),
                  failure=failed.stderr.strip().replace(str(root), "<trial>"))
    require(failed.returncode == 1 and not journal.exists()
            and "database or disk is full" in failed.stderr, str(report))
    filler.unlink()
    report["free_after_bytes"] = os.statvfs(root).f_bavail * fs.f_frsize
    require(report["free_after_bytes"] >= report["filled_bytes"], "tmpfs space not released")
    return report


def main(binary):
    require(os.getuid() != 0 and binary.is_file(), "use an ordinary user and Linux binary")
    with tempfile.TemporaryDirectory(dir="/var/tmp", prefix="franzfer-disk-") as path:
        unit = Path(path).name + ".service"
        result = subprocess.check_output([
            "systemd-run", "--user", "--pipe", "--wait", "--collect", "--unit", unit,
            "-p", f"TemporaryFileSystem={path}:size={LIMIT},mode=0700,nosuid,nodev,noexec",
            "-p", "PrivateNetwork=yes", "-p", "NoNewPrivileges=yes", "-p", "ProtectSystem=strict",
            "-p", "RuntimeMaxSec=45s", "-p", "UMask=0077",
            sys.executable, "-B", Path(__file__).resolve(), "--worker", path, binary.resolve()
        ], stdin=subprocess.DEVNULL, text=True, timeout=55)
        report = json.loads(result)
        leftover = subprocess.check_output(
            ["systemctl", "--user", "list-units", "--all", "--no-legend", unit], text=True)
        require(not leftover.strip() and not list(Path(path).iterdir()), "unexpected residue")
        report.update(unit=unit, collected=True, private_network=True)
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--worker":
        print(json.dumps(probe(Path(sys.argv[2]), Path(sys.argv[3]))))
    elif len(sys.argv) == 2:
        main(Path(sys.argv[1]))
    else:
        raise SystemExit(__doc__)
