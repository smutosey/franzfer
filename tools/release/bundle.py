"""Offline QA bundle. Python >= 3.11. Does not execute or extract the artifacts."""
import argparse
import hashlib
from typing import NamedTuple
from pathlib import Path
import shutil
import stat
import tempfile
import zipfile

PINS = Path(__file__).with_name("franzfer-0.1.0.sha256")
ROOT = Path(__file__).resolve().parents[2]
MAX_SIZE = 64 * 1024 * 1024


class Profile(NamedTuple):
    base: Path
    files: tuple[str, ...]
    pins: Path


PROFILES = {
    "franzfer": Profile(ROOT / "target" / "franzfer", (
        "linux/kafka/franzfer_0.1.0_amd64.deb",
        "linux/s3/franzfer_0.1.0_amd64.deb",
        *(f"windows/franzfer-{flavor}/{name}" for flavor in ("kafka", "s3")
          for name in ("dependencies.txt", "install.ps1", "franzfer.exe", "README.md", "SHA256SUMS")),
    ), PINS),
}


def check(ok, why):
    if not ok:
        raise ValueError(why)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def manifest(profile):
    rows = profile.pins.read_text(encoding="ascii").splitlines()
    check(len(rows) == len(profile.files), "incomplete trusted manifest")
    hashes = {}
    for expected, line in zip(profile.files, rows):
        digest, name = line.split("  ", 1)
        check(name == expected and len(digest) == 64, "unexpected manifest entry")
        hashes[name] = digest
    return hashes, ("\n".join(rows) + "\n").encode("ascii")


def verify(path, profile):
    pins, raw = manifest(profile)
    with zipfile.ZipFile(path) as archive:
        check(archive.namelist() == [*profile.files, "SHA256SUMS"], "missing, duplicate or unlisted entry")
        for entry in archive.infolist():
            check(entry.file_size <= MAX_SIZE and entry.compress_type == zipfile.ZIP_STORED
                  and stat.S_ISREG(entry.external_attr >> 16), "invalid archive entry")
            with archive.open(entry) as stream:
                if entry.filename == "SHA256SUMS":
                    check(stream.read() == raw, "manifest mismatch")
                else:
                    check(hashlib.file_digest(stream, "sha256").hexdigest() == pins[entry.filename],
                          f"digest mismatch: {entry.filename}")


def pack(path, profile):
    pins, raw = manifest(profile)
    path.parent.mkdir(parents=True, exist_ok=True)
    check(not path.exists(), "choose a new archive path")
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        draft = Path(tmp) / "bundle.zip"
        with zipfile.ZipFile(draft, "x") as archive:
            for name in [*profile.files, "SHA256SUMS"]:
                info = zipfile.ZipInfo(name)
                info.create_system = 3
                info.external_attr = (stat.S_IFREG | 0o644) << 16
                if name == "SHA256SUMS":
                    archive.writestr(info, raw)
                    continue
                source = profile.base / name
                check(source.resolve() == source and source.is_file()
                      and source.stat().st_size <= MAX_SIZE and sha(source) == pins[name],
                      f"unapproved artifact: {name}")
                with source.open("rb") as src, archive.open(info, "w") as dst:
                    shutil.copyfileobj(src, dst)
        verify(draft, profile)
        with draft.open("rb") as src, path.open("xb") as dst:
            shutil.copyfileobj(src, dst)


def tamper_test(path, profile):
    # Repack the copy to produce a valid ZIP CRC for the deliberately changed bytes.
    with tempfile.TemporaryDirectory() as tmp:
        broken = Path(tmp) / "tampered.zip"
        with zipfile.ZipFile(path) as src, zipfile.ZipFile(broken, "x") as dst:
            for info in src.infolist():
                data = src.read(info)
                if info.filename == profile.files[0]:
                    data = bytes([data[0] ^ 1]) + data[1:]
                dst.writestr(info, data)
        try:
            verify(broken, profile)
        except ValueError as exc:
            if str(exc) != f"digest mismatch: {profile.files[0]}":
                raise
            print("PASS tampered temporary copy rejected by SHA-256")
        else:
            raise ValueError("tampered copy accepted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["pack", "verify", "self-test"])
    parser.add_argument("archive", type=Path)
    parser.add_argument("--profile", choices=PROFILES, default="franzfer")
    args = parser.parse_args()
    profile = PROFILES[args.profile]
    if args.command == "pack":
        pack(args.archive, profile)
    verify(args.archive, profile)
    if args.command == "self-test":
        tamper_test(args.archive, profile)
    print(f"PASS {len(profile.files)} artifacts, archive SHA-256 {sha(args.archive)}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, zipfile.BadZipFile) as error:
        raise SystemExit(f"FAIL {error}") from error
