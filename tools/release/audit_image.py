"""Audit the local Kafka-only BuildKit image without creating a container.

python -B tools/release/audit_image.py franzfer:k49-current
"""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "benchmarks/evidence"
PROGRAM = "usr/bin/franzfer"
EXPECTED = {
    "User": "10001:10001",
    "Env": ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],
    "Entrypoint": ["/" + PROGRAM],
    "Cmd": ["--config", "/etc/franzfer/franzfer.toml", "run"],
    "Labels": {"org.franzfer.variant": "kafka", "org.opencontainers.image.title": "Franzfer"},
    "StopSignal": "SIGTERM",
    "ArgsEscaped": True,
}


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def audit(image, expected_binary):
    dockerfile = (ROOT / "deploy/container/Dockerfile").read_text()
    base = dockerfile.splitlines()[0].split()[1]
    check(base.startswith("debian:bookworm-slim@sha256:"), "Debian base is not pinned")
    base_layers = json.loads(subprocess.check_output(
        ["docker", "image", "inspect", base, "--format", "{{json .RootFS.Layers}}"], timeout=20))
    baseline = json.loads((EVIDENCE / "k48g-oci.json").read_text())["layers"]
    check(base_layers == baseline[:1], "local Debian layer differs from the baseline")
    saved = subprocess.check_output(["docker", "image", "save", image], timeout=120)
    with tarfile.open(fileobj=io.BytesIO(saved)) as archive:
        def blob(ref):
            payload = archive.extractfile("blobs/" + ref["digest"].replace(":", "/")).read()
            check(digest(payload) == ref["digest"] and len(payload) == ref["size"],
                  "OCI descriptor mismatch")
            return payload

        index, = json.load(archive.extractfile("index.json"))["manifests"]
        refs = json.loads(blob(index))["manifests"]
        platform, = [r for r in refs if r["platform"] == {"os": "linux", "architecture": "amd64"}]
        proof, = [r for r in refs if r != platform]
        statement, = json.loads(blob(proof))["layers"]
        provenance = json.loads(blob(statement))
        subject, = provenance["subject"]
        dependency, = provenance["predicate"]["buildDefinition"]["resolvedDependencies"]
        check("sha256:" + subject["digest"]["sha256"] == platform["digest"]
              and "sha256:" + dependency["digest"]["sha256"] == base.split("@")[1],
              "BuildKit subject or base digest mismatch")
        manifest = json.loads(blob(platform))
        config = json.loads(blob(manifest["config"]))
        check((config["os"], config["architecture"]) == ("linux", "amd64")
              and config["config"] == EXPECTED, "unexpected runtime configuration")
        layers = []
        for i, (role, layer, diff) in enumerate(zip(
                ["Debian", "runtime", "application", "version check"],
                manifest["layers"], config["rootfs"]["diff_ids"], strict=True)):
            raw = gzip.decompress(blob(layer))
            check(digest(raw) == diff, f"{role} diff ID mismatch")
            # Whole-layer allowlisting covers deleted files, modes and link targets.
            if role != "application":
                check(diff == baseline[i], f"{role} differs from k48g-oci.json")
            with tarfile.open(fileobj=io.BytesIO(raw)) as tar:
                entries = tar.getmembers()
                paths = sorted(m.name for m in entries)
                row = dict(role=role, blob=layer["digest"], diff_id=diff, entries=len(entries),
                           regular_files=sum(m.isfile() for m in entries))
                if role != "Debian":
                    row["paths"] = paths
                if role == "runtime":
                    for directory in ("etc/franzfer", "srv/franzfer/certs", "srv/franzfer/state",
                                      "srv/franzfer/exchange"):
                        node = tar.getmember(directory)
                        owner = 10001 if directory.endswith(("/state", "/exchange")) else 0
                        check(node.isdir() and node.uid == node.gid == owner and node.mode == 0o755,
                              "unexpected mount directory ownership or permissions")
                if role == "application":
                    check(paths == ["usr", "usr/bin", PROGRAM], "unexpected application paths")
                    for node in entries:
                        expected = (node.isfile() and node.mode == 0o555 if node.name == PROGRAM
                                    else node.isdir() and node.mode == 0o755)
                        check(expected and node.uid == node.gid == 0 and not node.pax_headers,
                              "unexpected application type, metadata or permissions")
                    binary = tar.extractfile(PROGRAM).read()
                    check(digest(binary) == expected_binary, "unexpected Franzfer binary")
                    row.update(binary_sha256=expected_binary, bytes=len(binary), mode="0555", owner="0:0")
                if role == "version check":
                    check(not entries, "version check wrote files")
                layers.append(row)
    return dict(result="PASS", image=image, index=index["digest"], platform="linux/amd64",
                manifest=platform["digest"], config=manifest["config"]["digest"],
                base=base, runtime_config=config["config"], layers=layers,
                policy="Debian and runtime match the complete uncompressed layers in k48g-oci.json. "
                       "Only two parent directories and the checked Franzfer executable may follow. "
                       "The final layer must be empty.",
                limits="Local static inspection only. The Debian inventory is represented by its layer digest. "
                       "BuildKit provenance was compared but no publisher signature was verified. "
                       "This does not test runtime mounts, shutdown, recovery, or the S3 variant.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", nargs="?", default="franzfer:k49-current")
    parser.add_argument("--binary", type=Path, help="Compare against a local build instead of k49-oci.json")
    args = parser.parse_args()
    if args.binary:
        expected = digest(args.binary.read_bytes())
    else:
        expected = "sha256:" + json.loads((EVIDENCE / "k49-oci.json").read_text())["manifest"][0].split()[0]
    print(json.dumps(audit(args.image, expected), indent=2))
