"""Read back one retained S3 benchmark transfer without rerunning the workload.

Mount the matched.py trial directory (1-C) read-only at /result, the same
smokec configuration and build as matched_worker, and use the smokec network.
"""
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from run import configure
from observer import digest


def main():
    trial = Path("/result")
    result = json.loads((trial/"summary.json").read_text())
    if result["variant"] != "C" or not result["ok"]:
        raise ValueError("need a verified S3 benchmark")
    manifest = [json.loads(line) for line in (trial/"manifest.jsonl").read_text().splitlines()]
    ids = re.findall(r"^delivered ([0-9a-f]{32})$", (trial/"archive.log").read_text(), re.M)
    if len(ids) != 1 + len(manifest):
        raise ValueError("missing delivery ID or warmup")
    transfer = ids[-1]
    lab = json.loads(Path("/work/.local/lab/smokec/linux.json").read_text())
    lab["route"] = result["run"]
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        binary = root/"franzfer"
        shutil.copy2("/build/release/franzfer", binary)
        cmd, env, _ = configure(lab, root, "archive", "C", ["archive"], False)
        target = root/"restored"
        subprocess.run(cmd+["refetch", "--transfer", transfer, "--directory", str(target)],
                       env=env, check=True, stdout=subprocess.DEVNULL, timeout=330)
        size, sha = digest(target/(transfer+".bin"))
        found = [m for m in manifest if (m["size"],m["sha256"]) == (size,sha)]
        if len(found) != 1:
            raise ValueError("S3 recovery does not match exactly one measured input")
        print(json.dumps(dict(route=lab["route"],transfer=transfer,source=found[0],
                              recovered=dict(size=size,sha256=sha),
                              binary_sha256=digest(binary)[1]),indent=2))


if __name__ == "__main__":
    main()
