"""Streaming deterministic synthetic files and an independent manifest, Python 3."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "acceptance"))
from observer import write_sample


def generate(folder, seed, sizes):
    if not sizes or any(n < 0 for n in sizes):
        raise ValueError("specify nonnegative file sizes in bytes")
    folder.mkdir(parents=True, exist_ok=False)
    (folder / "input").mkdir()
    with (folder / "manifest.jsonl").open("x", encoding="utf-8", newline="\n") as log:
        for index, size in enumerate(sizes):
            name = f"synthetic-{index:06d}.enc"
            tmp = folder / (name + ".part")
            sha = write_sample(tmp, seed, index, size)
            log.write(json.dumps(dict(seed=seed, name=name, size=size, sha256=sha,
                                      recipients=["archive", "crypto"])) + "\n")
            log.flush()
            tmp.rename(folder / "input" / name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("--seed", type=int, default=41)
    parser.add_argument("--sizes", type=int, nargs="+", default=[0, 1, 524287, 524288, 524289, 8388608, 16777216])
    args = parser.parse_args()
    generate(args.folder, args.seed, args.sizes)
