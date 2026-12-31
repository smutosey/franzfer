"""Shared, deterministic inputs for the legacy and both Franzfer runners."""
import argparse
import json
import math
from pathlib import Path
import shutil
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "acceptance"))
from observer import Observer, corpus, digest

# file count, bytes per file, timeout in seconds
SCENARIOS = {"smoke": (10, 1 << 20, 120),
             "small-1k": (1000, 10 * 1024, 1800),
             "small": (10000, 10 * 1024, 14400),
             "many": (1000, 1 << 20, 3600),
             "half": (500, 1 << 20, 1800),
             "large": (3, 1 << 30, 7200)}


def add_scenario(parser):
    parser.add_argument("--scenario", choices=SCENARIOS, default="smoke")
    parser.add_argument("--load", action="store_true", help="enable load tests; use small-1k routinely, small for rare 10k runs")


def add_options(parser):
    add_scenario(parser)
    parser.add_argument("--cache", type=Path, default=Path("/build/franzfer-inputs"))
    parser.add_argument("--seed", type=int, default=41)
    parser.add_argument("--timeout", type=float)


def resolve(parser, args):
    args.phase = "smoke" if args.scenario == "smoke" else "load"
    if args.phase == "load" and not args.load:
        parser.error("load testing requires --load")
    args.count, args.size, timeout = SCENARIOS[args.scenario]
    if args.timeout is None:
        args.timeout = timeout
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("timeout must be positive and finite")
    return args


def prepare(source, recipients, args):
    if args.scenario != "smoke" and not args.load:
        raise ValueError("load testing requires --load")
    source_name = "many" if args.scenario == "half" else args.scenario
    cache = args.cache / f"v1-{source_name}-{args.seed}"
    cache_count = SCENARIOS[source_name][0]
    cache.parent.mkdir(parents=True, exist_ok=True)
    if not cache.exists():
        with tempfile.TemporaryDirectory(dir=cache.parent) as tmp:
            new = Path(tmp) / "data"
            corpus(new, [], args.seed, [args.size] * cache_count)
            try:
                new.rename(cache)
            except OSError:
                if not cache.is_dir():
                    raise
    rows = [json.loads(s) for s in (cache / "manifest.jsonl").read_text().splitlines()]
    if len(rows) != cache_count:
        raise ValueError("invalid input count")
    rows = rows[:args.count]
    source.mkdir()
    with (source / "manifest.jsonl").open("x", encoding="utf-8") as manifest:
        for i, row in enumerate(rows):
            name = f"synthetic-{i:06d}.enc"
            if (row["id"], row["name"], row["size"], row["seed"]) != (i, name, args.size, args.seed):
                raise ValueError("incorrect cached manifest")
            target = source / name
            shutil.copyfile(cache / name, target)
            if digest(target) != (args.size, row["sha256"]):
                raise ValueError("damaged input " + name)
            row["recipients"] = list(recipients)
            manifest.write(json.dumps(row) + "\n")
    return rows


def check_inputs(args):
    """Warm the Linux input cache and exercise delivery detection without a broker."""
    from watch import watch

    args.cache.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.cache.parent) as tmp:
        root = Path(tmp)
        source = root / "source"
        out = root / "out"
        out.mkdir()
        rows = prepare(source, ["archive"], args)
        observer = Observer(rows, {"archive": out})
        with watch(observer, True) as scan:
            for i, row in enumerate(rows):
                observer.publish(row, source, out)
                if i % 100 == 99:
                    scan()
        result = observer.summary()
        if not result["ok"] or result["verified_bytes"] != args.count * args.size or result["files"] != args.count:
            raise RuntimeError("observer failed")
        # A changed file under an already observed final name is a duplicate.
        with watch(observer, True) as scan:
            (out / rows[0]["name"]).write_bytes(b"changed")
            scan()
        if observer.summary()["failures"] != ["duplicate"]:
            raise RuntimeError("duplicate was missed")
        print(json.dumps(dict(scenario=args.scenario, seed=args.seed, size=args.size,
                              files=result["files"], verified_bytes=result["verified_bytes"],
                              duplicate_detected=True, transport="observer-only")))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", required=True,
                        help="verify the selected corpus and duplicate detection on Linux")
    add_options(parser)
    args = resolve(parser, parser.parse_args())
    if sys.platform != "linux":
        parser.error("observer checks require Linux inotify")
    check_inputs(args)
