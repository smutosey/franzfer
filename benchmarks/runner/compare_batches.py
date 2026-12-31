"""Compare Kafka release binaries and capture budgets on an existing smokec broker."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import secrets

import matched


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--load", required=True, action="store_true")
    parser.add_argument("--trace", action="store_true", help="Capture per-phase timings in each trial directory")
    parser.add_argument("--dirty-inputs", action="store_true", help="Repeat the original unflushed input setup")
    parser.add_argument("cases", nargs="+", metavar="captureMiB[,prefetchKiB][,off]=executable")
    args = parser.parse_args()
    cases = []
    for case in args.cases:
        cap, path = case.split("=", 1)
        receipts = not cap.endswith(",off")
        cap = cap.removesuffix(",off")
        cap, _, prefetch = cap.partition(",")
        binary = Path(path)
        if int(cap) not in (16, 32, 64):
            parser.error("Expected a 16, 32 or 64 MiB capture budget")
        cases.append((int(cap), int(prefetch or "16384"), receipts, binary, sha256(binary.read_bytes()).hexdigest()))
    dest = matched.ROOT / ".local" / ("matched-" + secrets.token_hex(6))
    dest.mkdir()
    print(dest, flush=True)
    for i, (cap, prefetch, receipts, binary, digest) in enumerate(cases, 1):
        matched.check_space("many", True, False)
        label = f"{i}-{digest[:8]}-{cap}"
        settings = matched.standard_settings(cap)
        if prefetch != 16384:
            settings["kafka_prefetch_kib"] = prefetch
        if not receipts:
            settings["receipts"] = False
            label += "-off"
        row = matched.trial(dest, label, "many", "B", settings, True, 2, 1536,
                            executable=binary, trace=args.trace, sync_inputs=not args.dirty_inputs)
        with (dest/"results.jsonl").open("a", encoding="utf-8") as out:
            print(json.dumps(row), file=out)
        proof = "confirmed_including_warmup" if receipts else "published_including_warmup"
        if (row["binary_sha256"] != digest or not row["ok"] or row["digest_budget_exceeded"]
                or row["last_matching"] != 1000 or row[proof] != 1001
                or not receipts and (row["confirmed_including_warmup"] or row.get("pending_receipts_after_sample"))):
            raise RuntimeError(f"unverified {label}")
        matched.remove_trial_topic(row, "B")


if __name__ == "__main__":
    main()
