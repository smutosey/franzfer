"""Read-only Kafka policy checks for existing smokec replay_control routes."""
import argparse
import json
import re
import tomllib
from pathlib import Path

from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType

import matched
from provision import kafka, receipt
from replay_control import ROLES, check


def verify(row, partitions, batch_bytes, retention_ms, min_isr):
    check(row["partitions"] == partitions, "partition count")
    check(row["cleanup.policy"] == "delete", "compaction or unknown cleanup policy")
    check(row["retention.ms"] == -1 or row["retention.ms"] >= retention_ms, "time retention")
    check(row["retention.bytes"] == -1, "size cap may invalidate replay horizon")
    check(row["max.message.bytes"] >= batch_bytes, "batch budget")
    check(min_isr <= row["min.insync.replicas"] <= row["smallest_isr"], "insufficient ISR")


def main(args):
    route = json.loads(args.result.read_text(encoding="utf-8-sig"))["route"]
    lab = json.loads((matched.LAB / "profile.json").read_text())
    check(lab["run_id"] == "smokec" and re.fullmatch("ipc[0-9a-f]{16}", route)
          and re.fullmatch(r"127\.0\.0\.1:[0-9]+", lab["bootstrap"]), "expected smokec route")
    sample = tomllib.loads((matched.ROOT / "deploy/examples/franzfer.toml").read_text())
    # Mirror options.rs for the single-record budget. Require an explicit
    # allowance for the full batch, including framing and any compression.
    check(args.batch_bytes > sample["max_record_bytes"] + 16 + 5*5 + 10 + 1,
          "batch budget leaves no room for framing")
    check(min(args.min_isr, args.retention_ms) > 0, "positive policy thresholds required")
    admin = json.loads((matched.LAB / "admin/root.json").read_text())
    client = AdminClient({**kafka(lab, admin), "allow.auto.create.topics": False})
    topics = [f"franzfer.v1.data.{route}", *(f"franzfer.v1.replay.{route}.{r}" for r in ROLES),
              *(receipt(r, route) for r in ROLES)]
    metadata = client.list_topics(timeout=10).topics
    check(all(t in metadata and not metadata[t].error for t in topics), "topic unavailable")
    requests = [ConfigResource(ResourceType.TOPIC, t) for t in topics]
    configs = client.describe_configs(requests, request_timeout=10)
    rows = {}
    for resource, future in configs.items():
        parts = metadata[resource.name].partitions
        check(parts and all(not p.error and p.leader in p.isrs for p in parts.values()),
              "partition unavailable")
        cfg = future.result()
        row = dict(partitions=len(parts), smallest_isr=min(len(p.isrs) for p in parts.values()))
        row["cleanup.policy"] = cfg["cleanup.policy"].value
        for key in ["max.message.bytes", "retention.ms", "retention.bytes", "min.insync.replicas"]:
            row[key] = int(cfg[key].value)
        verify(row, lab["partitions"], args.batch_bytes, args.retention_ms, args.min_isr)
        rows[resource.name] = row
    check(set(rows) == set(topics), "missing description")
    print(json.dumps(dict(route=route, topics=rows, min_isr=args.min_isr,
                          max_record_bytes=sample["max_record_bytes"], batch_bytes=args.batch_bytes,
                          retention_ms=args.retention_ms, write_probe=False), indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result", type=Path)
    parser.add_argument("--batch-bytes", type=int, required=True)
    parser.add_argument("--retention-ms", type=int, required=True)
    parser.add_argument("--min-isr", type=int, required=True)
    main(parser.parse_args())
