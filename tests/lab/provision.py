"""Provision Kafka and RustFS outside the agent. Probe only synthetic resources."""
import re
import secrets
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import (AclBinding, AclOperation, AclPermissionType,
    AdminClient, NewTopic, ResourcePatternType, ResourceType)


def kafka(profile, role):
    return {"bootstrap.servers": profile["bootstrap"], "security.protocol": "ssl",
            "ssl.ca.location": profile["ca"], "ssl.certificate.location": role["cert"],
            "ssl.key.location": role["key"], "log_level": 0}


def s3(profile, role):
    return boto3.client("s3", endpoint_url=profile["endpoint"], region_name=profile["region"],
                        verify=profile["ca"], aws_access_key_id=role["access_key"],
                        aws_secret_access_key=role["secret_key"],
                        config=Config(s3={"addressing_style": "path"}, connect_timeout=3,
                                      read_timeout=8, retries={"max_attempts": 1}, proxies={}))


def wait_ready(profile, admin):
    broker = AdminClient(kafka(profile, admin))
    storage = None if profile.get("kafka_only") else s3(profile, admin)
    for n in range(45):
        try:
            if storage is not None:
                storage.list_buckets()
            broker.list_topics(timeout=3)
            return
        except Exception:
            if n == 44:
                raise
            time.sleep(1)


def lab_route(profile):
    match = re.fullmatch(r"franzfer\.v1\.data\.([a-z][a-z0-9_-]{0,62})", profile["topic"])
    if not match or any(profile["roles"][r]["group"] != f"franzfer.v1.{match[1]}.{r}" for r in ("archive", "crypto")):
        raise ValueError("unexpected lab route or groups")
    return match[1]


def receipt(role, route):
    return f"franzfer.v1.receipt.{route}." + role


def committed(consumer, parts):
    for attempt in range(10):
        try:
            return consumer.committed(parts, timeout=15)
        except KafkaException as error:
            if attempt == 9 or error.args[0].code() not in (
                KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                KafkaError.COORDINATOR_NOT_AVAILABLE,
            ):
                raise
            time.sleep(1)


def provision(p, root):
    s = s3(p, root)
    if p["bucket"] not in [b["Name"] for b in s.list_buckets()["Buckets"]]:
        s.create_bucket(Bucket=p["bucket"])
    s.put_bucket_versioning(Bucket=p["bucket"], VersioningConfiguration={"Status": "Enabled"})
    provision_route(p, root, lab_route(p))


def provision_route(p, root, route, *, initialize_offsets=True, receipts=True):
    admin = AdminClient(kafka(p, root))
    replay = {r: f"franzfer.v1.replay.{route}." + r for r in ("archive", "crypto")}
    reads = {"gateway": [receipt(r, route) for r in replay] if receipts else []}
    reads.update({r: [p["topic"], replay[r]] for r in replay})
    writes = {"gateway": [p["topic"], *replay.values()]}
    writes.update({r: [receipt(r, route)] if receipts else [] for r in replay})
    topics = [t for ts in writes.values() for t in ts]
    existing = admin.list_topics(timeout=10).topics
    new = [NewTopic(t, p["partitions"], 1, config={"cleanup.policy": "delete",
           "retention.ms": "86400000", "min.insync.replicas": "1"}) for t in topics if t not in existing]
    if new:
        for future in admin.create_topics(new, request_timeout=15).values():
            future.result()
    grants = []
    for r in reads:
        role = p["roles"][r]
        def grant(resource, name, op):
            grants.append(AclBinding(resource, name, ResourcePatternType.LITERAL,
                                     "User:CN=" + r, "*", op, AclPermissionType.ALLOW))
        if reads[r]:
            grant(ResourceType.GROUP, role["group"], AclOperation.READ)
        for t in reads[r]:
            grant(ResourceType.TOPIC, t, AclOperation.READ)
        for t in writes[r]:
            grant(ResourceType.TOPIC, t, AclOperation.WRITE)
        if not initialize_offsets or not reads[r]:
            continue
        consumer = Consumer({**kafka(p, root), "group.id": role["group"],
                             "enable.auto.commit": False, "allow.auto.create.topics": False})
        try:
            parts = [TopicPartition(t, i) for t in reads[r] for i in range(p["partitions"])]
            for attempt in range(5):
                # The controller may acknowledge creation before the coordinator
                # sees the new partitions. Re-read after any partial success.
                try:
                    offsets = committed(consumer, parts)
                    for pos in offsets:
                        if pos.error:
                            raise KafkaException(pos.error)
                    missing = [TopicPartition(x.topic, x.partition, 0) for x in offsets if x.offset < 0]
                    if missing:
                        for pos in consumer.commit(offsets=missing, asynchronous=False):
                            if pos.error:
                                raise KafkaException(pos.error)
                    break
                except KafkaException as error:
                    if attempt == 4 or error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                        raise
                    time.sleep(1)
        finally:
            consumer.close()
    for future in admin.create_acls(grants, request_timeout=15).values():
        future.result()


def probe(p, root):
    roles = p["roles"]
    for role in ("archive", "crypto"):
        reader = Consumer({**kafka(p, roles[role]), "group.id": roles[role]["group"],
                           "enable.auto.commit": False})
        try:
            check = committed(reader, [TopicPartition(p["topic"], i)
                                      for i in range(p["partitions"])])
            if any(tp.error or tp.offset < 0 for tp in check):
                raise RuntimeError("missing group position")
        finally:
            reader.close()
    wrong = Producer({**kafka(p, roles["archive"]), "message.timeout.ms": 10000})
    errors = []
    route = lab_route(p)
    wrong.produce(receipt("crypto", route), value=b"forbidden-lab-probe",
                  on_delivery=lambda err, msg: errors.append(err.code() if err else 0))
    wrong.flush(15)
    if errors != [KafkaError.TOPIC_AUTHORIZATION_FAILED]:
        raise RuntimeError(f"expected topic authorization denial, got {errors}")
    print("Kafka mTLS, both groups, cross-recipient receipt denied")
    if p.get("kafka_only"):
        return
    s = s3(p, root)
    b = p["bucket"]
    if s.get_bucket_versioning(Bucket=b).get("Status") != "Enabled":
        raise RuntimeError("bucket has no versioning")
    key = f"lab/{route}/gateway/" + secrets.token_hex(16)
    payload = secrets.token_bytes(128)
    obj = {"Bucket": b, "Key": key}
    version = s3(p, roles["gateway"]).put_object(**obj, Body=payload)["VersionId"]
    if not version or version == "null":
        raise RuntimeError("no object version")
    obj["VersionId"] = version
    for role in ("archive", "crypto"):
        reader = s3(p, roles[role])
        if reader.get_object(**obj)["Body"].read() != payload:
            raise RuntimeError("wrong bytes")
        try:
            reader.delete_object(**obj)
        except ClientError as error:
            if error.response["Error"]["Code"] != "AccessDenied":
                raise
        else:
            raise RuntimeError("ordinary recipient deleted a version")
    s3(p, roles["cleanup"]).delete_object(**obj)
    print("S3 TLS, PUT, GET version, deletion denied to both readers, cleanup role OK")
