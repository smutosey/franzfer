"""Stopped Franzfer state + exchange. No network, no SQL writes, no automatic cutover."""
import argparse
from contextlib import ExitStack, closing
import hashlib
from itertools import groupby
import json
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import re
import shutil
import sqlite3
import stat
import sys


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def plain(path):
    meta = path.lstat()
    require(not path.is_symlink() and not (getattr(meta, "st_file_attributes", 0)
            & stat.FILE_ATTRIBUTE_REPARSE_POINT), "link or reparse point")
    if stat.S_ISDIR(meta.st_mode):
        return True
    require(stat.S_ISREG(meta.st_mode) and meta.st_nlink == 1, "unsupported or linked file")
    return False


def digest(path):
    require(not plain(path), "expected regular file")
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def lock(stack, folder):
    # The agent uses File::try_lock on this file. Never create a missing lock.
    path = folder / ".franzfer.lock"
    require(not plain(path), "invalid lock")
    handle = stack.enter_context(path.open("r+b"))
    if os.name == "nt":
        import msvcrt
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


def check_handoffs(db):
    # Validate the stage independently of the payload inventory. A surviving
    # file must not make an invalid pickup or contradictory receipt acceptable.
    conflict = db.execute("""
        SELECT 1 FROM outbox o JOIN inbox i ON i.id=o.inbox_id
        WHERE i.stage IN ('DELIVERED','ARCHIVED') AND o.stage='UNCERTAIN' LIMIT 1
    """).fetchone()
    require(conflict is None, "delivery contradicts UNCERTAIN receipt")
    one, two = (n.to_bytes(8, "big") for n in (1, 2))
    for row in db.execute("""
        SELECT id, transfer, publication, seq, path, output, name FROM inbox
        WHERE stage='EXTERNAL_PICKUP'
    """):
        inbox, transfer, publication, seq, path, output, name = row
        # A restored tree may be inspected on a different OS and under another root.
        require(path == "" and output and any(
            dst.is_absolute() and ".." not in dst.parts and dst.name == name
            for dst in (PurePosixPath(output), PureWindowsPath(output))
        ), "invalid external pickup path")
        events = db.execute("""
            SELECT seq, stage, publication FROM outbox WHERE inbox_id=? ORDER BY seq LIMIT 3
        """, (inbox,)).fetchall()
        require(seq == two and len(transfer) == len(publication) == 16
                and events == [(one, "READY", publication), (two, "UNCERTAIN", publication)],
                "invalid external pickup receipt chain")
        audit = db.execute("""
            SELECT operation, result, actor FROM audit WHERE subject=? LIMIT 2
        """, (transfer,)).fetchall()
        require(len(audit) == 1 and audit[0][1] == "OK" and audit[0][2].strip()
                and re.fullmatch(r"pickup/[0-9A-F]{64}/[a-z][a-z0-9_-]{0,62}", audit[0][0]),
                "invalid external pickup audit")


def retirements(db, schema):
    rows = db.execute("""
        SELECT subject, operation, actor, result, observed FROM audit
        WHERE subject IN (SELECT subject FROM audit WHERE operation LIKE 'retire/%')
        ORDER BY subject, id
    """)
    retired = {}
    for transfer, records in groupby(rows, lambda row: row[0]):
        pair = list(records)
        require(schema >= 3 and len(transfer) == 16 and len(pair) == 2
                and pair[0][1:3] == pair[1][1:3] and pair[0][2].strip()
                and (pair[0][3], pair[1][3]) == ("STARTED", "OK")
                and len(pair[0][4]) == len(pair[1][4]) == 8,
                "incomplete or conflicting retirement audit")
        match = re.fullmatch(r"retire/([1-9][0-9]{0,19})/([^\x00-\x1f\x7f-\x9f]+)", pair[0][1])
        require(match and match[2].strip() and len(match[2].encode()) <= 128
                and int(match[1]) <= int.from_bytes(pair[0][4], "big"), "invalid retirement operation")
        retired[transfer] = int(match[1])
    return retired


def receipt_partitions(db):
    # Schema 3 and later store the route digest only. Infer the registered recipients
    # from the sender's receipt topics, independently of received_events.
    positions = {}
    clusters = set()
    for cluster, group, topic, part, generation, committed, ack in db.execute("""
        SELECT cluster, consumer_group, topic, partition, generation, committed, broker_ack_seen
        FROM positions
    """):
        clusters.add(cluster)
        require(len(generation) == 8 and generation > bytes(8), "invalid receipt generation")
        positions.setdefault((group, topic), {})[part] = committed > 0 and ack == 1
    require(len(clusters) == 1 and positions, "missing or ambiguous receipt positions")
    count = len(next(iter(positions.values())))
    require(all(len(parts) == count and min(parts) == 0 and max(parts) == count - 1
                for parts in positions.values()), "incomplete receipt positions")
    return positions, count


def kafka_plan(raw, error):
    # send::Plan uses u64, i32, bool and u32, in this serialization order.
    fields = re.fullmatch(rb'{"created":(0|[1-9][0-9]{0,19}),"partition":(0|[1-9][0-9]{0,9}),'
                          rb'"object":false,"chunk":([1-9][0-9]{0,9})}', raw)
    require(fields and int(fields[1]) < 2**64 and int(fields[2]) < 2**31
            and int(fields[3]) < 2**32, error)
    return tuple(map(int, fields.groups()))


def original_geometry(raw):
    # prepare_snapshot deserializes the original. Only the pending plan is
    # reserialized and compared byte for byte by durable_replay::restore.
    error = "invalid pending replay original plan"

    def unique_fields(pairs):
        fields = dict(pairs)
        require(len(fields) == len(pairs), error)
        return fields

    try:
        plan = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError) as exc:
        raise ValueError(error) from exc
    require(isinstance(plan, dict), error)
    fields = {k: plan.get(k) for k in ("created", "partition", "object", "chunk")}
    return kafka_plan(json.dumps(fields, separators=(",", ":")).encode(), error)[1:]


def check_pending_replay(db, live_root):
    # A replay can exist on a sender without a receipt subscription. Its
    # original publication supplies the partition and chunk size in that case.
    row = db.execute("""
        SELECT p.request, p.plan, r.recipient, t.id, t.spool, original.plan,
               t.stage='PUBLISHED' AND length(t.id)=16 AND length(t.revision)=8
               AND length(t.digest)=32 AND length(t.size)=8 AND length(route.digest)=32
               AND length(p.publication)=16 AND length(original.id)=16 AND original.confirmed=1
               AND NOT EXISTS (SELECT 1 FROM publications WHERE id=p.publication)
        FROM pending_replay p
        LEFT JOIN replays r ON r.id=p.publication
        LEFT JOIN transfers t ON t.id=r.transfer
        LEFT JOIN routes route ON route.route=t.route AND route.revision=t.revision
        LEFT JOIN publications original ON original.transfer=t.id AND original.target=''
    """).fetchone()
    if row is None:
        return
    request, plan, recipient, transfer, spool, original, valid = row
    require(valid and re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", recipient),
            "invalid pending replay publication")
    audit = db.execute("SELECT operation, result, actor, observed FROM audit WHERE subject=?",
                       (request,)).fetchmany(2)
    require(len(audit) == 1, "invalid pending replay audit count")
    operation, result, actor, observed = audit[0]
    prefix = f"retry/{transfer.hex()}/{recipient}/"
    reason = operation.removeprefix(prefix)
    require(result == "STARTED" and actor.strip() and len(observed) == 8
            and operation.startswith(prefix) and 1 <= len(reason.encode()) <= 128
            and not re.search(r"[\x00-\x1f\x7f-\x9f]", reason), "invalid pending replay audit")
    name = transfer.hex() + ".bin"
    path = PureWindowsPath(spool)
    require((path.is_absolute() or PurePosixPath(spool).is_absolute())
            and path.parts[-2:] == ("spool", name) and ".." not in path.parts
            and (live_root is None or Path(spool) == live_root / "state/spool" / name),
            "invalid pending replay spool path")
    # Retry timestamps differ. Only the original geometry must be reused.
    error = "invalid pending replay plan"
    require(kafka_plan(plan, error)[1:] == original_geometry(original), error)


def check_retirement(db, transfer, cutoff, positions, count):
    row = db.execute("""
        SELECT t.route, t.sender, p.id, p.plan FROM transfers t
        JOIN routes r ON r.route=t.route AND r.revision=t.revision
        JOIN publications p ON p.transfer=t.id AND p.target=''
        WHERE t.id=? AND t.stage='PUBLISHED' AND p.confirmed=1 AND length(p.id)=16
          AND length(t.digest)=32 AND length(t.size)=8 AND length(t.revision)=8 AND length(r.digest)=32
          AND NOT EXISTS (SELECT 1 FROM publications WHERE transfer=t.id AND target<>'')
          AND NOT EXISTS (SELECT 1 FROM uploads WHERE publication=p.id)
          AND NOT EXISTS (SELECT 1 FROM replays WHERE transfer=t.id)
          AND NOT EXISTS (SELECT 1 FROM incidents WHERE context IN (t.id,p.id)
              OR context IN (SELECT event FROM received_events WHERE transfer=t.id))
    """, (transfer,)).fetchone()
    require(row, "invalid retired publication")
    route, sender, publication, plan = row
    # Match the canonical send::Plan accepted by retention::verify_files.
    part = int.from_bytes(transfer[:4], "big") % count
    created, partition, _ = kafka_plan(plan, "invalid retired Kafka plan")
    require(created < cutoff and partition == part, "invalid retired Kafka plan")
    stages = {}
    before = cutoff.to_bytes(8, "big")
    for event, original, recipient, seq, stage, reason, created, observed in db.execute("""
        SELECT event, publication, recipient, seq, stage, reason, created, observed
        FROM received_events WHERE transfer=? ORDER BY recipient, seq
    """, (transfer,)):
        require(len(event) == 16 and original == publication and reason == 0
                and len(seq) == len(created) == len(observed) == 8 and seq > bytes(8)
                and created < before and observed < before and stage in (1, 2, 3)
                and stage >= stages.get(recipient, 0)
                and re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", recipient),
                "invalid retirement receipt")
        stages[recipient] = stage
    group = f"franzfer.v1.receipts.{route}.{sender}"
    require(len(stages) == len(positions) and all(
        stage in (2, 3) and positions.get((group, f"franzfer.v1.receipt.{route}.{recipient}"), {}).get(part)
        for recipient, stage in stages.items()), "incomplete retirement receipts")


def inspect(root, identity, live=False):
    files, folders = {}, []
    for name in ("state", "exchange"):
        branch = root / name
        require(plain(branch), "expected directory")
        queue = [branch]
        while queue:
            folder = queue.pop()
            folders.append(folder.relative_to(root).as_posix())
            for path in folder.iterdir():
                if live and path == branch / ".franzfer.lock":
                    continue
                if plain(path):
                    queue.append(path)
                else:
                    require(path.name != ".franzfer.lock", "unexpected lock")
                    files[path.relative_to(root).as_posix()] = digest(path)
    require({"state/spool", "state/inbox", "state/stage"}.issubset(folders),
            "missing state directories")
    require("state/journal.sqlite" in files, "journal missing")
    for suffix in ("-wal", "-journal", "-shm"):
        require("state/journal.sqlite" + suffix not in files,
                "journal side files present, clean shutdown/checkpoint required")
    uri = (root / "state/journal.sqlite").as_uri() + "?immutable=1&mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "journal corrupt")
        require(db.execute("PRAGMA foreign_key_check").fetchone() is None, "foreign key mismatch")
        schema = db.execute("PRAGMA user_version").fetchone()[0]
        require(schema in (1, 2, 3, 4, 5), "unsupported journal schema")
        require(db.execute("SELECT id FROM storage WHERE singleton=1").fetchone()
                == (identity,), "wrong storage ID")
        if schema >= 4:
            check_pending_replay(db, root if live else None)
        if schema >= 5 and db.execute("SELECT 1 FROM verified_original LIMIT 1").fetchone():
            # The first delivery was a targeted retry. The later original
            # may never reuse an inbox identity or a receipt publication.
            conflict = db.execute("""
                SELECT 1 FROM verified_original v JOIN inbox i USING(publication)
                UNION ALL
                SELECT 1 FROM verified_original v JOIN outbox o USING(publication)
                LIMIT 1
            """).fetchone()
            require(conflict is None, "conflicting verified original")
        check_handoffs(db)
        retired = retirements(db, schema)
        if retired:
            positions, count = receipt_partitions(db)
        for table, field, directory in (("transfers", "spool", "spool"), ("inbox", "path", "inbox")):
            query = f"SELECT id, {field}, size, digest FROM {table}"
            if table == "inbox":
                query += """ WHERE NOT (path='' AND output IS NOT NULL AND output<>''
                    AND stage IN ('DELIVERED','EXTERNAL_PICKUP'))"""
            for record_id, path, size, checksum in db.execute(query):
                if table == "transfers" and record_id in retired:
                    name = record_id.hex() + ".bin"
                    require(PureWindowsPath(path).parts[-2:] == ("spool", name)
                            and ".." not in PureWindowsPath(path).parts
                            and not os.path.lexists(root / "state/spool" / name),
                            "invalid or surviving retired spool")
                    check_retirement(db, record_id, retired.pop(record_id), positions, count)
                    continue
                if table == "transfers" and checksum is None and size is None:
                    # An interrupted capture needs explicit reconciliation before migration.
                    raise ValueError("unresolved transfer intent")
                key = "state/" + directory + "/" + Path(path).name
                require(files.get(key) == checksum.hex(), "referenced data missing or corrupted")
                require((root / key).stat().st_size == int.from_bytes(size, "big"), "wrong file size")
        require(not retired, "unknown retirement subject")
        for transfer, checksum in db.execute("SELECT transfer,digest FROM inbox WHERE stage='ARCHIVED'"):
            require(len(transfer) == 16 and files.get(f"state/archive/{transfer.hex()}.bin") == checksum.hex(),
                    "missing or corrupt local archive")
    return {"format": 1, "storage_id": identity, "schema": schema,
            "folders": sorted(folders), "sha256": files}


def copy_data(source, target, info):
    target.mkdir(mode=0o700, exist_ok=False)
    for folder in info["folders"]:
        (target / folder).mkdir(mode=0o700)
    for name, expected in info["sha256"].items():
        src = source / name
        require(not plain(src), "not a regular file")
        with src.open("rb") as inp, (target / name).open("xb") as out:
            shutil.copyfileobj(inp, out, length=1024 * 1024)
            out.flush()
            os.fsync(out.fileno())
        require(digest(target / name) == expected, "copy verification failed")


def verify(source, identity, authorized_hash):
    manifest = source / "manifest.json"
    require(digest(manifest) == authorized_hash.lower(), "manifest SHA-256 mismatch")
    # Inventory from the filesystem, never use untrusted JSON as a source of paths.
    info = inspect(source, identity)
    require(json.loads(manifest.read_bytes()) == info, "snapshot inventory mismatch")
    return info


def execute(command, source, target, identity, authorized_hash=None):
    require(identity.strip(), "empty storage ID")
    source = source.absolute()
    require(source.resolve(strict=True) == source and plain(source), "invalid source root")
    if target is not None:
        target = target.absolute()
        require(target.resolve() == target and not os.path.lexists(target),
                "destination must be new and free of links")
        require(not target.is_relative_to(source) and not source.is_relative_to(target),
                "source and destination overlap")
    if command == "backup":
        with ExitStack() as stack:
            for name in ("state", "exchange"):
                require(plain(source / name), "bad source directory")
                lock(stack, source / name)
            info = inspect(source, identity, live=True)
            copy_data(source, target, info)
            require(info == inspect(source, identity, live=True), "source changed during copy")
            require(info == inspect(target, identity), "copied inventory mismatch")
            manifest = target / "manifest.json"
            with manifest.open("xb") as out:
                out.write(json.dumps(info, sort_keys=True, indent=2).encode("utf-8"))
                out.flush()
                os.fsync(out.fileno())
            return digest(manifest)
    info = verify(source, identity, authorized_hash)
    if command == "restore":
        copy_data(source, target, info)
        require(info == inspect(target, identity), "restored inventory mismatch")
    return authorized_hash


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("backup", "verify", "restore"):
        p = sub.add_parser(command)
        p.add_argument("source", type=Path)
        if command != "verify":
            p.add_argument("target", type=Path)
        p.add_argument("--storage-id", required=True)
        if command != "backup":
            p.add_argument("--sha256", required=True)
    args = parser.parse_args()
    checksum = execute(args.command, args.source, getattr(args, "target", None),
                       args.storage_id, getattr(args, "sha256", None))
    print("PASS", args.command, "manifest SHA-256", checksum)


if __name__ == "__main__":
    try:
        main()
    except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError) as error:
        sys.exit(f"FAIL {error}")
