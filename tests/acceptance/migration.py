"""R7.3 offline file and application ledger rehearsal. No clients or network."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

from observer import corpus, digest


ROLES = ("archive", "audit")
TOPICS = {"legacy": "legacy.synthetic.files", "franzfer": "franzfer.v1.data.synthetic"}
GROUPS = {"legacy": "legacy.synthetic.", "franzfer": "franzfer.v1.synthetic."}
EXPECTED = Path(__file__).with_name("migration.expected.json")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def copy_new(source, target):
    require(not target.exists(), "would replace a file")
    copyfile(source, target)
    require(not source.samefile(target) and digest(source) == digest(target), "bad independent copy")
    return target


def reserve(root, route):
    for subdir in ("in", "claimed", *ROLES):
        (root / route / subdir).mkdir(parents=True)


def shadow(root, originals):
    """Keep both shadow outputs entirely outside the mock application."""
    for route in TOPICS:
        reserve(root, route)
        for src in originals:
            copy_new(src, root / route / "in" / src.name)
    observed = {}
    for route in TOPICS:
        for src in originals:
            claimed = root / route / "claimed" / src.name
            (root / route / "in" / src.name).rename(claimed)
            for role in ROLES:
                target = copy_new(claimed, root / route / role / src.name)
                require(digest(target) == digest(src), "shadow digest mismatch")
        observed[route] = {r: len(list((root / route / r).iterdir())) for r in ROLES}
        require(all(n == len(originals) for n in observed[route].values()), "incomplete shadow")
    for src in originals:
        for role in ROLES:
            left, right = [root / route / role / src.name for route in TOPICS]
            require(not left.samefile(right) and digest(left) == digest(right), "shadow mismatch")
    return observed


def reconcile(source, output, ack, attempted):
    if not attempted and not output.exists() and ack is None:
        return "not_started"
    if not output.is_file():
        return "missing_output"
    if digest(output) != digest(source):
        return "wrong_digest"
    if ack != digest(source):
        return "no_application_ack"
    return "confirmed"


def rehearse(root):
    # First three originals use the A passport's seed and sizes. IDs 2 and 3
    # deliberately have equal bytes but independent names and ownership.
    raw = root / "synthetic"
    rows = corpus(raw, ROLES, 41, [1_048_576] * 3 + [37, 71, 133, 257])
    originals = []
    for i, row in enumerate(rows):
        src = raw / row["name"]
        require(digest(src) == (row["size"], row["sha256"]), "invalid corpus")
        originals.append(src)
        if i == 2:
            originals.append(copy_new(src, raw / "same-bytes-new-id.enc"))
    report = {
        "scope": "offline file mock only; no Kafka offsets or client executions",
        "routes": {r: {"topic_label": TOPICS[r], "group_labels": [GROUPS[r] + s for s in ROLES]}
                   for r in TOPICS},
        "originals": [dict(id=i, name=p.name, size=digest(p)[0], sha256=digest(p)[1])
                      for i, p in enumerate(originals)],
        "shadow": shadow(root / "shadow", originals),
    }
    work = root / "switch"
    for route in TOPICS:
        reserve(work, route)
    owner, attempts, application = {}, Counter(), {}
    active, frozen = "legacy", False

    def admit(i):
        if frozen:
            return False
        require(active and i not in owner, "duplicate owner or closed ingress")
        owner[i] = active
        src = originals[i]
        copy_new(src, work / active / "in" / src.name)
        return True

    def send(i, fault=None):
        require(active and owner[i] == active, "inactive or wrong owner")
        route = work / active
        src = originals[i]
        claimed = route / "claimed" / src.name
        require(not claimed.exists(), "duplicate claim")
        (route / "in" / src.name).rename(claimed)
        for role in ROLES:
            key = i, role
            if role == "audit" and fault == "partial":
                continue
            attempts[key] += 1
            target = copy_new(claimed, route / role / src.name)
            if role == "audit" and fault:
                if fault == "corrupt":
                    data = bytearray(target.read_bytes())
                    data[0] ^= 1
                    target.write_bytes(data)
                elif fault == "missing":
                    target.rename(root / "unattributed-pickup")
                else:
                    require(fault == "unacknowledged", "unknown fault")
                continue
            require(key not in application, "duplicate application acknowledgement")
            application[key] = digest(target)

    def status(i, role):
        key = i, role
        src = originals[i]
        return reconcile(src, work / owner[i] / role / src.name, application.get(key), attempts[key])

    def snapshot(route):
        require(active is None and frozen, "scanner or intake still active")
        return dict(utc=datetime.now(timezone.utc).isoformat(), stopped=route,
                    last_admitted=max(owner), waiting=sorted(p.name for p in (work / route / "in").iterdir()),
                    claimed=sorted(p.name for p in (work / route / "claimed").iterdir()),
                    registry={str(i): {r: status(i, r) for r in ROLES} for i in owner})

    admit(0)
    send(0)
    admit(1)
    # Freeze input. The first new original is held outside both scanners.
    frozen = True
    require(not admit(2) and 2 not in owner, "new intake during drain")
    held = copy_new(originals[2], root / "held.enc")
    require(any((work / active / "in").iterdir()), "no old queue to drain")
    send(1)
    active = None
    cutover = report["cutover"] = snapshot("legacy")
    require(not cutover["waiting"] and all(status(i, r) == "confirmed" for i in owner for r in ROLES),
            "old queue or application is not reconciled")
    require(digest(held) == digest(originals[2]), "held original changed")
    active, frozen = "franzfer", False
    for i in range(2, len(originals)):
        admit(i)
    send(2)
    # ID 3 stays untouched in the stopped route's input.
    for i, fault in enumerate(("partial", "unacknowledged", "corrupt", "missing"), 4):
        send(i, fault)
    frozen = True
    active = None
    rollback = report["rollback"] = snapshot("franzfer")
    retry, isolated = [], []
    for i, route in owner.items():
        if route != "franzfer":
            continue
        states = [status(i, r) for r in ROLES]
        src = originals[i]
        waiting = work / route / "in" / src.name
        if (all(s == "not_started" for s in states) and waiting.is_file()
                and digest(waiting) == digest(src) and not (work / route / "claimed" / src.name).exists()):
            waiting.rename(root / f"retired-{i}.enc")
            owner[i] = "legacy"
            retry.append(i)
        elif any(s != "confirmed" for s in states):
            isolated.append(i)
    require(retry == [3] and isolated == [4, 5, 6, 7], "unsafe rollback selection")
    require(not any((work / "franzfer" / "in").iterdir()), "unfenced previous input")
    rollback.update(reassigned=retry, blocked_broadcast=isolated)
    active = "legacy"
    for i in retry:
        src = originals[i]
        copy_new(src, work / active / "in" / src.name)
        send(i)
    active = None
    pairs = []
    for i, src in enumerate(originals):
        expected = report["originals"][i]
        require(digest(src) == (expected["size"], expected["sha256"]), "original changed")
        for role in ROLES:
            state = status(i, role)
            require(attempts[i, role] <= 1, "duplicate attempt")
            if state != "confirmed":
                require(i in isolated, "unexplained omission")
            pair = dict(id=i, recipient=role, owner=owner[i], attempts=attempts[i, role],
                        evidence=state, outcome="confirmed" if state == "confirmed" else "uncertain")
            if state == "wrong_digest":
                pair["observed_size"], pair["observed_sha256"] = digest(work / owner[i] / role / src.name)
            pairs.append(pair)
    report["pairs"] = pairs
    report["uncertain"] = {p["id"]: p["evidence"] for p in pairs if p["outcome"] == "uncertain"}
    require(report["uncertain"] == {4: "not_started", 5: "no_application_ack",
                                     6: "wrong_digest", 7: "missing_output"}, "fault not isolated")
    report["totals"] = dict(Counter(p["outcome"] for p in pairs))
    require(report["totals"]["confirmed"] == len(application), "ledger mismatch")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true", help="compare against the checked-in fixture")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="franzfer-migration-") as tmp:
        result = rehearse(Path(tmp))
    if not args.verify:
        print(json.dumps(result, indent=2))
        return
    times = [datetime.fromisoformat(result[k].pop("utc")) for k in ("cutover", "rollback")]
    require(all(t.tzinfo == timezone.utc for t in times) and times[0] <= times[1], "bad UTC boundary")
    expected = json.loads(EXPECTED.read_text(encoding="utf-8"))
    require(json.loads(json.dumps(result)) == expected, "migration result changed")
    print("R7.3 offline rehearsal verified", result["totals"])


if __name__ == "__main__":
    main()
