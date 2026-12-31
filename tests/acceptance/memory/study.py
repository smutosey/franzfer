"""Linux GNU only. Requires the diagnostic image built by memory/build.sh."""
import json
import time

# Requests are serviced at the main poll boundary on each instance. Wait for
# all five replies rather than assuming a fixed amount of work per second.
REQUEST = r"""
set -eu
for d in /data/state /data/state-*; do
    test ! -e "$d/measure.json"
    echo "$1" > "$d/measure.next"
    mv "$d/measure.next" "$d/measure.req"
done
for d in /data/state /data/state-*; do
    for i in {1..1000}; do
        [ -f "$d/measure.json" ] && break
        sleep 0.05
    done
    printf '%s ' "${d##*/}"
    cat "$d/measure.json"
    echo
    rm "$d/measure.json"
done
awk '$1 == "anon" || $1 == "file" || $1 == "slab" { print $1,$2 }' /sys/fs/cgroup/memory.stat
"""

def measure(app, cid, docker, args, evidence, hashes):
    samples = evidence["study"] = []
    start = time.monotonic()
    pids = {}
    count = 0

    def snapshot(label, op="read"):
        raw = docker("exec", cid, "/bin/bash", "-ec", REQUEST, "probe", op)
        if op == "reopen":
            assert raw.split().count("reopen") == 5
            time.sleep(1)
            return snapshot(label)
        roles = {}
        cgroup = {}
        for line in raw.splitlines():
            if not line:
                continue
            key, value = line.split(" ", 1)
            if key.startswith("state"):
                role = key[6:] or "recv"
                roles[role] = row = json.loads(value)
                assert pids.setdefault(role, row["pid"]) == row["pid"]
            else:
                cgroup[key] = int(value)
        assert set(roles)=={"send","recv","submit","reports","crypto"}
        samples.append(dict(label=label, files=count, elapsed=round(time.monotonic()-start,3),
                            roles=roles, cgroup=cgroup))
        total = {k:sum(r[k] for r in roles.values()) for k in next(iter(roles.values()))}
        print(label, count, {k:total[k] for k in ["anon_kib","cache","sqlite","used","maps","free","fds"]},
              flush=True)
        args.output.with_suffix(".progress").write_text(json.dumps(evidence)+"\n")

    def burst(n, size):
        nonlocal count
        reply=json.loads(app("burst",count,n,size))
        hashes.extend(reply["hashes"])
        count += n
        evidence["edges"] = reply["edges"]

    snapshot("start")
    burst(10,1048576)
    time.sleep(2)
    snapshot("warm")
    for group in range(args.rounds):
        for _ in range(4):
            burst(250,10240)
        time.sleep(1.6)
        snapshot(f"batch-{group+1}")
    time.sleep(15)
    snapshot("idle")
    snapshot("release-pages","shrink")
    snapshot("return-free","trim")
    for i in range(6):
        snapshot(f"reopen-{i+1}","reopen")
    snapshot("after-cycles","shrink")
    snapshot("after-trim","trim")
    burst(10,10240)
    time.sleep(2)
    snapshot("verified")
    app("empty")
    return count
