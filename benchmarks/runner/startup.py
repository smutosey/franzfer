"""Linux startup test. Create clients first, then release both exec gates together."""
import hashlib
import json
import os
from pathlib import Path
import time

# The same shell prelude replaces itself with either client after a FIFO signal.
def gate(folder):
    return ["/bin/bash","-ec",'read -r _ < "$1/start.pipe"; shift; exec "$@"',"startup",str(folder)]


def prepare(root):
    for role in ("archive","gateway"):
        path=root/role/"start.pipe"
        os.mkfifo(path,0o600)
        os.chown(path,(root/role).stat().st_uid,-1)


def open_gate(path,deadline):
    import errno
    while time.monotonic()<deadline:
        try:
            return os.fdopen(os.open(path,os.O_WRONLY|os.O_NONBLOCK),"wb",buffering=0)
        except OSError as e:
            if e.errno!=errno.ENXIO:
                raise
            time.sleep(.005)
    raise TimeoutError("client did not reach exec gate")


def verify(path,reference,start):
    first=None
    bad=[]
    while time.monotonic_ns()-start<90_000_000_000:
        if path.exists():
            data=path.read_bytes()
            when=time.monotonic_ns()
            if first is None:
                first=when-start
            if len(data)==reference["size"] and hashlib.sha256(data).hexdigest()==reference["sha256"]:
                return dict(visible_ns=first,verified_ns=time.monotonic_ns()-start,
                            short_reads=bad,sha256=reference["sha256"],size=len(data))
            bad.append(len(data))
        time.sleep(.001)
    raise TimeoutError(f"missing verified {path.name}")


def observe(root,args,rows):
    source=root/"corpus"
    src=root/"gateway/exchange"
    dest=root/"archive/exchange"
    a,b=rows[:2]
    assert a["size"]==b["size"]==1048576
    # Franzfer init reserves private metadata in the exchange directory.
    assert not any(dest.glob("*.enc")) and not any(src.glob("*.enc"))
    deadline=time.monotonic()+15
    with open_gate(root/"archive/start.pipe",deadline) as receiver, open_gate(root/"gateway/start.pipe",deadline) as sender:
        (source/a["name"]).rename(src/a["name"])
        t=time.monotonic_ns()
        receiver.write(b"go\n")
        sender.write(b"go\n")
        skew=time.monotonic_ns()-t
    first=verify(dest/a["name"],a,t)
    time.sleep(1)
    t=time.monotonic_ns()
    (source/b["name"]).rename(src/b["name"])
    second=verify(dest/b["name"],b,t)
    for row in (a,b):
        assert hashlib.sha256((dest/row["name"]).read_bytes()).hexdigest()==row["sha256"]
    report=dict(run=args.run,variant=args.variant,binary_sha256=args.sha,
                gates_ns=skew,first=first,second=second,complete=True,count=2,last_matching=2)
    Path("/result/summary.json").write_text(json.dumps(report)+"\n")
    return 0


def main():
    import argparse
    import secrets
    import matched
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds",type=int,choices=range(1,11),default=5)
    parser.add_argument("--order",choices=["AB","BA"],default="AB")
    parser.add_argument("--resume",type=Path,help="resume a partial startup series")
    args=parser.parse_args()
    dest=matched.ROOT/".local"/("startup-"+secrets.token_hex(5))
    done=set()
    if args.resume:
        dest=args.resume.resolve()
        assert dest.parent==matched.ROOT/".local" and dest.name.startswith("startup-")
        for line in (dest/"results.jsonl").read_text().splitlines():
            row=json.loads(line)
            assert row["complete"] and row["last_matching"]==2
            done.add(row["trial"])
    else:
        dest.mkdir()
    print(dest,flush=True)
    for i in range(args.rounds):
        for v in (args.order if i%2==0 else args.order[::-1]):
            settings={} if v=="A" else dict(profile="standard",move_on_delivery=True)
            tag=f"{i+1}-{v}"
            if tag in done:
                continue
            folder=tag if not (dest/tag).exists() else tag+"-"+secrets.token_hex(3)
            row=matched.trial(dest,folder,"smoke",v,settings,False,2,2048,startup=True)
            row["trial"]=tag
            with (dest/"results.jsonl").open("a") as out:
                print(json.dumps(row),file=out)
            print(row["trial"],*[round(row[k]["verified_ns"]/1e6,2) for k in ("first","second")],flush=True)
            matched.remove_trial_topic(row,v)


if __name__=="__main__":
    main()
