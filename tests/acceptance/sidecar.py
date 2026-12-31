"""Run a non-root sidecar with an independent exchange app in the existing smokec lab."""
import argparse
import collections
import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parent.parent.parent
PY = "python:3.13-slim-bookworm"
OTEL = "otel/opentelemetry-collector:0.135.0"
PORTS = range(9090,9095)
DIRS = ["recv", "send", "crypto", "reports", "submit"]


def docker(*args, timeout=120):
    return subprocess.check_output(["docker", *args],text=True, timeout=timeout).strip()


def lab_proxy():
    """Keep the original socket's root-only mode. Listen only in the QA namespace."""
    import asyncio

    async def pump(reader, writer):
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()

    async def handle(client, writer):
        server, target = await asyncio.open_unix_connection("/lab/server.sock")
        await asyncio.gather(pump(client, target), pump(server, writer))

    async def serve():
        async with await asyncio.start_server(handle, "127.0.0.1", 16379) as service:
            await service.serve_forever()

    asyncio.run(serve())


class Collector(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        assert self.path == "/v1/traces"
        length = int(self.headers["Content-Length"])
        assert 0 < length < 2**20
        data = self.rfile.read(length)
        body = json.loads(data)
        if Path("/tmp/reject").exists():
            self.send_response(503)
            self.end_headers()
            return
        if os.getenv("FORWARD_OTLP"):
            request = urllib.request.Request("http://127.0.0.1:14318/v1/traces", data,
                                             {"Content-Type": "application/json"})
            with urllib.request.urlopen(request, timeout=1.5) as response:
                assert response.status == 200
                result = json.load(response)
                assert not int(result.get("partialSuccess", {}).get("rejectedSpans", 0))
        with open("/tmp/spans","a") as out:
            for resource in body["resourceSpans"]:
                for scope in resource["scopeSpans"]:
                    for span in scope["spans"]:
                        print(span["traceId"],span["name"],file=out)
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length","2")
        self.end_headers()
        self.wfile.write(b"{}")


def get(port, endpoint):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/{endpoint}",timeout=3) as resp:
        return resp.read().decode()


def ready():
    deadline=time.monotonic()+80
    for port in PORTS:
        while True:
            try:
                get(port,"ready")
                break
            except OSError:
                if time.monotonic()>deadline:
                    raise
                time.sleep(.25)


def counter(text,key):
    return int(next(line.split()[-1] for line in text.splitlines() if line.startswith("franzfer_"+key+" ")))


def burst(index, count, size):
    ready()
    exchange=Path("/exchange")
    hashes=[]
    expected={}
    before=[get(port,"metrics") for port in PORTS]
    for i in range(count):
        name=f"item-{index:04}-{i:03}.enc"
        sender="send" if i%2==0 else "submit"
        directory=exchange/sender
        (directory/"ignore.txt").write_bytes(b"ignored")
        data=hashlib.shake_256(name.encode()).digest(size)
        digest=hashlib.sha256(data).hexdigest()
        if sender=="send":
            hashes.append(digest)
        for dest in (["recv","crypto"] if sender=="send" else ["reports"]):
            expected[exchange/dest/name]=digest
        temp=directory/(name+".part")
        temp.write_bytes(data)
        temp.rename(directory/name)
    deadline=time.monotonic()+100
    while expected:
        for path, digest in list(expected.items()):
            if path.exists():
                assert hashlib.sha256(path.read_bytes()).hexdigest()==digest
                path.unlink()
                del expected[path]
        if time.monotonic()>deadline:
            raise TimeoutError(f"{len(expected)} missing files")
        time.sleep(.03)
    assert all((exchange/d/"ignore.txt").exists() for d in ("send","submit"))
    counts=[count//2]*len(DIRS)
    while True:
        after=[get(port,"metrics") for port in PORTS]
        valid=True
        for role,n,old,m in zip(DIRS,counts,before,after):
            assert "franzfer_edge_info{" in m and "franzfer_route_info{" in m
            assert "franzfer_phase_duration_seconds_bucket" in m
            assert "item-" not in m and "/data/" not in m
            key=("published" if role in ("send","submit") else "delivered")+"_bytes_total"
            valid &= counter(m,key)-counter(old,key)==n*size
        if valid:
            break
        if time.monotonic()>deadline:
            raise TimeoutError("metrics mismatch")
        time.sleep(.2)
    print(json.dumps({"hashes":hashes,"metric_lines":[len(t.splitlines()) for t in after],
                      "edges":[next(l for l in t.splitlines() if l.startswith("franzfer_edge_info{")) for t in after]}))


def trace_stats():
    ids=collections.defaultdict(set)
    names=collections.Counter()
    for line in Path("/tmp/spans").read_text().splitlines():
        ident,key=line.split()
        assert len(ident)==32 and int(ident,16)>0
        ids[ident].add(key)
        names[key]+=1
    complete=sum({"franzfer.published","franzfer.delivered","franzfer.receipt"} <= keys for keys in ids.values())
    print(json.dumps({"transfers":len(ids),"correlated":complete,"events":names}))


def prepare():
    for name in DIRS:
        for p in (Path("/data/exchange")/name,Path("/data")/("state" if name=="recv" else "state-"+name),Path("/data/archive"),Path("/data/sent")):
            p.mkdir(exist_ok=True,parents=True)
            os.chown(p,10001,10001)
            p.chmod(0o700)


def manifest(routes, sender_archive=False):
    text="""
[defaults]
cluster="lab"
bootstrap="kafka:9094"
sender="gateway"
ca="/certs/ca.pem"
scan_interval_ms=50
poll_timeout_ms=50
[defaults.observability]
log_format="json"
otlp="127.0.0.1:4318"
"""
    for i,(name,port) in enumerate(zip(DIRS,PORTS)):
        role={"recv":"archive","reports":"archive","crypto":"crypto"}.get(name,"gateway")
        route=routes[int(i>=3)]
        recips=[{"id":r,"kafka":True,"s3":False} for r in (["archive","crypto"] if i<3 else ["archive"])]
        state="state" if name=="recv" else "state-"+name
        text+=f"""
[instances.{name}]
route="{route}"
certificate="/certs/{role}.pem"
private_key="/certs/{role}.key"
state="/data/{state}"
storage_id="{name}"
exchange="/data/exchange/{name}"
monitor="127.0.0.1:{port}"
"""
        if role!="gateway":
            text+=f'recipient="{role}"\n'
        else:
            text+='include_suffixes=[".enc"]\n'
        if name=="send" and sender_archive:
            text+='sender_archive_dir="/data/sent"\n'
        if name=="recv":
            text+='archive_dir="/data/archive"\n'
        for r in recips:
            text+=f'[[instances.{name}.recipients]]\nid="{r["id"]}"\nkafka=true\ns3=false\n'
    return text


def provision(routes, offsets=False):
    sys.path.insert(0,str(ROOT/"tests/lab"))
    from provision import provision_route
    path=ROOT/".local/lab/smokec"
    p=json.loads((path/"profile.json").read_text())
    root=json.loads((path/"admin/root.json").read_text())
    assert p["run_id"]=="smokec" and p["bootstrap"].startswith("127.0.0.1:") and p["partitions"]==1
    assert p["bucket"] == "franzfer-lab-smokec"
    for route in routes:
        p["topic"]=f"franzfer.v1.data.{route}"
        for name,ident in p["roles"].items():
            ident["group"]=f"franzfer.v1.receipts.{route}.gateway" if name=="gateway" else f"franzfer.v1.{route}.{name}"
        provision_route(p,root,route,initialize_offsets=not offsets)
    return path,p["bucket"]


def memory(cid):
    raw=docker("exec",cid,"/bin/bash","-ec",r"""
for path in /proc/[0-9]*; do
    read -r name < "$path/comm" || continue
    case "$name" in franzfer|memcheck-*) ;; *) continue ;; esac
    echo "$path $(awk '/^VmRSS:|^RssAnon:|^Threads:/ {print $2}' "$path/status" | xargs) $(ls "$path/fd" | wc -l)"
done
cat /sys/fs/cgroup/memory.current
""").splitlines()
    procs=[list(map(int,l.split()[1:])) for l in raw[:-1]]
    assert len(procs)==6 and all(len(p)==4 for p in procs),raw
    return dict(processes=len(procs),rss_kib=sum(p[0] for p in procs),anon_kib=sum(p[1] for p in procs),
                threads=sum(p[2] for p in procs),fds=sum(p[3] for p in procs),cgroup_bytes=int(raw[-1]))


def exercise(args):
    token=secrets.token_hex(7)
    routes=["side"+token+letter for letter in "ab"]
    lab,network=provision(routes,args.offsets)
    volume="franzfer-sidecar-"+token
    script=["-v",f"{Path(__file__).resolve()}:/qa.py:ro"]
    sandbox=["--read-only","--cap-drop=ALL","--security-opt=no-new-privileges","--user","10001:10001"]
    clients=[]
    evidence={"routes":routes,"rounds":args.rounds,"started":time.time(),"samples":[],"logs":[]}
    def app(*opts):
        return docker("exec",clients[0],"python3","-B","/qa.py",*map(str,opts))
    def archive_probe(code, transfer="probe"):
        helper = ("from pathlib import Path\nroot=Path('/data/sent')\n"
                  "target=root/(sys.argv[1]+'.bin')\n")
        return docker("run","--rm",*sandbox,"--network","none","-v",volume+":/data",
                      PY,"python3","-B","-c","import sys\n"+helper+code,transfer)
    def stop():
        cid=clients[-1]
        docker("stop","--time","60",cid)
        status=json.loads(docker("inspect","-f","{{json .State}}",cid))
        logs=subprocess.check_output(["docker","logs",cid],stderr=subprocess.STDOUT,text=True)
        if args.memcheck:
            args.output.with_suffix(f".{len(evidence['logs'])}.memcheck").write_text(
                "\n".join(line for line in logs.splitlines() if line.startswith("=="))+"\n")
            summaries=re.findall(r"==([0-9]+)== ERROR SUMMARY: (\d+) errors",logs)
            losses={kind:re.findall(rf"==([0-9]+)==\s+{kind} lost: ([0-9,]+) bytes",logs)
                    for kind in ("definitely","indirectly","possibly")}
            print("memcheck",summaries,losses,flush=True)
            evidence.setdefault("memcheck",[]).append(dict(errors=summaries,losses=losses))
            assert len(dict(summaries))==6 and all(n=="0" for _,n in summaries)
            for kind in ("definitely","indirectly"):
                assert len(dict(losses[kind]))==6 and all(n=="0" for _,n in losses[kind])
        assert not status["OOMKilled"] and status["ExitCode"]==0,status
        assert not any(word in logs for word in ("item-","/data/","/certs/","PRIVATE KEY"))
        events=[json.loads(line) for line in logs.splitlines() if line.startswith("{")]
        assert any(e.get("event")=="delivered" and e.get("trace_id") for e in events)
        assert {e["node"] for e in events if e.get("event")=="stopped"} == set(DIRS)
        evidence["logs"].append({"events":len(events),"other_lines":len(logs.splitlines())-len(events)})
        docker("rm",cid)
        clients.pop()
    with tempfile.TemporaryDirectory() as tmp:
        conf=Path(tmp)/"routes.toml"
        config=manifest(routes,args.sender_archive)
        if args.valkey_volume:
            assert re.fullmatch(r"franzfer-bench-valkey-[0-9a-f]+-(ram|aof)", args.valkey_volume)
            docker("volume","inspect",args.valkey_volume)
            aof=args.valkey_volume.endswith("-aof")
            options=f"""journal_backend="valkey"
valkey_address="127.0.0.1:16379"
valkey_aof={str(aof).lower()}
allow_volatile_state={str(not aof).lower()}
valkey_active_retention_secs=2
valkey_history_ttl_secs=5
"""
            evidence["backend"]="valkey-aof" if aof else "valkey-ram"
        elif args.offsets:
            options='journal_backend="offsets"\nallow_volatile_state=true\noffsets_history_files=0\n'
            evidence["backend"]="offsets"
        else:
            options=""
            evidence["backend"]="sqlite"
        if args.small_cache:
            options+='sqlite_cache_kib=512\nmemory_idle_release_secs=5\n'
            evidence.update(sqlite_cache_kib=512,memory_idle_release_secs=5)
        conf.write_text(config.replace("[defaults]\n","[defaults]\n"+options))
        docker("volume","create",volume)
        try:
            docker("run","--rm","--network","none","-v",volume+":/data",*script,PY,"python3","-B","/qa.py","prepare")
            clients.append(docker("run","-d",*sandbox,"--tmpfs","/tmp:rw,noexec,size=16m,mode=1777","--network",network,
                *(["-e","FORWARD_OTLP=1"] if args.otel else []),
                "--mount",f"type=volume,src={volume},dst=/exchange,volume-subpath=exchange",*script,PY,"python3","-B","/qa.py","collector"))
            if args.valkey_volume:
                clients.append(docker("run","-d","--read-only","--cap-drop=ALL","--network",
                    "container:"+clients[0],"-v",args.valkey_volume+":/lab:ro",*script,
                    PY,"python3","-B","/qa.py","proxy"))
                app("ping")
            if args.otel:
                otel_config = Path(tmp)/"otel.yaml"
                otel_config.write_text("""receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:14318}
exporters:
  debug: {verbosity: basic}
service:
  pipelines:
    traces: {receivers: [otlp], exporters: [debug]}
""")
                clients.append(docker("run","-d",*sandbox,"--network","container:"+clients[0],
                                      "-v",f"{otel_config}:/config.yaml:ro",OTEL,"--config=/config.yaml"))
            mounts=["-v",f"{volume}:/data","-v",f"{conf}:/config.toml:ro",
                    "-v",f"{ROOT/'deploy/sidecar/probe.sh'}:/probe.sh:ro"]
            for cert in ["ca.pem",*[f"{n}.{ext}" for n in ("archive","crypto","gateway") for ext in ("key","pem")]]:
                mounts+=["-v",f"{lab/cert}:/certs/{cert}:ro"]
            limit="3g" if args.memcheck else "1g"
            common=[*sandbox,"--network","container:"+clients[0],"--memory",limit,"--memory-swap",limit,"--cpus","2",*mounts,
                    *(["--tmpfs","/tmp:rw,noexec,size=16m,mode=1777",
                       "-e","VALGRIND_OPTS=--track-origins=yes"] if args.memcheck else []),
                    "-e","FRANZFER__PRODUCER__LINGER_MS=1","-e","FRANZFER__INSTANCES__RECV__RECEIVE_WORKERS=4",
                    args.image,"--config","/config.toml"]
            if args.sender_archive:
                from sender_archive import check_conflict, check_recovery
                archive_probe("assert root.is_dir()")
            docker("run","--rm",*common,"init")
            evidence["image"]=docker("image","inspect","-f","{{.Id}}",args.image)
            def launch():
                clients.append(docker("run","-d",*common,"run"))
                app("ready")
                if args.valkey_volume:
                    series=json.loads(app("metrics"))
                    assert len(series)==5
                    assert all('backend="valkey"' in text and "franzfer_sqlite_memory_bytes" not in text for text in series)
                    evidence.setdefault("valkey_workers_without_sqlite_metric",[]).append(len(series))
                for path in ["live","ready"]:
                    docker("exec",clients[-1],"/bin/bash","/probe.sh",path)
            launch()
            evidence["binary_sha256"]=docker("exec",clients[-1],"sha256sum","/usr/bin/franzfer").split()[0]
            hashes=[]
            if args.study:
                from memory.study import measure
                measure(app, clients[-1], docker, args, evidence, hashes)
            for n in range(0 if args.study else args.rounds+1):
                data=json.loads(app("burst",n,10,1048576 if n==0 else 10240))
                hashes.extend(data["hashes"])
                if not n:
                    evidence["edges"]=data["edges"]
                    assert len(set(data["edges"]))==5
                time.sleep(.6)
                sample=memory(clients[-1])
                evidence["samples"].append(dict(round=n,**sample,metric_lines=data["metric_lines"]))
                print(n,sample,flush=True)
            if args.check_release:
                # The standard 3 s snapshot precedes the 5 s release threshold.
                baseline = json.loads(app("releases"))
            time.sleep(3)
            evidence["idle"]=memory(clients[-1])
            if args.check_release:
                deadline = time.monotonic() + 22
                while True:
                    values = json.loads(app("releases"))
                    if len(values) == len(baseline) == 5 and all(x > y for x,y in zip(values, baseline)):
                        break
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"idle releases {baseline} -> {values}")
                    time.sleep(.5)
                evidence["released"] = dict(before=baseline, after=values, memory=memory(clients[-1]))
            if args.valkey_volume or args.offsets:
                deadline=time.monotonic()+35
                while True:
                    totals=json.loads(app("retired"))
                    if totals == [len(hashes)]*5:
                        break
                    if time.monotonic()>deadline:
                        raise TimeoutError(f"retired {totals}, expected {len(hashes)} per role")
                    time.sleep(.5)
                evidence["retired_before_restart"]=totals
                if args.valkey_volume:
                    time.sleep(6)
            evidence["traces"]=json.loads(app("traces"))
            if not args.study:
                assert evidence["traces"]["correlated"]==len(hashes)*2,evidence["traces"]
            evidence["dropped_before_restart"]=int(app("drops"))
            if args.otel:
                assert int(app("drops"))==0
                evidence["collector"] = OTEL
                evidence["confirmed_spans"] = sum(evidence["traces"]["events"].values())
            if args.metrics:
                args.metrics.write_text(app("metrics")+"\n")
            stop()
            if args.crash_worker:
                launch()
                cid=clients[-1]
                # Only a child of PID 1 inside the newly created test sidecar.
                docker("exec",cid,"/bin/bash","-ec",r"""
read -r -a workers < /proc/1/task/1/children || true
if (( ${#workers[@]} != 5 )); then
    workers=()
    for path in /proc/[0-9]*; do
        read -r name < "$path/comm"
        if [[ "$name" == franzfer && "$path" != /proc/1 ]]; then
            workers+=("${path##*/}")
        fi
    done
fi
[[ ${#workers[@]} = 5 && $(cat /proc/"${workers[0]}"/comm) = franzfer ]]
kill -KILL "${workers[0]}"
""")
                code=int(docker("wait",cid,timeout=60))
                logs=subprocess.check_output(["docker","logs",cid],stderr=subprocess.STDOUT,text=True)
                stopped=[json.loads(line)["node"] for line in logs.splitlines()
                         if line.startswith("{") and json.loads(line).get("event")=="stopped"]
                assert code==1 and len(set(stopped))==4 and "failed" in logs, (code,stopped)
                evidence["worker_failure"]={"exit":code,"graceful_peers":sorted(stopped)}
                docker("rm",cid)
                clients.pop()
            if args.sender_archive:
                evidence["sender_conflict"]=check_conflict(lab,routes[0],common,archive_probe)
            launch()
            if args.sender_archive:
                recovered=check_recovery(archive_probe,evidence["sender_conflict"])
            time.sleep(2)
            app("empty")
            app("offline")
            hashes.extend(json.loads(app("burst",len(hashes)*2+1,10,10240))["hashes"])
            time.sleep(3)
            evidence["dropped_on_http_503"]=int(app("drops"))
            assert evidence["dropped_on_http_503"]>0
            app("empty")
            evidence["restart"]=memory(clients[-1])
            stop()
            archived=docker("run","--rm",*sandbox,"--network","none","-v",volume+":/data:ro",PY,"python3","-B","-c",
                  "import hashlib,pathlib;print(' '.join(hashlib.sha256(p.read_bytes()).hexdigest() for p in pathlib.Path('/data/archive').glob('*.bin')))")
            expected = hashes + ([recovered] if args.sender_archive else [])
            assert sorted(archived.split())==sorted(expected)
            if args.sender_archive:
                sent=archive_probe("import hashlib\nfor p in root.glob('*.bin'): print(hashlib.sha256(p.read_bytes()).hexdigest())")
                assert sorted(sent.split())==sorted(expected)
                assert evidence["traces"]["events"]["franzfer.sender_archived"]==args.rounds*5+5
                evidence["sender_archive_sha256_matches"]=len(expected)
            evidence.update(archived=len(expected),published=len(expected)+len(hashes),delivered=len(expected)*2+len(hashes),
                            finished=time.time(),clean_stops=2,redeliveries_after_restart=0)
            args.output.write_text(json.dumps(evidence,indent=2)+"\n")
        except Exception:
            if len(clients)>1:
                subprocess.run(["docker","logs","--tail","10",clients[-1]],check=False)
            raise
        finally:
            for cid in reversed(clients):
                subprocess.run(["docker","rm","-f",cid],check=False)
            docker("volume","rm",volume)


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("verification requires assertions")
    action=sys.argv[1] if len(sys.argv)>1 else ""
    if action=="proxy":
        lab_proxy()
    elif action=="ping":
        import socket
        for retry in range(50):
            try:
                with socket.create_connection(("127.0.0.1",16379),timeout=2) as sock:
                    sock.sendall(b"PING\r\n")
                    assert sock.makefile("rb").readline()==b"+PONG\r\n"
                break
            except OSError:
                if retry==49:
                    raise
                time.sleep(.2)
    elif action=="releases":
        print(json.dumps([counter(get(p,"metrics"),"memory_releases_total") for p in PORTS]))
    elif action=="retired":
        print(json.dumps([counter(get(p,"metrics"),"retired_transfers_total") for p in PORTS]))
    elif action=="collector":
        http.server.HTTPServer(("127.0.0.1",4318),Collector).serve_forever()
    elif action=="burst":
        burst(*map(int,sys.argv[2:]))
    elif action=="empty":
        assert not list(Path("/exchange").glob("*/*.enc"))
    elif action=="offline":
        Path("/tmp/reject").touch()
    elif action=="drops":
        print(sum(counter(get(port,"metrics"),"spans_dropped_total") for port in PORTS))
    elif action=="ready":
        ready()
    elif action=="traces":
        trace_stats()
    elif action=="metrics":
        print(json.dumps([get(port,"metrics") for port in PORTS]))
    elif action=="prepare":
        prepare()
    else:
        p=argparse.ArgumentParser()
        p.add_argument("--sender-archive",action="store_true",help="exercise sender export and conflict recovery in SQLite FULL")
        p.add_argument("--check-release", action="store_true", help="wait for a fresh idle release on all five SQLite workers")
        p.add_argument("--rounds",type=int,default=12)
        modes=p.add_mutually_exclusive_group()
        modes.add_argument("--valkey-volume",help="existing disposable lab Valkey socket volume")
        modes.add_argument("--offsets",action="store_true",help="exercise zero retained offsets history")
        modes.add_argument("--small-cache",action="store_true",help="512 KiB per SQLite pager, release after 5 s")
        p.add_argument("--study",action="store_true",help="diagnostic build only, each round is 1000 small files")
        p.add_argument("--memcheck",action="store_true",help="require a Valgrind image with --trace-children=yes")
        p.add_argument("--metrics",type=Path,help="write /metrics snapshots for monitoring.py")
        p.add_argument("--otel",action="store_true",help="forward original OTLP requests to a real collector")
        p.add_argument("--crash-worker",action="store_true",help="kill one isolated test worker between clean runs")
        p.add_argument("--image",default="franzfer:sidecar-qa")
        p.add_argument("--output",type=Path,required=True)
        args=p.parse_args()
        if args.check_release and (not args.small_cache or args.study or args.memcheck):
            p.error("--check-release requires --small-cache with normal rounds")
        if not 1<=args.rounds<=1000:
            p.error("expected 1..1000 rounds")
        if args.sender_archive and (args.valkey_volume or args.offsets or args.study or args.memcheck):
            p.error("sender archive scenario requires standard SQLite sidecar runs")
        if args.study and (args.memcheck or not 1<=args.rounds<=9):
            p.error("study requires 1..9 rounds without Memcheck")
        exercise(args)
