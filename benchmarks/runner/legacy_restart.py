"""One disposable JVM consumer and synthetic topic. Never uses production routes."""
import base64
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from confluent_kafka import Consumer, Producer, TopicPartition
import legacy
from provision import kafka

LAB = legacy.LAB.parent / "smokec"
LAB_IMAGE = "franzfer-dev:local"
FIRST = b"L" * 32768
LAST = b"R" * 16384


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=100).strip()


def main():
    if legacy.digest(legacy.JAR)[1] != legacy.SHA:
        raise ValueError("unexpected JVM build")
    lab = json.loads((LAB/"profile.json").read_text())
    run = "restart" + secrets.token_hex(8)
    topic = f"legacy.synthetic.{run}.files"
    group = f"legacy.synthetic.{run}.archive"
    network = legacy.lab_network(lab, "smokec")
    legacy.provision(lab, topic, group, LAB)
    reader = Consumer({**kafka(lab, lab["roles"]["archive"]), "group.id":group,
                       "enable.auto.commit":False, "enable.auto.offset.store":False})
    writer = Producer({**kafka(lab, lab["roles"]["gateway"]), "acks":"all"})
    offsets = []
    def sent(err, message):
        if err:
            raise RuntimeError(err)
        offsets.append(message.offset())

    def send(name, data, off=0, total=None):
        value = dict(fileName=name, msgText=base64.b64encode(data).decode(),
                     off=off, total=total or len(data), uuidFile=name)
        writer.produce(topic, key=name, value=json.dumps(value), partition=0, on_delivery=sent)
        if writer.flush(15) or offsets != list(range(len(offsets))):
            raise RuntimeError("unconfirmed synthetic record")

    def committed(target):
        until = time.monotonic()+100
        while time.monotonic() < until:
            item = reader.committed([TopicPartition(topic, 0)], timeout=10)[0]
            if item.error:
                raise RuntimeError(item.error)
            if item.offset == target:
                return item.offset
            time.sleep(.25)
        raise TimeoutError(f"group did not reach {target}")

    volume = docker("volume","create")
    def helper(code):
        return docker("run","--rm","--network","none","-v",volume+":/data","-w","/data",
                      LAB_IMAGE,"python3","-B","-c",code,topic)
    report = dict(topic=topic, group=group, jar=legacy.SHA)
    cid = None
    try:
        # Valid partial control. For two inputs inject EISDIR ONLY for their first message.
        helper("""import os,sys
from pathlib import Path
for d in ['exchange','tmp','archive']:
    Path(d).mkdir()
    os.chown(d,1000,1000)
for name in ['hole.enc','blocked.enc']:
    Path('tmp',name+'.'+sys.argv[1]+'.tmp').mkdir()
""")
        with tempfile.TemporaryDirectory(dir=legacy.ROOT/".local") as tmp:
            cfg = Path(tmp)/"archive"
            legacy.configure(cfg,lab,"archive",topic,group)
            cid = docker("run","-d","--network",network,"--cpus","2","--memory","2g","--memory-swap","2g",
                         "-v",f"{cfg}:/run-a:ro","-v",f"{legacy.JAR}:/app/client.jar:ro",
                         "-v",volume+":/data","-w","/data",legacy.JVM,"java","-Xmx1024m",
                         "-Dlogback.configurationFile=/run-a/logback.xml",
                         "-Dmicronaut.config.files=/run-a/application.yml",
                         "-Dmicronaut.config-client.enabled=false","-jar","/app/client.jar")
            size = len(FIRST)+len(LAST)
            send("resume.enc",FIRST,0,size)
            send("hole.enc",FIRST,0,size)
            send("blocked.enc",FIRST)
            send("before.enc",LAST)
            report["commit_before"] = committed(4)
            time.sleep(2)
            docker("kill","--signal","KILL",cid)
            report["exit"] = int(docker("wait",cid))
            report["tmp_before"] = json.loads(helper("""import sys,json
from pathlib import Path
p = Path('tmp','resume.enc.'+sys.argv[1]+'.tmp')
assert p.read_bytes()==b'L'*32768
assert Path('exchange/before.enc').read_bytes()==b'R'*16384
for name in ['hole.enc','blocked.enc']:
    Path('tmp',name+'.'+sys.argv[1]+'.tmp').rmdir()
print(json.dumps({'saved_prefix':p.stat().st_size,'exchange':sorted(x.name for x in Path('exchange').iterdir())}))
"""))
            # These messages exist in Kafka at restart but are not yet committed.
            send("resume.enc",LAST,len(FIRST),size)
            send("hole.enc",LAST,len(FIRST),size)
            send("after.enc",LAST)
            report["commit_while_stopped"] = committed(4)
            report["watermarks"] = reader.get_watermark_offsets(TopicPartition(topic,0),timeout=10)
            docker("start",cid)
            report["commit_after"] = committed(7)
            time.sleep(2)
            report["files"] = json.loads(helper("""import json,hashlib
from pathlib import Path
print(json.dumps({p.name:{'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in Path('exchange').iterdir()}))
"""))
            report["expected"] = hashlib.sha256(FIRST+LAST).hexdigest()
            report["zero_prefix"] = hashlib.sha256(bytes(len(FIRST))+LAST).hexdigest()
            report["produced_offsets"] = offsets
            if (offsets != list(range(7)) or report["exit"] != 137
                    or report["files"]["after.enc"]["sha256"] != hashlib.sha256(LAST).hexdigest()):
                raise RuntimeError("restart control failed")
            print(json.dumps(report,indent=2))
    finally:
        reader.close()
        if cid:
            docker("rm","-fv",cid)
        docker("volume","rm",volume)


if __name__ == "__main__":
    main()
