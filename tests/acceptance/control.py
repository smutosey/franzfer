"""Exercise local IPC on an existing isolated publisher profile without publishing."""
import json, os, pathlib, subprocess, tempfile, time
from urllib.request import urlopen
from socket import socket

profile=json.loads(pathlib.Path(os.environ["FRANZFER_LAB"]).read_text())
assert profile["bootstrap"]=="kafka:9094"
identity=profile["roles"]["gateway"]
template=pathlib.Path("deploy/examples/franzfer.toml").read_text()
with tempfile.TemporaryDirectory() as td:
    root=pathlib.Path(td)
    (root/"state").mkdir()
    (root/"exchange").mkdir()
    for path, replacement in [("/srv/franzfer/certs/ca.pem",profile["ca"]),
        ("/srv/franzfer/certs/gateway.pem",identity["cert"]),
        ("/srv/franzfer/certs/gateway.key",identity["key"]),("/srv/franzfer",td)]:
        template=template.replace(path,replacement)
    with socket() as sock:
        sock.bind(("127.0.0.1",0))
        port=sock.getsockname()[1]
    config=root/"franzfer.toml"
    config.write_text(f'monitor = "127.0.0.1:{port}"\n'+template)
    cmd=["/build/debug/franzfer","--config",str(config)]
    subprocess.run(cmd+["init"],check=True,timeout=40)
    child=subprocess.Popen(cmd+["run"])
    def read(path):
        return urlopen(f"http://127.0.0.1:{port}/{path}",timeout=1).read()
    try:
        until=time.monotonic()+20
        while True:
            try:
                read("ready")
                break
            except OSError:
                assert child.poll() is None and time.monotonic()<until
                time.sleep(.2)
        read("live")
        assert b"franzfer_ready 1" in read("metrics")
        result=json.loads(subprocess.check_output(cmd+["status"],timeout=10))
        assert not result["unfinished"]
        subprocess.run(cmd+["drain"],check=True,timeout=10)
        assert child.wait(timeout=10)==0
        print("PASS: live, ready, metrics, status, drain")
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
