"""Generate ephemeral lab identities. The CA private key is never written."""
from datetime import datetime, timedelta, timezone
from ipaddress import ip_address
import json
from copy import deepcopy
import secrets
import socket

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization as ser
from cryptography.hazmat.primitives.asymmetric import rsa


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def issue(name, ca=None, server=None):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    now = datetime.now(timezone.utc)
    subject = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, name)])
    issuer, signer = (ca[0].subject, ca[1]) if ca else (subject, key)
    cert = (x509.CertificateBuilder().subject_name(subject).issuer_name(issuer)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=14))
            .add_extension(x509.BasicConstraints(ca=not ca, path_length=None), critical=True))
    if server:
        names = [x509.DNSName(server), x509.DNSName("localhost"),
                 x509.IPAddress(ip_address("127.0.0.1"))]
        cert = cert.add_extension(x509.SubjectAlternativeName(names), critical=False)
    return cert.sign(signer, hashes.SHA256()), key


def setup(folder, partitions):
    run = folder.name
    ca = issue("franzfer-lab-" + run)
    root = folder / "ca.pem"
    root.write_bytes(ca[0].public_bytes(ser.Encoding.PEM))
    for name in ("kafka", "s3", "admin"):
        (folder / name).mkdir()
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        kafka_port, s3_port = a.getsockname()[1], b.getsockname()[1]
    profile = dict(run_id=run, partitions=partitions, ca=str(root),
                   bootstrap=f"127.0.0.1:{kafka_port}", topic="franzfer.v1.data.packages",
                   endpoint=f"https://127.0.0.1:{s3_port}", bucket=f"franzfer-lab-{run}",
                   region="us-east-1", roles={})
    for name in ("kafka", "s3", "admin", "gateway", "archive", "crypto", "cleanup", "auditor"):
        role = {}
        if name not in ("cleanup", "auditor"):
            cert, key = issue(name, ca, name if name in ("kafka", "s3") else None)
            pem = cert.public_bytes(ser.Encoding.PEM)
            private = key.private_bytes(ser.Encoding.PEM, ser.PrivateFormat.PKCS8, ser.NoEncryption())
            if name == "kafka":
                (folder / name / "broker.pem").write_bytes(private + pem)
                (folder / name / "ca.pem").write_bytes(root.read_bytes())
                continue
            if name == "s3":
                (folder / name / "rustfs_cert.pem").write_bytes(pem)
                (folder / name / "rustfs_key.pem").write_bytes(private)
                continue
            dest = folder / "admin" if name == "admin" else folder
            (dest / f"{name}.pem").write_bytes(pem)
            (dest / f"{name}.key").write_bytes(private)
            role.update(cert=str(dest / f"{name}.pem"), key=str(dest / f"{name}.key"))
            role["group"] = ("franzfer.v1.receipts.packages.gateway" if name == "gateway"
                             else f"franzfer.v1.packages.{name}")
        role.update(access_key=name + secrets.token_hex(4), secret_key=secrets.token_hex(24))
        if name == "admin":
            save(folder / "admin" / "root.json", role)
        else:
            profile["roles"][name] = role
    save(folder / "profile.json", profile)
    linux = deepcopy(profile)
    mount = f"/work/.local/lab/{run}"
    linux["ca"] = f"{mount}/ca.pem"
    for role in ("gateway", "archive", "crypto"):
        linux["roles"][role].update(cert=f"{mount}/{role}.pem", key=f"{mount}/{role}.key")
    linux.update(bootstrap="kafka:9094", endpoint="https://s3:9000")
    save(folder / "linux.json", linux)
    write_kafka(folder, kafka_port)
    write_policies(folder, profile)


def write_kafka(folder, port):
    (folder / "kafka" / "server.properties").write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=HOST://:9092,CONTROLLER://127.0.0.1:9093,INTERNAL://:9094
advertised.listeners=HOST://127.0.0.1:{port},INTERNAL://kafka:9094
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listener.security.protocol.map=HOST:SSL,INTERNAL:SSL,CONTROLLER:SSL
ssl.client.auth=required
ssl.keystore.type=PEM
ssl.keystore.location=/lab/broker.pem
ssl.truststore.type=PEM
ssl.truststore.location=/lab/ca.pem
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:CN=admin;User:CN=kafka
allow.everyone.if.no.acl.found=false
auto.create.topics.enable=false
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.dirs=/tmp/franzfer-data
""", encoding="utf-8")


def write_policies(folder, profile):
    folder = folder / "admin"
    (folder / "ca.pem").write_bytes((folder.parent / "ca.pem").read_bytes())
    root = json.loads((folder / "root.json").read_text())
    lines = ["set -eu", f"rc alias set lab https://s3:9000 {root['access_key']} {root['secret_key']} --ca-bundle /lab/ca.pem"]
    for name, role in profile["roles"].items():
        user, secret = role["access_key"], role["secret_key"]
        ops = {"gateway": ["PutObject", "GetObject", "GetObjectVersion", "AbortMultipartUpload", "ListMultipartUploadParts"],
               "auditor": ["ListBucketVersions", "ListBucketMultipartUploads"],
               "cleanup": ["DeleteObjectVersion"]}.get(name, ["GetObjectVersion"])
        suffix = "" if name == "auditor" else "/*"
        save(folder / f"{name}.json", {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["s3:" + op for op in ops],
             "Resource": [f"arn:aws:s3:::{profile['bucket']}{suffix}"]}]})
        lines += [f"rc admin user info lab {user} >/dev/null 2>&1 || rc admin user add lab {user} {secret}",
                  f"rc admin policy create lab {name} /lab/{name}.json",
                  f"rc admin policy attach lab {name} --user {user}"]
    (folder / "init.sh").write_text("\n".join(lines)+"\n", encoding="utf-8", newline="\n")
