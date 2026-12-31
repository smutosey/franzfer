# Franzfer · isolated test environment R1.3

New labs use the prefix `franzfer-lab-`. Do not edit the existing owner marker or rename Docker resources. Use the matching management tool for older labs. The matched benchmark can [reuse an existing broker](../../benchmarks/runner/README.md) with new isolated topics.

From the repository root in PowerShell with Python 3.12 and Docker Linux. In Linux, replace the interpreter path with `.local/lab-venv/bin/python`. The first download requires access to Docker Hub and PyPI. Local keys and data remain in the ignored Git directory `.local/`. Do not pass these profiles to the working environment.

```powershell
python -m venv .local/lab-venv
$py = '.local/lab-venv/Scripts/python'
& $py -m pip install --only-binary=:all: -r tests/lab/requirements.txt
& $py -B tests/lab/lab.py start dev --partitions 1
& $py -B tests/lab/lab.py probe dev
& $py -B tests/lab/lab.py start replica --partitions 3
& $py -B tests/lab/lab.py probe replica
& $py -B tests/lab/lab.py stop replica
& $py -B tests/lab/lab.py start replica
& $py -B tests/lab/lab.py probe replica
& $py -B tests/lab/lab.py cleanup replica
& $py -B tests/lab/lab.py cleanup replica --confirm replica
& $py -B tests/lab/lab.py probe dev
```

The stop command preserves containers with data; a subsequent start raises them without resetting offsets. Cleanup without confirmation displays a list, and with confirmation deletes marked containers and network, as well as listed generated keys and configuration files. Images and arbitrary files in the directory are not deleted. To complete dev, repeat stop and run both cleanup commands with the dev identifier. Use a new run_id for a new series.

## Topology

[Controller](lab.py) binds Apache Kafka 4.1.1, RustFS 1.1.0 and rustfs/rc v0.1.40. For each run_id, a separate network franzfer-lab-{run_id} is created, containers with the same prefix and a corresponding bucket are established. The short-lived CA for each run issues Kafka mTLS and RustFS TLS certificates valid for 14 days. The private CA key is not written to files. Ports are bound to 127.0.0.1. Access to Docker and the test environment directory is granted to the laboratory administrator.

- The host client reads `.local/lab/dev/profile.json`. For the Linux container in the franzfer-lab-dev network, mount this folder to `/work/.local/lab/dev` read-only and set `FRANZFER_LAB=/work/.local/lab/dev/linux.json`. Trusted tests receive all roles. Grant the agent only its own permissions.
- [The optional receipt test](../../benchmarks/runner/no_receipts.py) uses `provision_route(..., receipts=False)` on a fresh route. It checks both the topic list and ACLs before reporting that no return channel is required.
- Topics [KFTP/1](../../protocol/README.md) of user data, address duplicates, and receipts are created by the [initializer](provision.py). Position of groups on new topics is zero. The gateway publisher writes data and duplicates, reads receipts via group `franzfer.v1.receipts.packages.gateway`. Archive and crypto read common data and their own duplicates via groups `franzfer.v1.packages.{recipient}` and write only their own receipts.
- [RustFS policies](setup_lab.py) define gateway write, verify and multipart, archive and crypto read for a specific version, cleanup removal of a specific version. [TLS Configuration](https://docs.rustfs.com/en/integration/tls-configured) and [ACL Kafka](https://kafka.apache.org/41/security/authorization-and-acls/).
- Probe checks mTLS, positions of two groups, bans archive writing behind crypto, creates and reads exact versions, denies both readers removal, and successfully clears versions by individual role. It is used only with a synthetic object. Replication testing requires [a separate profile](../../docs/validation/profiles.md).

## Generator

```powershell
python tests/lab/generate.py .local/corpus-41 --seed 41 --sizes 0 1 524287 524288 524289 8388608 16777216
```

Use a new directory and specify sizes in bytes. The CLI writes SHA-256 and recipients to `manifest.jsonl` before renaming each synthetic file into `input/`. The [shared generator](../acceptance/observer.py) derives bytes from the seed, file index and block offset. If copying the CLI, preserve the sibling `tests/acceptance/observer.py` path. The `.enc` extension is only a naming convention.

## Local Kafbat UI

The retained development lab exposes [Kafbat](http://127.0.0.1:8080/) only on the Docker host. This is a local installation. A fresh lab does not automatically start a UI. See the [verification record](../../docs/validation/local-lab.md).

Open **Franzfer → Topics** and search for `franzfer.v1.data.bench`, or open **JVM → Topics** and search for `legacy.synthetic`. Pick a topic with retained records, open **Messages** and select the earliest offset. Franzfer frames carry binary data. A text viewer can display unreadable bytes. Reading a frame does not reconstruct an entire file.

The UI has no local login. Other processes and users on the host can read test messages. Keep real files and credentials out of this lab. Do not forward the UI port. Both brokers use an isolated mTLS listener on port 9095 inside Docker. The UI credentials under ignored `.local/kafbat` are separate from the broker admin credentials.

After a manual stop, start the retained brokers and then the UI. Do not run `cleanup` to restart a lab.

```powershell
docker start franzfer-lab-smokec-kafka franzfer-lab-legacya-kafka franzfer-lab-smokec-s3
docker start franzfer-lab-kafbat
Invoke-RestMethod http://127.0.0.1:8080/api/clusters | ForEach-Object { $_ | Select-Object name,status,readOnly,topicCount }
```

Wait for both brokers to report `ONLINE`. The certificates are temporary. Reissue the relevant broker and client credentials before expiry. Lab cleanup requires detaching external clients first.
