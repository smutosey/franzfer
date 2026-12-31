# Franzfer · OCI

Build locally on Debian 12 amd64 from the repository root with the [development tools](../../tools/check/Dockerfile). The [build script](build.sh) compiles the Kafka binary with `Cargo.lock` and `valkey-tls`. SQLite FULL remains the default. Use a separately managed server for a Valkey journal. The [runtime Dockerfile](Dockerfile) copies only the selected executable from the [allowlisted build context](../../.dockerignore). The [GitHub workflow](../../docs/ci.md) delivers Debian and Windows packages. OCI images are a separate local build.

```sh
set -e
sh deploy/container/build.sh kafka
docker build -f deploy/container/Dockerfile --build-arg VARIANT=kafka -t franzfer:kafka .
docker run --rm --read-only --network none franzfer:kafka --version
```

For test build without optimizations, run `sh deploy/container/build.sh kafka .local/artifacts debug`. Replace kafka with s3 for the second profile. Test images must not be released as production.

Run as UID/GID 10001, without additional capabilities, with read-only rootfs. Pass `/etc/franzfer/franzfer.toml` and `/srv/franzfer/certs` for reading. Connect separately a persistent volume /srv/franzfer with accessible UID 10001 directories state and exchange. Configuration relates to one role. Only for new storage and after selecting initial positions, explicitly pass arguments `--config /etc/franzfer/franzfer.toml init`. By default, the image runs `run` with the same configuration. S3-related variables are supplied externally.

For testing, prepare [a separate one-time setup](../../tests/lab/README.md) with one partition and run `python deploy/container/smoke.py ociqa franzfer:kafka`, then replace the tag with s3. The script uses the gateway role, a temporary volume, and only Kafka mode in both cases. It cannot be executed on the production route. S3 checks are moved into separate integration tests.

[Check results](../../docs/validation/tasks/R6.6.md)
