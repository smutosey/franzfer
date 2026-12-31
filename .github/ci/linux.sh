#!/usr/bin/env bash
set -euo pipefail

if ! grep -Fxq "channel = \"$RUSTUP_TOOLCHAIN\"" rust-toolchain.toml; then
    echo 'Update tools/check/Dockerfile to match rust-toolchain.toml' >&2
    exit 1
fi
bash tools/check/check.sh
if [[ "$PACKAGE" != true ]]; then exit 0; fi

sh deploy/container/build.sh kafka /tmp/artifacts release
binary=/tmp/artifacts/kafka/franzfer
reported=$("$binary" --version)
if [[ "$reported" != "franzfer "* || "$reported" != *"s3=off"* ]]; then
    echo "Expected a Kafka-only Franzfer binary" >&2
    exit 1
fi
version=$(awk '{ print $2 }' <<< "$reported")
if [[ "$GITHUB_REF_TYPE" == tag && "$GITHUB_REF_NAME" != "v$version" ]]; then
    echo "Expected tag v$version" >&2
    exit 1
fi
"$binary" --config deploy/examples/routes.toml check-config --json
FRANZFER__JOURNAL_BACKEND=valkey FRANZFER__VALKEY_ADDRESS=tls://journal.example:6380 \
    FRANZFER__VALKEY_CA=/srv/franzfer/certs/ca.pem \
    "$binary" --config deploy/examples/franzfer.toml check-config --json
sh deploy/linux/build-deb.sh "$binary" /out
cd /out
dpkg-deb --info ./*.deb
sha256sum ./*.deb > SHA256SUMS
sha256sum --check SHA256SUMS
