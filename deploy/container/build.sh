#!/bin/sh
# Run in the Linux build environment with an explicit output mount.
set -eu
variant=${1:?expected kafka or s3}
out=${2:-.local/artifacts}
mode=${3:-release}
case "$variant" in
    s3) set -- --features s3 ;;
    kafka) set -- --no-default-features --features valkey-tls ;;
    *) exit 2 ;;
esac
case "$mode" in
    release) set -- "$@" --release ;;
    debug) ;;
    *) exit 2 ;;
esac
cargo build --locked -p franzfer-agent --bin franzfer "$@"
binary="${CARGO_TARGET_DIR:-target}/$mode/franzfer"
"$binary" --version
install -Dm755 "$binary" "$out/$variant/franzfer"
ldd "$out/$variant/franzfer"
sha256sum "$out/$variant/franzfer"
