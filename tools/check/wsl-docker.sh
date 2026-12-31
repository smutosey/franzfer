#!/usr/bin/env bash
# Private test engine. No systemd changes, no published API, no new broker or store.
set -euo pipefail
[[ $EUID == 0 && ${2:-} =~ ^/var/tmp/franzfer-engine-[0-9]+$ ]] || {
    echo "Use as root in Ubuntu WSL2: bash tools/check/wsl-docker.sh start|sync|disk /var/tmp/franzfer-engine-<digits>" >&2
    exit 2
}
d=$2
if [[ ! -e $d && $1 == start ]]; then mkdir -m 700 "$d"; fi
[[ -d $d && ! -L $d && $(stat -c '%u:%a' "$d") == 0:700 ]] || exit 2
export DOCKER_HOST="unix://$d/docker.sock"
desktop() { env -u DOCKER_HOST docker.exe --context desktop-linux "$@" </dev/null; }
case "$1" in
start)
    if docker info >/dev/null 2>&1; then echo "Already running"; exit 0; fi
    echo '{}' > "$d/empty.json"
    exec dockerd --config-file="$d/empty.json" --data-root="$d/data" --exec-root="$d/exec" \
        --host="$DOCKER_HOST" --pidfile="$d/docker.pid" --bridge=none --iptables=false \
        --ip6tables=false --ip-forward=false --ip-masq=false \
        --containerd-namespace=franzfer-test --containerd-plugins-namespace=franzfer-plugins \
        >> "$d/daemon.log" 2>&1
    ;;
sync)
    # Run between trials. Only the release binaries and the smoke fixture cross engines.
    mkdir -p "$d/runtime"
    desktop image save python:3.13-slim-bookworm | docker load
    incoming=$(mktemp -d "$d/incoming.XXXXXXXX")
    desktop run --rm --network none -v franzfer-build:/build:ro franzfer-dev:local \
        tar -C /build -cf - release/franzfer release/examples/parallel_io franzfer-inputs/v1-smoke-41 |
        tar --no-same-owner -xf - -C "$incoming"
    docker run --rm --network none -v "$incoming:/build:ro" python:3.13-slim-bookworm /build/release/franzfer --version
    mkdir -p "$d/runtime/release/examples" "$d/runtime/franzfer-inputs"
    for file in franzfer examples/parallel_io; do
        mv "$incoming/release/$file" "$d/runtime/release/$file"
    done
    if [[ ! -e $d/runtime/franzfer-inputs/v1-smoke-41 ]]; then
        mv "$incoming/franzfer-inputs/v1-smoke-41" "$d/runtime/franzfer-inputs/"
    fi
    sha256sum "$d/runtime/release/franzfer"
    ;;
disk)
    for engine in desktop ubuntu ubuntu desktop; do
        if [[ $engine == desktop ]]; then
            runner=desktop
            volume=franzfer-build
        else
            runner=docker
            volume=$d/runtime
        fi
        "$runner" run --rm --network none -v "$volume:/build" python:3.13-slim-bookworm \
            /build/release/examples/parallel_io /build |
            awk -v engine="$engine" 'NR>1 {gsub(/\r/,"");print engine "," $0}'
    done
    ;;
*) exit 2 ;;
esac
