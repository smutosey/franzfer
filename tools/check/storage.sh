#!/usr/bin/env bash
# Run in the disposable Linux build container. No broker or S3 credentials needed.
set -euo pipefail
state=$(mktemp -d)
exchange=$(mktemp -d /dev/shm/franzfer.XXXXXXXX)
test "$(stat -c %d "$state")" != "$(stat -c %d "$exchange")"
sed -e "s|/srv/franzfer/state|$state|" -e "s|/srv/franzfer/exchange|$exchange|" \
    deploy/examples/franzfer.toml > "$state/config.toml"
printf 'preserve' > "$exchange/ready.enc"
for role in gateway archive; do
    if [[ "$role" == archive ]]; then
        sed -i '1i recipient = "archive"' "$state/config.toml"
    fi
    if /build/debug/franzfer --config "$state/config.toml" init > "$state/log" 2>&1; then
        exit 1
    fi
    grep -q 'storage requires hard links on the same filesystem' "$state/log"
    test ! -e "$state/journal.sqlite"
    test "$(cat "$exchange/ready.enc")" = preserve
    test -z "$(find "$exchange" "$state" -name '*.tmp' -print -quit)"
    echo "$role rejected cross-device configuration before init"
done
