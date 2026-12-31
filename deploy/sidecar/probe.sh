#!/bin/bash
set -eu
case "${1:-}" in
    ready|live) ;;
    *) exit 2 ;;
esac
test -s /data/state/journal.sqlite || test -s /data/state/backend.v1
exec 3<>/dev/tcp/127.0.0.1/9090
printf 'GET /%s HTTP/1.1\r\nHost: 127.0.0.1:9090\r\nConnection: close\r\n\r\n' "$1" >&3
read -r -t 3 protocol status _ <&3
[[ "$protocol" == HTTP/* && "$status" == 200 ]]
