#!/usr/bin/env bash
# The caller supplies an isolated external AOF server and its test CA.
set -euo pipefail
: "${FRANZFER_TEST_VALKEY_TLS:?set the disposable TLS endpoint}"
: "${FRANZFER_TEST_VALKEY_TLS_WRONG_NAME:?set an alias absent from the certificate SAN}"
: "${FRANZFER_TEST_VALKEY_CA:?set the path to the PEM CA}"
[[ -r "$FRANZFER_TEST_VALKEY_CA" ]] || { echo 'Cannot read test CA' >&2; exit 1; }
cargo test --locked -p franzfer-state --lib --features valkey-tls backend::valkey::tests::tls_aof -- --ignored
