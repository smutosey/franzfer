#!/usr/bin/env bash
set -euo pipefail
cargo fmt --all -- --check
for features in --no-default-features --all-features; do
  cargo clippy --workspace --locked --all-targets "$features" -- -D warnings
  cargo test --workspace --locked "$features"
done
without=$(cargo tree -p franzfer-agent --locked --no-default-features -e normal)
with=$(cargo tree -p franzfer-agent --locked --features s3 -e normal)
if [[ "$without" == *aws-sdk-s3* || "$with" != *aws-sdk-s3* ]]; then
  echo 'Unexpected S3 dependency graph' >&2
  exit 1
fi
