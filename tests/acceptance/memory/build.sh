#!/usr/bin/env bash
# Run in the disposable builder with tools/check/linux.ps1.
set -euo pipefail
probe=$(pwd)/tests/acceptance/memory
src=$(mktemp -d)
cp -R Cargo.toml Cargo.lock crates protocol "$src/"
cd "$src"
entry=crates/franzfer-agent/src/main.rs
cat "$probe/journal.rs" >> crates/franzfer-state/src/writer.rs
cat "$probe/agent.rs" >> "$entry"
sed -i '/^        health.tick();/a\        if qa_checkpoint(c, j)? { break; }' "$entry"
sed -i '/^            Ok(()) => return Ok(()),/i\            Ok(()) if c.state.join("measure.reopen").exists() => { h.ready(false); continue; }' "$entry"
sed -i '/^    health.ready(true);/a\    if c.state.join("measure.reopen").exists() { std::fs::rename(c.state.join("measure.reopen"),c.state.join("measure.json"))?; }' "$entry"
test "$(grep -c 'qa_checkpoint(c, j)' "$entry")" = 1
test "$(grep -c 'measure.reopen.*continue' "$entry")" = 1
export CARGO_TARGET_DIR=/build/qa-probe
# Build scripts use CARGO_MANIFEST_DIR, so the prior temporary path cannot be reused.
cargo clean --offline --release -p franzfer-wire -p franzfer-agent -p franzfer-core -p franzfer-state -p rdkafka
cargo build --offline --locked --release -p franzfer-agent "$@"
install -m 755 "$CARGO_TARGET_DIR/release/franzfer" /build/qa-memory
sha256sum /build/qa-memory
