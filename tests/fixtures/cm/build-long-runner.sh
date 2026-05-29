#!/usr/bin/env bash
# Build the long_runner guest fixture used by tests/heartbeat.rs.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/cm/long_runner.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/long_runner/Cargo.toml"

cp "$SCRIPT_DIR/long_runner/target/wasm32-wasip2/release/long_runner_guest.wasm" \
   "$SCRIPT_DIR/long_runner.wasm"

echo "Built $SCRIPT_DIR/long_runner.wasm ($(wc -c < "$SCRIPT_DIR/long_runner.wasm") bytes)"
