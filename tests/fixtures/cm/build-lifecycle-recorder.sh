#!/usr/bin/env bash
# Build the lifecycle_recorder guest fixture used by tests/lifecycle.rs and\n# tests/rehydrate.rs.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/cm/lifecycle_recorder.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/lifecycle_recorder/Cargo.toml"

cp "$SCRIPT_DIR/lifecycle_recorder/target/wasm32-wasip2/release/lifecycle_recorder_guest.wasm" \
   "$SCRIPT_DIR/lifecycle_recorder.wasm"

echo "Built $SCRIPT_DIR/lifecycle_recorder.wasm ($(wc -c < "$SCRIPT_DIR/lifecycle_recorder.wasm") bytes)"
