#!/usr/bin/env bash
# Build the detached guest fixture used by tests/workflow_dispatch.rs.
#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/detached.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/detached/Cargo.toml"

cp "$SCRIPT_DIR/detached/target/wasm32-wasip2/release/detached_guest.wasm" \
   "$SCRIPT_DIR/detached.wasm"

echo "Built $SCRIPT_DIR/detached.wasm ($(wc -c < "$SCRIPT_DIR/detached.wasm") bytes)"
