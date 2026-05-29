#!/usr/bin/env bash
# Build the parent_rpc guest fixture used by tests/workflow_dispatch.rs.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/cm/parent_rpc.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/parent_rpc/Cargo.toml"

cp "$SCRIPT_DIR/parent_rpc/target/wasm32-wasip2/release/parent_rpc_guest.wasm" \
   "$SCRIPT_DIR/parent_rpc.wasm"

echo "Built $SCRIPT_DIR/parent_rpc.wasm ($(wc -c < "$SCRIPT_DIR/parent_rpc.wasm") bytes)"
