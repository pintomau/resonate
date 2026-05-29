#!/usr/bin/env bash
# Build the parent_run guest fixture used by tests/workflow_dispatch.rs.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/cm/parent_run.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/parent_run/Cargo.toml"

cp "$SCRIPT_DIR/parent_run/target/wasm32-wasip2/release/parent_run_guest.wasm" \
   "$SCRIPT_DIR/parent_run.wasm"

echo "Built $SCRIPT_DIR/parent_run.wasm ($(wc -c < "$SCRIPT_DIR/parent_run.wasm") bytes)"
