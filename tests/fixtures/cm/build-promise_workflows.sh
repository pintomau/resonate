#!/usr/bin/env bash
# Build the promise_workflows guest fixture used by Phase 4 Test 4.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/promise_workflows.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/promise_workflows/Cargo.toml"

cp "$SCRIPT_DIR/promise_workflows/target/wasm32-wasip2/release/promise_workflows_guest.wasm" \
   "$SCRIPT_DIR/promise_workflows.wasm"

echo "Built $SCRIPT_DIR/promise_workflows.wasm ($(wc -c < "$SCRIPT_DIR/promise_workflows.wasm") bytes)"
