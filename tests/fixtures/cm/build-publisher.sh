#!/usr/bin/env bash
# Build the publisher guest fixture used by tests/workflow_dispatch.rs.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/publisher.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/publisher/Cargo.toml"

cp "$SCRIPT_DIR/publisher/target/wasm32-wasip2/release/publisher_guest.wasm" \
   "$SCRIPT_DIR/publisher.wasm"

echo "Built $SCRIPT_DIR/publisher.wasm ($(wc -c < "$SCRIPT_DIR/publisher.wasm") bytes)"
