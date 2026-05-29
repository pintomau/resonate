#!/usr/bin/env bash
# Build the concurrency_tests guest fixture used by Phase 4 property tests.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/concurrency_tests.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/concurrency_tests/Cargo.toml"

cp "$SCRIPT_DIR/concurrency_tests/target/wasm32-wasip2/release/concurrency_tests_guest.wasm" \
   "$SCRIPT_DIR/concurrency_tests.wasm"

echo "Built $SCRIPT_DIR/concurrency_tests.wasm ($(wc -c < "$SCRIPT_DIR/concurrency_tests.wasm") bytes)"
