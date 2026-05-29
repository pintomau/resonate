#!/usr/bin/env bash
# Build the crash_recovery guest fixture used by tests/e2e_crash_recovery.rs.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/cm/crash_recovery.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/crash_recovery/Cargo.toml"

cp "$SCRIPT_DIR/crash_recovery/target/wasm32-wasip2/release/crash_recovery_guest.wasm" \
   "$SCRIPT_DIR/crash_recovery.wasm"

echo "Built $SCRIPT_DIR/crash_recovery.wasm ($(wc -c < "$SCRIPT_DIR/crash_recovery.wasm") bytes)"
