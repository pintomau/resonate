#!/usr/bin/env bash
# Build the signal_echo guest fixture used by tests/reactor_signals.rs.\n#
# Requirements:
#   - rustup target add wasm32-wasip2
#
# Output: tests/fixtures/cm/signal_echo.wasm (release build)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

if [ ! -f "$SCRIPT_DIR/../../../wit/world.wit" ]; then
    echo "WIT file not found at $SCRIPT_DIR/../../../wit/world.wit" >&2
    exit 1
fi

cargo build --release --target wasm32-wasip2 \
    --manifest-path "$SCRIPT_DIR/signal_echo/Cargo.toml"

cp "$SCRIPT_DIR/signal_echo/target/wasm32-wasip2/release/signal_echo_guest.wasm" \
   "$SCRIPT_DIR/signal_echo.wasm"

echo "Built $SCRIPT_DIR/signal_echo.wasm ($(wc -c < "$SCRIPT_DIR/signal_echo.wasm") bytes)"
