#!/usr/bin/env bash
# Build the trivial guest fixture used by smoke.rs.
#
# ── Spike findings (Step 11.1) ──────────────────────────────────────────────
# The resonate-cm-async-poc spike (in resonate-cm-async-poc/guest/) uses:
#   - wit-bindgen 0.57.0 (locked to 0.57.1)
#   - Features: macros, realloc, async-spawn, inter-task-wakeup
#   - Build: plain `cargo build --target wasm32-wasip2` (NOT cargo-component)
#   - No [package.metadata.component] section — wit-bindgen macro handles it
#   - The wit path is referenced directly in the generate!() macro (no witdeps)
#   - async: true in generate!() makes ALL exported functions async,
#     including sync-in-WIT ones like meta::workflows() and meta::topics()
#   - borrow<workflow> and borrow<reactor> generate `&ctx::Workflow` / `&ctx::Reactor`
#     (not the bare type) in the guest trait signatures
#   - stream<signal> in invoke-reactor maps to
#     wit_bindgen::rt::async_support::StreamReader<resonate::cm::types::Signal>
# ────────────────────────────────────────────────────────────────────────────
#
# Requirements:
#   - rustup target add wasm32-wasip2
#   - No cargo-component needed — plain cargo build suffices
#
# Output: tests/fixtures/trivial.wasm (release build, ~100 KB)

set -euo pipefail

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
# The WIT lives at resonate/wit/world.wit.
# From cm/ we go up: cm -> fixtures -> tests -> resonate
WIT_PATH="$SCRIPT_DIR/../../../wit/world.wit"

TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT

mkdir -p "$TMPDIR/src"

cat > "$TMPDIR/Cargo.toml" <<'EOF'
[package]
name = "trivial-guest"
version = "0.1.0"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
# Must match the wit-bindgen version tested against the wasmtime revision
# pinned in resonate-cm/Cargo.toml (wasmtime rev fd79477803).
# wit-bindgen 0.57.x is the version used by the resonate-cm-async-poc spike.
wit-bindgen = { version = "0.57.0", default-features = false, features = [
    "macros",
    "realloc",
    "async-spawn",
    "inter-task-wakeup",
] }
EOF

# Resolve to absolute path so the macro can find it from the temp build dir
ABS_WIT_PATH="$(realpath "$WIT_PATH")"

# Inject the absolute path to world.wit at render time
cat > "$TMPDIR/src/lib.rs" <<RUST
//! Trivial guest component for resonate-cm smoke tests.
//!
//! Implements all required exports from the resonate:cm world:
//!   - meta::workflows() / topics()
//!   - lifecycle::resume() / suspend()
//!   - guest::invoke-workflow() / invoke-reactor()
//!
//! Only meta::workflows() returns a meaningful value ("smoke").
//! All other methods are no-ops / stubs.

wit_bindgen::generate!({
    path: "${ABS_WIT_PATH}",
    world: "cm",
    // async: true makes ALL exported functions async (including sync-in-WIT
    // ones like workflows/topics), because wit-bindgen's async mode applies
    // globally. Matches wasmtime's component-model-async instantiation.
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    // Even though WIT declares these as sync, async: true makes them async.
    async fn workflows() -> Vec<String> {
        vec!["smoke".to_string()]
    }
    async fn topics() -> Vec<String> {
        Vec::new()
    }
}

impl exports::resonate::cm::lifecycle::Guest for Component {
    async fn resume(_prior_state: Option<Vec<u8>>) {}
    async fn suspend() -> Vec<u8> {
        Vec::new()
    }
}

impl exports::resonate::cm::state::Guest for Component {
    async fn read_state(_key: String) -> Option<Vec<u8>> {
        None
    }
}

impl exports::resonate::cm::guest::Guest for Component {
    // borrow<workflow> in WIT becomes &ctx::Workflow in the guest trait.
    async fn invoke_workflow(
        _name: String,
        _c: &resonate::cm::ctx::Workflow,
        _input: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        Err("not implemented in smoke fixture".to_string())
    }
    // stream<signal> becomes StreamReader<Signal>.
    async fn invoke_reactor(
        _c: &resonate::cm::ctx::Reactor,
        _signals: wit_bindgen::rt::async_support::StreamReader<
            resonate::cm::types::Signal,
        >,
    ) {
    }
}

export!(Component);
RUST

pushd "$TMPDIR" >/dev/null
cargo build --release --target wasm32-wasip2
popd >/dev/null

cp "$TMPDIR/target/wasm32-wasip2/release/trivial_guest.wasm" \
   "$SCRIPT_DIR/trivial.wasm"

echo "Built $SCRIPT_DIR/trivial.wasm ($(wc -c < "$SCRIPT_DIR/trivial.wasm") bytes)"
