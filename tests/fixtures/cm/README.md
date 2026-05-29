# Test Fixtures

## `trivial.wasm`

A minimal guest component that implements the `resonate:cm` world's required
exports. Used by `tests/smoke.rs` to verify end-to-end WIT binding plumbing.

### What it does

- `meta::workflows()` returns `["smoke"]`
- `meta::topics()` returns `[]`
- All `lifecycle` and `guest` methods are no-ops / stubs

### How to regenerate

```bash
cd crates/resonate-cm-runtime/tests/fixtures
./build-trivial.sh
```

Requires:

- `rustup target add wasm32-wasip2`
- No `cargo-component` needed — plain `cargo build --target wasm32-wasip2` is
  used (matching the resonate-cm-async-poc spike's build approach)

### Build details (discovered in Task 11.1)

The guest uses **wit-bindgen 0.57.x** with features `macros`, `realloc`,
`async-spawn`, and `inter-task-wakeup`. The spike
(`resonate-cm-async-poc/guest/`) uses exactly this configuration.

Key wit-bindgen 0.57 behaviours:

| WIT feature | Generated guest trait |
|-------------|----------------------|
| `async: true` in `generate!()` | ALL exported functions become async (even WIT-sync ones like `workflows()`/`topics()`) |
| `borrow<workflow>` | `&ctx::Workflow` in the trait method signature |
| `stream<signal>` | `wit_bindgen::rt::async_support::StreamReader<Signal>` |

### Why the fixture is committed

The fixture is committed so CI does not require a guest toolchain (Rust cross-
compilation to `wasm32-wasip2` with the matching wit-bindgen version).

### Why the test uses `TypedFunc::call_async` directly

The wasmtime component-model-async feature marks a `Store` as
`async_required` after instantiating a component that has any async exports.
After instantiation, synchronous `TypedFunc::call` (which the generated
`call_workflows()` method in `bindings::Cm` uses internally) always returns an
error. The correct path is `TypedFunc::call_async`, exposed directly on the
wasmtime API but not yet surfaced in the generated bindgen wrappers.  The smoke
test therefore bypasses the `Cm` wrapper for the actual call while using all
other runtime helpers normally.

This is a known bindgen/wasmtime design point for Phase 2: the generated
`call_*` helpers should be replaced with `call_*_async` variants, or the
runtime should use `call_concurrent` / `Accessor` patterns throughout.
