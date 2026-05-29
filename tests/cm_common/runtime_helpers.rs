//! Runtime construction and WASM fixture installation helpers.
//!
//! Shared across the concurrent property tests, included via `mod common;`
//! in each test file.
//!
//! Key design decisions:
//! - `make_test_runtime()` uses `:memory:` for both the Resonate storage and
//!   the KV store so tests are hermetic and fast.
//! - `install_concurrency_fixture()` reads the pre-built `.wasm` from the
//!   `tests/fixtures/` directory. The `.wasm` must be committed; run
//!   `build-concurrency_tests.sh` to regenerate it.

use resonate::cm::{Runtime, RuntimeConfig};
use std::sync::Arc;

/// Construct a `Runtime` with fully in-memory storage — no files, no
/// cross-test pollution. Returns `Arc<Runtime>` so it can be shared with
/// the `drive_to_completion` helper (which takes `rt.as_ref()` as a
/// `CmDispatcher`).
///
/// Both `resonate_db_path` and `kv_db_path` default to `":memory:"` in
/// `RuntimeConfig::default()`, so this is simply:
///
/// ```rust,ignore
/// Arc::new(Runtime::new(RuntimeConfig::default()).unwrap())
/// ```
///
/// `Runtime::new` is **synchronous** — no `.await` required (Finding #1).
pub fn make_test_runtime() -> Arc<Runtime> {
    let config = RuntimeConfig {
        kv_db_path: ":memory:".to_string(),
        resonate_db_path: ":memory:".to_string(),
        ..Default::default()
    };
    Arc::new(Runtime::new(config).expect("make_test_runtime: Runtime::new failed"))
}

/// Load the `promise_workflows.wasm` fixture into `rt` under `module_id`.
///
/// The fixture exports the `create_and_settle` workflow, which calls
/// `ctx.promise("ext-promise", 60_000)` and awaits external settlement.
///
/// # Panics
///
/// Panics if the WASM file cannot be read (not built yet — run
/// `tests/fixtures/build-promise_workflows.sh`) or if installation fails.
pub async fn install_promise_fixture(rt: &Arc<Runtime>, module_id: &str) {
    let wasm_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/cm/promise_workflows.wasm"
    );
    let bytes = std::fs::read(wasm_path).unwrap_or_else(|e| {
        panic!(
            "install_promise_fixture: could not read {wasm_path}: {e}\n\
             Run `tests/fixtures/build-promise_workflows.sh` to build the fixture."
        )
    });
    rt.install_module_from_bytes(module_id, bytes, None)
        .await
        .unwrap_or_else(|e| {
            panic!("install_promise_fixture: install_module_from_bytes failed: {e}")
        });
}

/// Load the `concurrency_tests.wasm` fixture into `rt` under `module_id`.
///
/// The fixture exports: `increment`, `read`, `parent_siblings` workflows plus
/// a reactor that handles `topic == "increment"` by spawning
/// `c.detached("increment", &[])`.
///
/// # Panics
///
/// Panics if the WASM file cannot be read (not built yet — run
/// `tests/fixtures/build-concurrency_tests.sh`) or if installation fails.
pub async fn install_concurrency_fixture(rt: &Arc<Runtime>, module_id: &str) {
    // include_bytes! would require a compile-time path, but the fixture may
    // not exist at compile time on a fresh clone. We use runtime `fs::read`
    // so a missing file yields a clear panic message pointing to the build
    // script rather than a cryptic linker error.
    let wasm_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/cm/concurrency_tests.wasm"
    );
    let bytes = std::fs::read(wasm_path).unwrap_or_else(|e| {
        panic!(
            "install_concurrency_fixture: could not read {wasm_path}: {e}\n\
             Run `tests/fixtures/build-concurrency_tests.sh` to build the fixture."
        )
    });
    rt.install_module_from_bytes(module_id, bytes, None)
        .await
        .unwrap_or_else(|e| {
            panic!("install_concurrency_fixture: install_module_from_bytes failed: {e}")
        });
}
