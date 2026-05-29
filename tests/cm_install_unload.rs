//! Install / unload integration tests.
//!
//! Covers: `install_module` writes the settled `module:{id}` lineage root
//! promise; reinstall is idempotent; `install_module` starts a real wasmtime
//! Store + select! loop and `unload_module` exits cleanly with no
//! in-flight work.

use resonate::cm::Runtime;
use std::sync::Arc;

// Trivial guest fixture — exports `meta::workflows()` returning `["smoke"]`.
const TRIVIAL_WASM: &[u8] = include_bytes!("fixtures/cm/trivial.wasm");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_module_writes_settled_lineage_root_promise() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));

    rt.install_module("test", TRIVIAL_WASM.to_vec(), None)
        .await
        .expect("install");

    let promise = rt
        .storage
        .query(|db| db.promise_get("module:test"))
        .await
        .expect("query")
        .expect("promise exists");

    assert_eq!(promise.id, "module:test");
    assert_eq!(promise.state.to_string(), "resolved");
    // Tags map should include resonate:origin = "module:test"
    assert_eq!(
        promise.tags.get("resonate:origin").map(|s| s.as_str()),
        Some("module:test")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_module_is_idempotent() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));

    rt.install_module("test", TRIVIAL_WASM.to_vec(), None)
        .await
        .expect("install 1");
    // Second install with same id MUST not error and MUST not overwrite the promise.
    rt.install_module("test", TRIVIAL_WASM.to_vec(), None)
        .await
        .expect("install 2");

    // Confirm exactly one promise; state is still resolved.
    let promise = rt
        .storage
        .query(|db| db.promise_get("module:test"))
        .await
        .expect("query")
        .expect("promise exists");
    assert_eq!(promise.state.to_string(), "resolved");
}

/// Task 4: real module_loop starts a wasmtime Store + select! loop and exits
/// promptly when unload_module is called with no in-flight work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn module_loop_instantiates_guest_and_responds_to_unload() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));

    rt.install_module("test", TRIVIAL_WASM.to_vec(), None)
        .await
        .expect("install");

    // Give the loop a beat to instantiate.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Unload should complete within a few hundred ms (no in-flight work).
    let unload =
        tokio::time::timeout(std::time::Duration::from_secs(2), rt.unload_module("test")).await;
    assert!(
        unload.is_ok(),
        "unload should complete quickly with no in-flight work"
    );
    assert!(unload.unwrap().is_ok(), "unload should succeed");

    assert_eq!(rt.modules.len(), 0);
}
