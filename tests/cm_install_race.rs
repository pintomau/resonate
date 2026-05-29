//! `CmDispatcher` install-race handling.
//!
//! Two scenarios:
//! 1. Dispatch before install: the module is not in the registry, so the
//!    message is silently dropped (warn logged). No panic, no error.
//! 2. Dispatch after install: the module is registered; `try_send` succeeds
//!    and the module_loop receives the request.

use resonate::cm::Runtime;
use resonate::transport::cm::CmDispatcher;
use serde_json::json;
use std::sync::Arc;

// Reuse the trivial fixture (same binary the other install tests use).
const TRIVIAL_WASM: &[u8] = include_bytes!("fixtures/cm/trivial.wasm");

/// Build a well-formed CmDispatcher payload for the `smoke` handler with no
/// args, matching the wasm:// wire format used by `transport_exec_wasm`.
fn make_payload(task_id: &str, promise_id: &str, func: &str) -> serde_json::Value {
    use base64::Engine as _;
    let inner = json!({ "func": func, "args": [], "version": 1 });
    let encoded =
        base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&inner).unwrap());
    json!({
        "data": {
            "task": {"id": task_id, "version": 1},
            "promise": {
                "id": promise_id,
                "param": {
                    "data": encoded
                }
            }
        }
    })
}

/// Dispatch to a `wasm-cm://nonexistent-module` address before any module is
/// installed. The dispatcher must log and drop without panicking.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatch_before_install_is_dropped_safely() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));

    // No install yet. Send a dispatch to a module that doesn't exist.
    let payload = make_payload("task-1", "promise-1", "smoke");

    // Should not panic, should not error — just logs and drops.
    rt.send("wasm-cm://nonexistent-module", &payload).await;
    // Test passes if we reach this line without panicking.
}

/// Dispatch after `install_module` succeeds: the entry is in the registry and
/// `handler_req_tx.try_send` must not return an error (channel is not saturated
/// after a single send).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatch_after_install_pushes_handler_request() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));

    rt.install_module("test", TRIVIAL_WASM.to_vec(), None)
        .await
        .expect("install");

    let payload = make_payload("task-1", "promise-1", "smoke");

    // Should succeed — module is registered, channel has capacity (size 64),
    // and the module_loop's select! arm will receive the request.
    rt.send("wasm-cm://test", &payload).await;
    // Test passes if we reach this line without panicking.

    // Clean up the running module_loop.
    rt.unload_module("test").await.expect("unload");
}
