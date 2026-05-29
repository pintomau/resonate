//! Reactor signal-stream tests.

use resonate::cm::{Runtime, RuntimeConfig};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

const SIGNAL_ECHO_WASM: &[u8] = include_bytes!("fixtures/cm/signal_echo.wasm");

fn config(tmp: &TempDir) -> RuntimeConfig {
    RuntimeConfig {
        kv_db_path: tmp.path().join("kv.db").to_string_lossy().into(),
        managed_module_dir: Some(tmp.path().join("modules")),
        signal_channel_capacity: 8,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_signal_delivers_to_guest_reactor() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config(&tmp)).expect("rt"));
    rt.install_module_from_bytes("m", SIGNAL_ECHO_WASM.to_vec(), None)
        .await
        .expect("install");
    // "spawn" topic → guest calls c.detached("noop", payload).
    rt.send_signal("m", "spawn".into(), b"payload".to_vec())
        .await
        .expect("send");
    // Drive briefly so the reactor fiber polls the stream and the detached
    // spawn writes its row.
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Assert: a child promise for the "noop" workflow exists with origin
    // = module:m. The detached helper writes a promise tagged with the
    // module's origin.
    let storage = Arc::clone(&rt.storage);
    let tags_json = r#"{"resonate:origin":"module:m"}"#.to_string();
    let promises = storage
        .query(move |db| db.promise_search(None, Some(&tags_json), None, 16))
        .await
        .expect("query");
    assert!(
        promises
            .iter()
            .any(|p| p.id.starts_with("workflow-root-m-")),
        "detached workflow promise not found; got {:?}",
        promises.iter().map(|p| &p.id).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backpressure_drops_excess_signals_without_error() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config(&tmp)).expect("rt"));
    rt.install_module_from_bytes("m", SIGNAL_ECHO_WASM.to_vec(), None)
        .await
        .expect("install");
    // Capacity is 8; send 9 rapidly without yielding so the forwarder can't drain.
    for i in 0..9 {
        rt.send_signal("m", "echo".into(), vec![i as u8])
            .await
            .expect("send_signal returns Ok even when channel is saturated");
    }
    // No panic, no Err. (The warn log is observable but not asserted here.)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unload_exits_reactor_and_forwarder_cleanly() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config(&tmp)).expect("rt"));
    rt.install_module_from_bytes("m", SIGNAL_ECHO_WASM.to_vec(), None)
        .await
        .expect("install");
    rt.send_signal("m", "echo".into(), b"x".to_vec())
        .await
        .expect("send");
    tokio::time::sleep(Duration::from_millis(50)).await;
    rt.unload_module("m").await.expect("unload");
    assert!(!rt.modules.contains_key("m"));
    // Implicit assertion: no panic, no orphaned task in the runtime's join_handle.
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signal_sent_before_fiber_runs_is_buffered() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config(&tmp)).expect("rt"));
    rt.install_module_from_bytes("m", SIGNAL_ECHO_WASM.to_vec(), None)
        .await
        .expect("install");
    // Immediately after install returns, send WITHOUT yielding.
    rt.send_signal("m", "spawn".into(), b"early".to_vec())
        .await
        .expect("send");
    // Now let the forwarder drain.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let storage = Arc::clone(&rt.storage);
    let tags_json = r#"{"resonate:origin":"module:m"}"#.to_string();
    let promises = storage
        .query(move |db| db.promise_search(None, Some(&tags_json), None, 16))
        .await
        .expect("query");
    assert!(
        promises
            .iter()
            .any(|p| p.id.starts_with("workflow-root-m-")),
        "buffered signal not delivered post-install; got {:?}",
        promises.iter().map(|p| &p.id).collect::<Vec<_>>()
    );
}
