//! `Runtime::shutdown` tests.

use resonate::cm::{Runtime, RuntimeConfig};
use std::sync::Arc;
use tempfile::TempDir;

const LIFECYCLE_RECORDER_WASM: &[u8] = include_bytes!("fixtures/cm/lifecycle_recorder.wasm");

fn config(tmp: &TempDir) -> RuntimeConfig {
    RuntimeConfig {
        kv_db_path: tmp.path().join("kv.db").to_string_lossy().into(),
        managed_module_dir: Some(tmp.path().join("modules")),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_unloads_all_modules() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config(&tmp)).expect("rt"));
    for id in &["modA", "modB", "modC"] {
        rt.install_module_from_bytes(id, LIFECYCLE_RECORDER_WASM.to_vec(), None)
            .await
            .expect("install");
    }
    assert_eq!(rt.modules.len(), 3);
    rt.shutdown().await.expect("shutdown");
    assert!(rt.modules.is_empty(), "all modules unloaded");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_is_idempotent() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config(&tmp)).expect("rt"));
    rt.install_module_from_bytes("solo", LIFECYCLE_RECORDER_WASM.to_vec(), None)
        .await
        .expect("install");
    rt.shutdown().await.expect("shutdown 1");
    rt.shutdown()
        .await
        .expect("shutdown 2 — empty registry is Ok(())");
}
