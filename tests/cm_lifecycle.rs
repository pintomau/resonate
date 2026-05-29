//! Lifecycle bridging — verifies `resume(prior)` on install and `suspend()`
//! on unload, plus a KV roundtrip across re-install.

use resonate::cm::{Runtime, RuntimeConfig};
use std::sync::Arc;
use tempfile::TempDir;

const LIFECYCLE_RECORDER_WASM: &[u8] = include_bytes!("fixtures/cm/lifecycle_recorder.wasm");

fn config_with_tempfiles(tmp: &TempDir) -> RuntimeConfig {
    RuntimeConfig {
        kv_db_path: tmp.path().join("kv.db").to_string_lossy().into(),
        managed_module_dir: Some(tmp.path().join("modules")),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_install_resumes_with_none() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config_with_tempfiles(&tmp)).expect("rt"));
    rt.install_module_from_bytes("mod1", LIFECYCLE_RECORDER_WASM.to_vec(), None)
        .await
        .expect("install");
    // resume(None) → recorder writes empty bytes to kv["recorded_resume"]
    assert_eq!(
        rt.kv.get("mod1", "recorded_resume").await.unwrap(),
        Some(Vec::new())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unload_calls_suspend_and_persists_bytes() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config_with_tempfiles(&tmp)).expect("rt"));
    rt.install_module_from_bytes("mod1", LIFECYCLE_RECORDER_WASM.to_vec(), None)
        .await
        .expect("install");
    // Seed pending_state through the kv API directly (bypass workflow dispatch).
    rt.kv
        .put_user("mod1", "pending_state", b"SAVED".to_vec())
        .await
        .unwrap();
    rt.unload_module("mod1").await.expect("unload");
    // suspend returned b"SAVED" → KV's __lifecycle__ now contains it.
    assert_eq!(
        rt.kv.get_lifecycle("mod1").await.unwrap(),
        Some(b"SAVED".to_vec())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reinstall_with_none_loads_kv_lifecycle_into_resume() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config_with_tempfiles(&tmp)).expect("rt"));
    rt.kv.put_lifecycle("mod1", b"PREV".to_vec()).await.unwrap();
    // Install with prior=None → should auto-load PREV and pass to resume.
    rt.install_module_from_bytes("mod1", LIFECYCLE_RECORDER_WASM.to_vec(), None)
        .await
        .expect("install");
    assert_eq!(
        rt.kv.get("mod1", "recorded_resume").await.unwrap(),
        Some(b"PREV".to_vec())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_prior_lifecycle_overrides_kv() {
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config_with_tempfiles(&tmp)).expect("rt"));
    rt.kv
        .put_lifecycle("mod1", b"KV_VALUE".to_vec())
        .await
        .unwrap();
    rt.install_module_from_bytes(
        "mod1",
        LIFECYCLE_RECORDER_WASM.to_vec(),
        Some(b"EXPLICIT".to_vec()),
    )
    .await
    .expect("install");
    // resume saw EXPLICIT, not KV_VALUE.
    assert_eq!(
        rt.kv.get("mod1", "recorded_resume").await.unwrap(),
        Some(b"EXPLICIT".to_vec())
    );
}
