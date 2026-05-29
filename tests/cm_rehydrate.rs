//! Manifest auto-rehydration.

use resonate::cm::{Runtime, RuntimeConfig};
use std::sync::Arc;
use tempfile::TempDir;

const LIFECYCLE_RECORDER_WASM: &[u8] = include_bytes!("fixtures/cm/lifecycle_recorder.wasm");

fn config_for(tmp: &TempDir) -> RuntimeConfig {
    RuntimeConfig {
        // Use SHARED kv db file across runtime instances.
        kv_db_path: tmp.path().join("kv.db").to_string_lossy().into(),
        managed_module_dir: Some(tmp.path().join("modules")),
        // Storage stays :memory: per-instance — rehydrate doesn't depend on Resonate state.
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rehydrate_reinstalls_three_managed_modules() {
    let tmp = TempDir::new().unwrap();
    {
        let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 1"));
        for id in &["modA", "modB", "modC"] {
            rt.install_module_from_bytes(id, LIFECYCLE_RECORDER_WASM.to_vec(), None)
                .await
                .expect("install");
        }
        // Drop without shutdown — simulates crash.
    }
    let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 2"));
    assert_eq!(rt.modules.len(), 0, "fresh runtime should have no modules");
    rt.rehydrate().await.expect("rehydrate");
    assert_eq!(rt.modules.len(), 3, "rehydrate should reinstall all 3");
    for id in &["modA", "modB", "modC"] {
        assert!(rt.modules.contains_key(*id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rehydrate_handles_managed_and_external_paths() {
    let tmp = TempDir::new().unwrap();
    // Write an external wasm file the runtime won't manage.
    let external_dir = tmp.path().join("external");
    tokio::fs::create_dir_all(&external_dir).await.unwrap();
    let external_path = external_dir.join("ext.wasm");
    tokio::fs::write(&external_path, LIFECYCLE_RECORDER_WASM)
        .await
        .unwrap();

    {
        let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 1"));
        rt.install_module_from_bytes("managed", LIFECYCLE_RECORDER_WASM.to_vec(), None)
            .await
            .expect("install managed");
        rt.install_module_from_path("external", &external_path, None)
            .await
            .expect("install external");
    }
    let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 2"));
    rt.rehydrate().await.expect("rehydrate");
    assert!(rt.modules.contains_key("managed"));
    assert!(rt.modules.contains_key("external"));
    // The external file must NOT have been deleted by the first runtime's drop.
    assert!(tokio::fs::metadata(&external_path).await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rehydrate_warns_on_missing_file_and_continues() {
    let tmp = TempDir::new().unwrap();
    {
        let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 1"));
        rt.install_module_from_bytes("a", LIFECYCLE_RECORDER_WASM.to_vec(), None)
            .await
            .expect("install a");
        rt.install_module_from_bytes("b", LIFECYCLE_RECORDER_WASM.to_vec(), None)
            .await
            .expect("install b");
    }
    // Delete one of the managed wasm files BEFORE rehydrate.
    let modules_dir = tmp.path().join("modules");
    tokio::fs::remove_file(modules_dir.join("a.wasm"))
        .await
        .unwrap();

    let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 2"));
    rt.rehydrate()
        .await
        .expect("rehydrate should not fatally error on missing file");
    assert!(!rt.modules.contains_key("a"), "missing file → skipped");
    assert!(rt.modules.contains_key("b"), "intact file → reinstalled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rehydrate_is_idempotent() {
    let tmp = TempDir::new().unwrap();
    {
        let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 1"));
        rt.install_module_from_bytes("x", LIFECYCLE_RECORDER_WASM.to_vec(), None)
            .await
            .expect("install");
    }
    let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt 2"));
    rt.rehydrate().await.expect("rehydrate 1");
    let len_after_first = rt.modules.len();
    rt.rehydrate().await.expect("rehydrate 2");
    assert_eq!(
        rt.modules.len(),
        len_after_first,
        "second rehydrate is no-op"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rehydrate_empty_manifest_is_noop() {
    // No prior installs — fresh KV.
    let tmp = TempDir::new().unwrap();
    let rt = Arc::new(Runtime::new(config_for(&tmp)).expect("rt"));
    rt.rehydrate().await.expect("rehydrate");
    assert_eq!(rt.modules.len(), 0);
}
