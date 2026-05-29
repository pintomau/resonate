//! Integration tests for the file-backed `KvStore`.

use resonate::cm::kv::{KvError, KvStore, ManifestEntry};
use std::path::PathBuf;
use tempfile::TempDir;

#[tokio::test]
async fn put_and_get_round_trip() {
    let kv = KvStore::open(":memory:").expect("open");
    kv.put_user("modA", "greeting", b"hello".to_vec())
        .await
        .expect("put");
    assert_eq!(
        kv.get("modA", "greeting").await.expect("get"),
        Some(b"hello".to_vec())
    );
    assert_eq!(kv.get("modA", "missing").await.expect("get"), None);
}

#[tokio::test]
async fn module_scopes_are_isolated() {
    let kv = KvStore::open(":memory:").expect("open");
    kv.put_user("modA", "key", b"A".to_vec())
        .await
        .expect("put A");
    kv.put_user("modB", "key", b"B".to_vec())
        .await
        .expect("put B");
    assert_eq!(kv.get("modA", "key").await.unwrap(), Some(b"A".to_vec()));
    assert_eq!(kv.get("modB", "key").await.unwrap(), Some(b"B".to_vec()));
}

#[tokio::test]
async fn user_writes_to_reserved_keys_are_rejected() {
    let kv = KvStore::open(":memory:").expect("open");
    let err = kv
        .put_user("modA", "__lifecycle__", b"x".to_vec())
        .await
        .unwrap_err();
    assert!(matches!(err, KvError::ReservedKey { .. }));
    let err = kv.delete_user("modA", "__manifest__").await.unwrap_err();
    assert!(matches!(err, KvError::ReservedKey { .. }));
    // Reads of reserved keys are NOT guarded.
    assert_eq!(kv.get("modA", "__lifecycle__").await.unwrap(), None);
}

#[tokio::test]
async fn put_reserved_bypasses_guard() {
    let kv = KvStore::open(":memory:").expect("open");
    kv.put_reserved("modA", "__lifecycle__", b"bytes".to_vec())
        .await
        .expect("put_reserved");
    assert_eq!(
        kv.get("modA", "__lifecycle__").await.unwrap(),
        Some(b"bytes".to_vec())
    );
    kv.delete_reserved("modA", "__lifecycle__")
        .await
        .expect("delete_reserved");
    assert_eq!(kv.get("modA", "__lifecycle__").await.unwrap(), None);
}

#[tokio::test]
async fn persistence_across_reopen() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("kv.db");
    let path_str = path.to_string_lossy().to_string();
    {
        let kv = KvStore::open(&path_str).expect("open 1");
        kv.put_user("modA", "k", b"persisted".to_vec())
            .await
            .expect("put");
        kv.put_lifecycle("modA", b"life".to_vec())
            .await
            .expect("put_lifecycle");
    }
    let kv = KvStore::open(&path_str).expect("open 2");
    assert_eq!(
        kv.get("modA", "k").await.unwrap(),
        Some(b"persisted".to_vec())
    );
    assert_eq!(
        kv.get_lifecycle("modA").await.unwrap(),
        Some(b"life".to_vec())
    );
}

#[tokio::test]
async fn manifest_crud() {
    let kv = KvStore::open(":memory:").expect("open");
    let entry1 = ManifestEntry {
        module_id: "modA".into(),
        wasm_path: PathBuf::from("/tmp/a.wasm"),
        managed: true,
    };
    let entry2 = ManifestEntry {
        module_id: "modB".into(),
        wasm_path: PathBuf::from("/tmp/b.wasm"),
        managed: false,
    };
    kv.manifest_put(&entry1).await.expect("put 1");
    kv.manifest_put(&entry2).await.expect("put 2");
    let mut list = kv.manifest_list().await.expect("list");
    list.sort_by(|a, b| a.module_id.cmp(&b.module_id));
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].module_id, "modA");
    assert!(list[0].managed);
    assert_eq!(list[1].module_id, "modB");
    assert!(!list[1].managed);

    kv.manifest_remove("modA").await.expect("remove");
    let list = kv.manifest_list().await.expect("list 2");
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].module_id, "modB");
}
