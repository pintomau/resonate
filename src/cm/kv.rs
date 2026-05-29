//! File-backed per-module key-value store backed by SQLite.
//!
//! One `KvStore` per `Runtime`. Owns its own `rusqlite::Connection` (separate
//! file from Resonate's storage — spec §4.3). All async methods wrap blocking
//! rusqlite work via `tokio::task::spawn_blocking`.
//!
//! Reserved keys (prefix `__`) cannot be written via the user-facing
//! `put_user`/`delete_user` paths — host imports trampoline through these.
//! Runtime internals use `put_reserved`/`delete_reserved` for `__lifecycle__`
//! and `__manifest__`. Reads (`get`) are unguarded — spec only reserves writes.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum KvError {
    #[error("kv backend error: {0}")]
    Backend(String),
    #[error("reserved key: {key}")]
    ReservedKey { key: String },
    #[error("kv serialization: {0}")]
    Serialization(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub module_id: String,
    pub wasm_path: PathBuf,
    pub managed: bool,
}

const RESERVED_KEY_LIFECYCLE: &str = "__lifecycle__";
const RESERVED_KEY_MANIFEST: &str = "__manifest__";

fn is_reserved(key: &str) -> bool {
    key.starts_with("__")
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub struct KvStore {
    conn: Arc<Mutex<Connection>>,
}

impl KvStore {
    pub fn open(path: &str) -> Result<Self, KvError> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_FULL_MUTEX,
        )
        .map_err(|e| KvError::Backend(e.to_string()))?;

        // Mirror Resonate's SqliteStorage PRAGMA set
        // (resonate/src/persistence/persistence_sqlite.rs:28-39).
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA foreign_keys = ON;
             PRAGMA synchronous = NORMAL;",
        )
        .map_err(|e| KvError::Backend(e.to_string()))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS kv (
                module_id  TEXT NOT NULL,
                key        TEXT NOT NULL,
                value      BLOB NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (module_id, key)
            )",
            [],
        )
        .map_err(|e| KvError::Backend(e.to_string()))?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub async fn get(&self, module_id: &str, key: &str) -> Result<Option<Vec<u8>>, KvError> {
        let conn = Arc::clone(&self.conn);
        let module_id = module_id.to_string();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT value FROM kv WHERE module_id = ?1 AND key = ?2")
                .map_err(|e| KvError::Backend(e.to_string()))?;
            let mut rows = stmt
                .query(params![module_id, key])
                .map_err(|e| KvError::Backend(e.to_string()))?;
            match rows.next().map_err(|e| KvError::Backend(e.to_string()))? {
                Some(row) => {
                    let v: Vec<u8> = row.get(0).map_err(|e| KvError::Backend(e.to_string()))?;
                    Ok(Some(v))
                }
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| KvError::Backend(format!("join: {e}")))?
    }

    pub async fn put_user(
        &self,
        module_id: &str,
        key: &str,
        value: Vec<u8>,
    ) -> Result<(), KvError> {
        if is_reserved(key) {
            return Err(KvError::ReservedKey { key: key.into() });
        }
        self.put_internal(module_id, key, value).await
    }

    pub async fn delete_user(&self, module_id: &str, key: &str) -> Result<(), KvError> {
        if is_reserved(key) {
            return Err(KvError::ReservedKey { key: key.into() });
        }
        self.delete_internal(module_id, key).await
    }

    pub async fn put_reserved(
        &self,
        module_id: &str,
        key: &str,
        value: Vec<u8>,
    ) -> Result<(), KvError> {
        self.put_internal(module_id, key, value).await
    }

    pub async fn delete_reserved(&self, module_id: &str, key: &str) -> Result<(), KvError> {
        self.delete_internal(module_id, key).await
    }

    async fn put_internal(
        &self,
        module_id: &str,
        key: &str,
        value: Vec<u8>,
    ) -> Result<(), KvError> {
        let conn = Arc::clone(&self.conn);
        let module_id = module_id.to_string();
        let key = key.to_string();
        let now = now_ms();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT INTO kv (module_id, key, value, updated_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(module_id, key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                params![module_id, key, value, now],
            )
            .map_err(|e| KvError::Backend(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| KvError::Backend(format!("join: {e}")))?
    }

    async fn delete_internal(&self, module_id: &str, key: &str) -> Result<(), KvError> {
        let conn = Arc::clone(&self.conn);
        let module_id = module_id.to_string();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "DELETE FROM kv WHERE module_id = ?1 AND key = ?2",
                params![module_id, key],
            )
            .map_err(|e| KvError::Backend(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| KvError::Backend(format!("join: {e}")))?
    }

    pub async fn get_lifecycle(&self, module_id: &str) -> Result<Option<Vec<u8>>, KvError> {
        self.get(module_id, RESERVED_KEY_LIFECYCLE).await
    }

    pub async fn put_lifecycle(&self, module_id: &str, bytes: Vec<u8>) -> Result<(), KvError> {
        self.put_reserved(module_id, RESERVED_KEY_LIFECYCLE, bytes)
            .await
    }

    pub async fn manifest_put(&self, entry: &ManifestEntry) -> Result<(), KvError> {
        let bytes = serde_json::to_vec(entry).map_err(|e| KvError::Serialization(e.to_string()))?;
        self.put_reserved(&entry.module_id, RESERVED_KEY_MANIFEST, bytes)
            .await
    }

    pub async fn manifest_remove(&self, module_id: &str) -> Result<(), KvError> {
        self.delete_reserved(module_id, RESERVED_KEY_MANIFEST).await
    }

    pub async fn manifest_list(&self) -> Result<Vec<ManifestEntry>, KvError> {
        let conn = Arc::clone(&self.conn);
        let bytes_list: Vec<Vec<u8>> =
            tokio::task::spawn_blocking(move || -> Result<Vec<Vec<u8>>, KvError> {
                let conn = conn.lock().unwrap();
                let mut stmt = conn
                    .prepare("SELECT value FROM kv WHERE key = ?1")
                    .map_err(|e| KvError::Backend(e.to_string()))?;
                let rows = stmt
                    .query_map(params![RESERVED_KEY_MANIFEST], |row| {
                        row.get::<_, Vec<u8>>(0)
                    })
                    .map_err(|e| KvError::Backend(e.to_string()))?;
                let mut out = Vec::new();
                for r in rows {
                    out.push(r.map_err(|e| KvError::Backend(e.to_string()))?);
                }
                Ok(out)
            })
            .await
            .map_err(|e| KvError::Backend(format!("join: {e}")))??;

        let mut entries = Vec::with_capacity(bytes_list.len());
        for b in bytes_list {
            let entry: ManifestEntry =
                serde_json::from_slice(&b).map_err(|e| KvError::Serialization(e.to_string()))?;
            entries.push(entry);
        }
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn schema_idempotent_reopen() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("kv.db");
        let p = path.to_string_lossy().to_string();
        let _ = KvStore::open(&p).expect("open 1");
        let _ = KvStore::open(&p).expect("open 2");
    }

    #[test]
    fn reserved_key_check() {
        assert!(is_reserved("__lifecycle__"));
        assert!(is_reserved("__manifest__"));
        assert!(is_reserved("__"));
        assert!(!is_reserved("foo"));
        assert!(!is_reserved("_x")); // single underscore is not reserved
    }

    #[tokio::test]
    async fn manifest_serde_roundtrip() {
        let kv = KvStore::open(":memory:").unwrap();
        let entry = ManifestEntry {
            module_id: "modA".into(),
            wasm_path: PathBuf::from("/some/path with spaces/x.wasm"),
            managed: true,
        };
        kv.manifest_put(&entry).await.unwrap();
        let list = kv.manifest_list().await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].module_id, "modA");
        assert_eq!(
            list[0].wasm_path,
            PathBuf::from("/some/path with spaces/x.wasm")
        );
        assert!(list[0].managed);
    }
}
