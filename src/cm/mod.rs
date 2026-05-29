// The cm module is compiled twice in this crate (once for the lib, once for
// the bin via `mod cm;` in main.rs). Many items here are part of the lib's
// public surface (used by integration tests and external consumers) but are
// not reached from `resonate serve` itself, so the bin's view sees them as
// dead. Allowing dead_code at the module root keeps the bin clean without
// scattering individual allows across every pub-but-bin-unused item.
#![allow(dead_code)]

//! resonate-cm-runtime — Component-model-async live runtime for Resonate
//! durable modules.
//!
//! A *module* is a WebAssembly component compiled against the `resonate:cm`
//! WIT world (see `wit/world.wit`). It exports zero or more **workflows**
//! (named, durable, fenced functions) and a **reactor** (a long-running
//! handler that receives `Signal` records via a host stream). The runtime:
//!
//! 1. Compiles, instantiates, and drives the component inside a `wasmtime`
//!    `Store::run_concurrent` body.
//! 2. Multiplexes workflow dispatch, reactor signals, lease heartbeats, and
//!    graceful unload over a single `tokio::select!` loop per module (see
//!    `crate::cm::module::loop::module_loop`).
//! 3. Persists durable state across two layers: Resonate storage (promises,
//!    tasks, lineage) and a file-backed [`KvStore`] (per-module user state +
//!    `__lifecycle__` bytes + module manifest).
//!
//! See `resonate-cm/docs/ARCHITECTURE.md` for the full architecture
//! reference; that's the canonical doc for the fiber model, dispatch flow,
//! and persistence layers.
//!
//! # Minimal guest workflow
//!
//! Guests are built with `wit-bindgen` against `wit/world.wit`. A workflow
//! that increments a counter and reads it back looks like:
//!
//! ```text
//! wit_bindgen::generate!({ path: "wit/world.wit", world: "cm", async: true });
//!
//! struct Component;
//!
//! impl exports::resonate::cm::meta::Guest for Component {
//!     async fn workflows() -> Vec<String> { vec!["increment".into()] }
//!     async fn topics()    -> Vec<String> { vec![] }
//! }
//!
//! impl exports::resonate::cm::guest::Guest for Component {
//!     async fn invoke_workflow(
//!         ctx: resonate::cm::ctx::Workflow,
//!         name: String,
//!         _args: Vec<u8>,
//!     ) -> Result<Vec<u8>, String> {
//!         match name.as_str() {
//!             "increment" => {
//!                 let prev = resonate::cm::kv::get("counter".into())
//!                     .map(|b| u64::from_le_bytes(b.try_into().unwrap_or([0; 8])))
//!                     .unwrap_or(0);
//!                 let next = prev + 1;
//!                 resonate::cm::kv::put("counter".into(), next.to_le_bytes().to_vec());
//!                 Ok(next.to_le_bytes().to_vec())
//!             }
//!             _ => Err(format!("unknown workflow: {name}")),
//!         }
//!     }
//!     async fn invoke_reactor(
//!         _r: resonate::cm::ctx::Reactor,
//!         _signals: wit_bindgen::rt::Stream<resonate::cm::types::Signal>,
//!     ) {}
//! }
//!
//! resonate::cm::guest::export!(Component);
//! ```
//!
//! See `tests/fixtures/*/src/lib.rs` for fixtures exercising every host
//! import: `parent_run` (`workflow.run`), `parent_rpc` (`workflow.rpc`),
//! `detached` (`workflow.detached`), `sleeper` (`workflow.sleep`),
//! `promise_workflows` (`workflow.promise`), `publisher` (`workflow.publish`),
//! `signal_echo` (reactor + `reactor.detached`), `lifecycle_recorder`
//! (`lifecycle.resume` + `lifecycle.suspend` + `kv.*`).

pub mod error;
pub use error::RuntimeError;

// ctx and host are exposed publicly so integration tests in tests/ can access
// Ctx and the generated bindings (Cm, etc.) directly.
pub mod ctx;
pub(crate) mod dispatcher;
pub mod host;
pub(crate) mod instance;

pub mod fences;
pub mod fiber;
pub mod lineage;
pub mod module;

pub mod kv;
#[allow(unused_imports)]
pub use kv::{KvError, KvStore, ManifestEntry};

// Engine-loop simulator used by the concurrent property tests.
#[cfg(feature = "test-simulator")]
pub mod test_simulator;

pub mod runtime_hooks;
pub use runtime_hooks::RuntimeHooks;

use std::path::PathBuf;
use std::sync::Arc;

// ── Config ────────────────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct RuntimeConfig {
    /// SQLite URL for the Resonate storage backing this runtime. Defaults
    /// to `":memory:"` so unit/integration tests don't write files. Production
    /// callers (UniFFI / Android) set this to a file path.
    pub resonate_db_path: String,

    /// Path for the KV SQLite database (per-module user state + lifecycle
    /// bytes + manifest).
    pub kv_db_path: String,

    /// Resonate task lease timeout in ms. Drives heartbeat cadence
    /// (`lease_timeout_ms / 3`) and the TTL passed to `task_release` during
    /// the `unload_module` drain.
    pub lease_timeout_ms: u64,

    pub poll_interval_ms: u64,

    /// Capacity of the per-module `signal_rx` mpsc channel.
    pub signal_channel_capacity: usize,

    pub kv_flush_interval_ms: u64,
    pub worker_threads: usize,

    /// Directory where `install_module_from_bytes` writes the WASM file
    /// so that crash recovery can re-read it via the manifest. Defaults
    /// to `env::temp_dir().join("resonate-cm")` via
    /// `effective_managed_module_dir`. Android operators set this to
    /// `filesDir/resonate-modules/` for stable cross-restart paths.
    pub managed_module_dir: Option<PathBuf>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            resonate_db_path: ":memory:".to_string(),
            kv_db_path: ":memory:".to_string(),
            lease_timeout_ms: 30_000,
            poll_interval_ms: 100,
            signal_channel_capacity: 256,
            kv_flush_interval_ms: 100,
            worker_threads: 2,
            managed_module_dir: None,
        }
    }
}

impl RuntimeConfig {
    /// Resolve the effective managed-module directory: caller-supplied path
    /// if set, otherwise `env::temp_dir().join("resonate-cm")`.
    pub(crate) fn effective_managed_module_dir(&self) -> PathBuf {
        self.managed_module_dir
            .clone()
            .unwrap_or_else(|| std::env::temp_dir().join("resonate-cm"))
    }
}

// ── Runtime ────────────────────────────────────────────────────────────────────

/// Resonate component-model-async runtime.
///
/// # Lifecycle — two distinct teardown paths
///
/// There are **two** teardown shapes, and picking the wrong one is a real
/// footgun:
///
/// ## `drop(rt)` — preserve state for the next boot
///
/// ```ignore
/// drop(rt);   // or just let it fall out of scope
/// ```
///
/// **This is what a server (`resonate serve`, an in-process driver, the
/// `resonate-cm-demo` crate, …) should use on SIGTERM.** No
/// `lifecycle::suspend` runs, no manifest entries are removed, no managed
/// wasm files are deleted, no in-flight tasks are released. The next
/// `Runtime::new` + `rehydrate()` recovers from the on-disk
/// `__manifest__` and `__lifecycle__` records, and any orphaned tasks get
/// re-dispatched via the engine's lease/retry path. The only state lost
/// is in-flight signals that hadn't reached the engine yet — those are
/// best-effort by design (see `resonate-cm/docs/ARCHITECTURE.md` §6).
///
/// Async lifecycle work in `Drop` is a Tokio antipattern (no runtime
/// guaranteed at drop time), so `Drop` is intentionally a no-op. The
/// Resonate Rust SDK follows the same pattern via `Resonate::stop()`.
///
/// ## `rt.shutdown().await?` — uninstall all modules, then drop
///
/// ```ignore
/// rt.shutdown().await?;
/// drop(rt);
/// ```
///
/// **`shutdown()` is destructive.** It iterates the module registry and
/// calls [`Runtime::unload_module`] on every entry, which:
///
/// 1. Runs the guest's `lifecycle::suspend` and persists the bytes to
///    `kv["__lifecycle__"]`.
/// 2. **Removes the module's `__manifest__` entry** (so the next boot
///    won't rehydrate it).
/// 3. **Deletes the managed wasm file** under `managed_module_dir`.
///
/// This is appropriate for an **embedded** use case (Android,
/// UniFFI-driven app teardown) where stopping the runtime *means* the
/// operator is done with these modules. It is **not** what you want on a
/// server SIGTERM — using it there silently turns every restart into a
/// fresh install, defeating durability.
///
/// Rule of thumb: call `shutdown()` only when you explicitly want to
/// remove modules from disk. Otherwise, drop.
pub struct Runtime {
    config: RuntimeConfig,

    /// Registry of live module entries keyed by module ID. Each entry's
    /// `module_loop` runs on its own `tokio::spawn`'d task — modules don't
    /// share a worker.
    pub modules: module::ModuleRegistry,

    /// Resonate persistence layer. Shared between all module loops and the
    /// dispatcher. In-memory SQLite by default; overridable via
    /// `RuntimeConfig::resonate_db_path` or `Runtime::new_with_storage`.
    pub storage: Arc<crate::persistence::Storage>,

    /// File-backed per-module key-value store. Shared across all module
    /// loops. Owns its own SQLite connection (separate file from `storage`).
    /// Constructed from `config.kv_db_path`.
    pub kv: Arc<KvStore>,

    /// Workflow-exit hook. Under the `test-simulator` feature, tracks exit
    /// count and notifies waiters; in production, a ZST no-op. The
    /// `#[allow(dead_code)]` is necessary because the field is only read
    /// under the feature.
    #[allow(dead_code)]
    pub(crate) hooks: Arc<RuntimeHooks>,
}

impl Runtime {
    /// Construct a new Runtime backed by SQLite storage at
    /// `config.resonate_db_path` (defaults to `":memory:"`).
    pub fn new(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        let storage = build_default_storage(&config)?;
        let kv = Arc::new(KvStore::open(&config.kv_db_path)?);
        Ok(Self {
            config,
            modules: Arc::new(dashmap::DashMap::new()),
            storage,
            kv,
            hooks: Arc::new(RuntimeHooks::new()),
        })
    }

    /// Construct a Runtime with a caller-supplied storage backend.
    ///
    /// Useful for tests that want to share a single storage across multiple
    /// `Runtime` instances, or for production callers that construct storage
    /// externally. Fallible because `KvStore::open` can fail.
    pub fn new_with_storage(
        config: RuntimeConfig,
        storage: Arc<crate::persistence::Storage>,
    ) -> Result<Self, RuntimeError> {
        let kv = Arc::new(KvStore::open(&config.kv_db_path)?);
        Ok(Self {
            config,
            modules: Arc::new(dashmap::DashMap::new()),
            storage,
            kv,
            hooks: Arc::new(RuntimeHooks::new()),
        })
    }

    /// Returns the active configuration. Useful for tests and diagnostics.
    pub fn config(&self) -> &RuntimeConfig {
        &self.config
    }

    /// Destructive shutdown — iterates `self.modules` and calls
    /// `unload_module(id)` per entry. Each `unload_module` runs the full
    /// drain sequence: `lifecycle::suspend`, in-flight task release,
    /// `__manifest__` remove, **and managed wasm file delete**. Returns the
    /// first error encountered, or `Ok(())` if every module unloaded
    /// cleanly.
    ///
    /// **Do not call this from a server's SIGTERM handler.** Removing the
    /// manifest + wasm files defeats rehydrate on the next boot — the
    /// runtime comes back empty. Use plain `drop(rt)` instead; the
    /// architecture's crash-equivalent Drop semantics give you graceful
    /// state preservation. See the [`Runtime`] doc for the full split
    /// between the two teardown shapes.
    ///
    /// Use `shutdown()` only when the caller explicitly wants to remove
    /// every module from disk (Android/UniFFI teardown, an admin "wipe"
    /// command, etc.).
    ///
    /// Calling on a runtime with no installed modules is `Ok(())`. Calling
    /// twice in a row is idempotent (the second call finds an empty
    /// registry).
    pub async fn shutdown(&self) -> Result<(), RuntimeError> {
        // Snapshot ids upfront — unload_module removes from the registry as
        // it goes, which would invalidate a live DashMap iterator.
        let ids: Vec<String> = self.modules.iter().map(|e| e.key().clone()).collect();
        let mut first_error: Option<RuntimeError> = None;
        for id in ids {
            if let Err(e) = self.unload_module(&id).await {
                tracing::warn!(module_id = %id, ?e, "shutdown: unload_module failed");
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Deliver one signal to a single module's reactor fiber.
    ///
    /// Routes via the module's `signal_tx` mpsc channel; the
    /// `MpscStreamProducer` drains it from inside `Store::run_concurrent`.
    ///
    /// - Full channel → log warn, return `Ok(())` (matches `CmDispatcher`'s
    ///   saturated-channel behavior — in-flight reactor signals are
    ///   best-effort and may be lost).
    /// - Closed channel → `Err(RuntimeError::ModuleNotFound)`.
    /// - Unknown module_id → `Err(RuntimeError::ModuleNotFound)`.
    pub async fn send_signal(
        &self,
        module_id: &str,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<(), RuntimeError> {
        let entry = self
            .modules
            .get(module_id)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| RuntimeError::ModuleNotFound(module_id.into()))?;
        let sig = crate::cm::module::Signal { topic, payload };
        match entry.signal_tx.try_send(sig) {
            Ok(()) => Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(
                    module_id = %module_id,
                    "send_signal: channel saturated, signal dropped"
                );
                Ok(())
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                Err(RuntimeError::ModuleNotFound(module_id.into()))
            }
        }
    }

    /// Read a module's live in-memory state by calling its `state::read-state`
    /// export, routed through the module loop (so the read is serialized
    /// against in-flight workflows/signals). Returns `None` if the module holds
    /// no value for `key`. Symmetric with [`Runtime::send_signal`].
    pub async fn get_state(
        &self,
        module_id: &str,
        key: &str,
    ) -> Result<Option<Vec<u8>>, RuntimeError> {
        let entry = self
            .modules
            .get(module_id)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| RuntimeError::ModuleNotFound(module_id.into()))?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        entry
            .query_tx
            .send(crate::cm::module::StateQuery {
                key: key.to_string(),
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::ModuleNotFound(module_id.into()))?;
        rx.await.map_err(|_| {
            RuntimeError::Internal(format!("get_state({module_id}): module loop dropped reply"))
        })
    }

    /// Re-install every module recorded in the `__manifest__` KV entries.
    /// Idempotent — already-installed modules are skipped.
    ///
    /// Per-entry failures are logged and skipped — only an error reading the
    /// manifest itself is fatal:
    /// - Missing wasm file (`io::ErrorKind::NotFound`) → `warn!`+continue.
    /// - `RuntimeError::LifecycleResume` → `error!`+continue.
    /// - `RuntimeError::WasmCompile` → `error!`+continue.
    /// - Any other error → returned immediately (fatal).
    ///
    /// Each entry's `prior_lifecycle` is passed as `None`, which causes
    /// `install_module_*` to auto-load from `kv[__lifecycle__]` (Task 3).
    ///
    /// Typical caller flow: construct `Runtime`, call `rehydrate()`, then
    /// let Resonate's `outgoing_execute` route any in-flight tasks back to
    /// the newly-installed modules.
    pub async fn rehydrate(&self) -> Result<(), RuntimeError> {
        let entries = self.kv.manifest_list().await?;
        for entry in entries {
            if self.modules.contains_key(&entry.module_id) {
                tracing::debug!(
                    module_id = %entry.module_id,
                    "rehydrate: already installed, skipping"
                );
                continue;
            }
            let result = if entry.managed {
                match tokio::fs::read(&entry.wasm_path).await {
                    Ok(bytes) => {
                        self.install_module_from_bytes(&entry.module_id, bytes, None)
                            .await
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        tracing::warn!(
                            module_id = %entry.module_id,
                            path = %entry.wasm_path.display(),
                            "rehydrate: managed wasm file missing, skipping"
                        );
                        continue;
                    }
                    Err(e) => Err(RuntimeError::Io(e)),
                }
            } else {
                self.install_module_from_path(&entry.module_id, &entry.wasm_path, None)
                    .await
            };
            match result {
                Ok(()) => continue,
                Err(RuntimeError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                    tracing::warn!(
                        module_id = %entry.module_id,
                        path = %entry.wasm_path.display(),
                        "rehydrate: external wasm file missing, skipping"
                    );
                }
                Err(RuntimeError::LifecycleResume(msg)) => {
                    tracing::error!(
                        module_id = %entry.module_id,
                        %msg,
                        "rehydrate: lifecycle::resume failed"
                    );
                }
                Err(RuntimeError::WasmCompile(msg)) => {
                    tracing::error!(
                        module_id = %entry.module_id,
                        %msg,
                        "rehydrate: compile failed"
                    );
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Test-only API for synchronizing on workflow exits.
#[cfg(feature = "test-simulator")]
impl Runtime {
    pub fn workflow_exit_count(&self) -> u64 {
        self.hooks.workflow_exit_count()
    }

    pub async fn wait_for_exits(&self, start: u64, n: u64) {
        self.hooks.wait_for_exits(start, n).await;
    }

    pub fn hooks_for_test(&self) -> &Arc<RuntimeHooks> {
        &self.hooks
    }
}

/// Build an in-memory (or file-backed) SQLite `Storage` from `config`.
///
/// The `task_retry_timeout` mirrors the default used by `resonate`'s own
/// server config (30 000 ms) — callers that need a different value should
/// use `Runtime::new_with_storage` and construct `Storage` directly.
fn build_default_storage(
    config: &RuntimeConfig,
) -> Result<Arc<crate::persistence::Storage>, RuntimeError> {
    use crate::persistence::{persistence_sqlite::SqliteStorage, Storage};

    let task_retry_timeout = config.lease_timeout_ms as i64;
    let sqlite = SqliteStorage::open(&config.resonate_db_path, task_retry_timeout)
        .map_err(|e| RuntimeError::Storage(e.to_string()))?;
    Ok(Arc::new(Storage::Sqlite(sqlite)))
}
