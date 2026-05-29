//! Module install and unload paths.
//!
//! Two install entry points share a common body (`do_install_bytes`):
//! - `install_module_from_bytes` — persists the WASM bytes to
//!   `config.managed_module_dir/{id}.wasm` and writes a `ManifestEntry {
//!   managed: true, wasm_path }`.
//! - `install_module_from_path` — canonicalizes a caller-supplied path and
//!   writes a `ManifestEntry { managed: false, wasm_path }`.
//!
//! The shared body:
//! 1. Records a settled `module:{id}` lineage-root promise in Resonate
//!    storage so child-task tags can root at the module.
//! 2. Compiles the component, builds the linker, instantiates the guest
//!    asynchronously, calls `lifecycle::resume(prior)`, then spawns
//!    `module_loop`. Compile failures surface to the caller as
//!    `RuntimeError::WasmCompile` rather than being lost in a background log.
//! 3. Resolves effective `prior_lifecycle` bytes: an explicit override wins
//!    over the KV `__lifecycle__` lookup.
//!
//! `unload_module` snapshots the manifest entry, signals the loop to drain
//! (which calls `lifecycle::suspend` and persists the returned bytes), then
//! removes the manifest entry and best-effort deletes the managed WASM file.

use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};
use wasmtime::Store;

use crate::persistence::PromiseCreateParams;

use crate::cm::ctx::Ctx;
use crate::cm::error::RuntimeError;
use crate::cm::host::bindings::Cm;
use crate::cm::host::{build_engine, build_linker, compile_component};
use crate::cm::kv::ManifestEntry;
use crate::cm::lineage::lineage_root_tags;
use crate::cm::Runtime;

use super::{module_loop, ModuleEntry, Signal};

impl Runtime {
    /// Back-compat shim — preserves the original signature so older callers
    /// compile unchanged. Delegates to `install_module_from_bytes`.
    pub async fn install_module(
        &self,
        module_id: &str,
        bytes: Vec<u8>,
        prior_lifecycle: Option<Vec<u8>>,
    ) -> Result<(), RuntimeError> {
        self.install_module_from_bytes(module_id, bytes, prior_lifecycle)
            .await
    }

    /// Install a module by id from in-memory bytes.
    ///
    /// Writes the bytes to `config.managed_module_dir/{id}.wasm`, records a
    /// `ManifestEntry { managed: true }` in KV, then proceeds with the
    /// standard install body (compile → instantiate → resume → spawn loop).
    pub async fn install_module_from_bytes(
        &self,
        module_id: &str,
        bytes: Vec<u8>,
        prior_lifecycle: Option<Vec<u8>>,
    ) -> Result<(), RuntimeError> {
        let dir = self.config.effective_managed_module_dir();
        tokio::fs::create_dir_all(&dir).await?;
        let wasm_path = dir.join(format!("{module_id}.wasm"));
        tokio::fs::write(&wasm_path, &bytes).await?;
        self.do_install_bytes(
            module_id,
            bytes,
            wasm_path,
            /*managed=*/ true,
            prior_lifecycle,
        )
        .await
    }

    /// Install a module by id from a file path. The path is canonicalized
    /// and recorded as a non-managed (external) manifest entry — `unload`
    /// will NOT delete the file.
    pub async fn install_module_from_path(
        &self,
        module_id: &str,
        path: impl AsRef<Path>,
        prior_lifecycle: Option<Vec<u8>>,
    ) -> Result<(), RuntimeError> {
        let wasm_path = path.as_ref().canonicalize()?;
        let bytes = tokio::fs::read(&wasm_path).await?;
        self.do_install_bytes(
            module_id,
            bytes,
            wasm_path,
            /*managed=*/ false,
            prior_lifecycle,
        )
        .await
    }

    // ── private helper: shared install body ──────────────────────────────────
    async fn do_install_bytes(
        &self,
        module_id: &str,
        bytes: Vec<u8>,
        wasm_path: std::path::PathBuf,
        managed: bool,
        prior_lifecycle: Option<Vec<u8>>,
    ) -> Result<(), RuntimeError> {
        // 1. Settled `module:{id}` lineage-root promise.
        let tags = lineage_root_tags(module_id);
        let id = format!("module:{}", module_id);
        let now = system_time_ms();
        let storage = Arc::clone(&self.storage);
        let id_clone = id.clone();
        let tags_clone = tags.clone();
        storage
            .transact(move |db| {
                db.promise_create(&PromiseCreateParams {
                    id: &id_clone,
                    state: "resolved",
                    param_headers: None,
                    param_data: None,
                    tags: &tags_clone,
                    timeout_at: i64::MAX,
                    created_at: now,
                    settled_at: Some(now),
                    already_timedout: false,
                    address: None,
                })
            })
            .await
            .map_err(|e| RuntimeError::Storage(e.to_string()))?;

        // 2. Idempotent reinstall.
        if self.modules.contains_key(module_id) {
            return Ok(());
        }

        // 3. Manifest entry. Persist BEFORE instantiation so rehydrate sees
        //    the entry even if a subsequent step fails (the user can retry
        //    rehydrate or explicit re-install).
        let entry = ManifestEntry {
            module_id: module_id.to_string(),
            wasm_path: wasm_path.clone(),
            managed,
        };
        self.kv.manifest_put(&entry).await?;

        // 4. Compile + instantiate (Task 1).
        let engine = build_engine()?;
        let component = compile_component(&engine, &bytes)
            .map_err(|e| RuntimeError::WasmCompile(e.to_string()))?;
        let mut linker = build_linker(&engine)?;
        Cm::add_to_linker::<Ctx, Ctx>(&mut linker, |ctx| ctx)
            .map_err(|e| RuntimeError::Wasmtime(e.to_string()))?;

        let pid = format!(
            "resonate-cm-{}-{}",
            module_id,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );

        let ctx = Ctx::new(
            module_id.to_string(),
            Arc::clone(&self.storage),
            pid.clone(),
            Arc::clone(&self.kv),
        );
        let mut store = Store::new(&engine, ctx);
        let cm: Cm = Cm::instantiate_async(&mut store, &component, &linker)
            .await
            .map_err(|e| RuntimeError::Wasmtime(e.to_string()))?;
        let cm = Arc::new(cm);
        {
            let data = store.data_mut();
            *data.cm.lock().unwrap() = Some(Arc::clone(&cm));
        }

        // 5. Resolve effective prior-lifecycle bytes — explicit override wins;
        //    otherwise fall back to KV's stored __lifecycle__ (set by the
        //    previous orderly suspend).
        let effective = match prior_lifecycle {
            Some(b) => Some(b),
            None => self.kv.get_lifecycle(module_id).await?,
        };

        // 6. Call lifecycle::resume(effective) on the guest. The bindgen-
        //    generated `call_resume` for an async WIT func takes
        //    `&Accessor<_, _>` (concurrent shape), so we have to wrap the
        //    call in a one-shot Store::run_concurrent body. The cm clone is
        //    pulled from inside the accessor to keep the closure 'static-
        //    capturing-friendly.
        let resume_result: wasmtime::Result<wasmtime::Result<(), RuntimeError>> =
            wasmtime::Store::run_concurrent(
                &mut store,
                async move |accessor: &wasmtime::component::Accessor<Ctx>| {
                    let cm_local =
                        accessor.with(|mut a| a.get().cm.lock().unwrap().as_ref().map(Arc::clone));
                    let cm_local = match cm_local {
                        Some(c) => c,
                        None => {
                            return Err::<(), RuntimeError>(RuntimeError::Internal(
                                "lifecycle::resume: Cm not initialized".into(),
                            ))
                        }
                    };
                    let host_accessor = accessor.with_getter::<Ctx>(|t| t);
                    cm_local
                        .resonate_cm_lifecycle()
                        .call_resume(&host_accessor, effective)
                        .await
                        .map_err(|e| RuntimeError::LifecycleResume(e.to_string()))
                },
            )
            .await;

        match resume_result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(e) => return Err(RuntimeError::LifecycleResume(e.to_string())),
        }

        // 7. Spawn module_loop with the pre-built store + cm + kv.
        //    The signal channel is typed `Signal` so the reactor's signal
        //    stream carries the bindgen-generated record directly. The
        //    forwarder watch lets module_loop's unload arm pre-emptively
        //    close the reactor stream BEFORE lifecycle::suspend runs (so
        //    suspend never races with an in-flight reactor invocation).
        let (signal_tx, signal_rx) = mpsc::channel::<Signal>(self.config.signal_channel_capacity);
        let (handler_req_tx, handler_req_rx) = mpsc::channel(64);
        let (unload_tx, unload_rx) = watch::channel(false);
        let (forwarder_unload_tx, forwarder_unload_rx) = watch::channel(false);
        let (query_tx, query_rx) = mpsc::channel::<super::StateQuery>(16);

        let join_handle = tokio::spawn(module_loop(
            module_id.to_string(),
            store,
            Arc::clone(&cm),
            Arc::clone(&self.storage),
            self.config.clone(),
            pid,
            Arc::clone(&self.kv),
            Arc::clone(&self.hooks),
            signal_rx,
            forwarder_unload_rx,
            forwarder_unload_tx,
            handler_req_rx,
            unload_rx,
            query_rx,
        ));

        let module_entry = Arc::new(ModuleEntry {
            module_id: module_id.to_string(),
            signal_tx,
            query_tx,
            handler_req_tx,
            unload_tx,
            join_handle: tokio::sync::Mutex::new(Some(join_handle)),
        });
        self.modules.insert(module_id.to_string(), module_entry);
        Ok(())
    }

    /// Unload a running module by id.
    ///
    /// Snapshots the manifest entry, signals the `module_loop` to drain (which
    /// calls `lifecycle::suspend` and persists the returned bytes), awaits the
    /// join handle, then removes the manifest entry and (if managed) deletes
    /// the WASM file.
    ///
    /// Returns `RuntimeError::ModuleNotFound` if the module is not registered.
    pub async fn unload_module(&self, module_id: &str) -> Result<(), RuntimeError> {
        // Snapshot manifest entry BEFORE removing from registry (so we know
        // whether to delete the wasm file after the loop drains).
        let manifest_entry = self
            .kv
            .manifest_list()
            .await?
            .into_iter()
            .find(|e| e.module_id == module_id);

        let entry = self
            .modules
            .remove(module_id)
            .map(|(_, v)| v)
            .ok_or_else(|| RuntimeError::ModuleNotFound(module_id.into()))?;

        let _ = entry.unload_tx.send(true);
        if let Some(handle) = entry.join_handle.lock().await.take() {
            let _ = handle.await;
        }

        // Clean up the manifest entry and the managed wasm file.
        self.kv.manifest_remove(module_id).await?;
        if let Some(e) = manifest_entry {
            if e.managed {
                if let Err(err) = tokio::fs::remove_file(&e.wasm_path).await {
                    tracing::warn!(
                        module_id = %module_id,
                        path = %e.wasm_path.display(),
                        ?err,
                        "unload: failed to remove managed wasm file"
                    );
                }
            }
        }
        Ok(())
    }
}

fn system_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
