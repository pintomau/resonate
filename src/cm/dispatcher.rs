//! `CmDispatcher` impl for `Runtime`.
//!
//! Parses `wasm-cm://{module_id}`, looks up the module in the registry,
//! acquires the bound Resonate task (fetching the promise + param.data along
//! the way), enriches the payload into the legacy `wasm-exec` wire shape
//! `parse_handler_request` expects, decodes the `HandlerRequest`, and forwards
//! it to the module's `handler_req_tx` channel via `try_send`. Any miss (bad
//! address, module not loaded, acquire failed, malformed payload, or saturated
//! channel) is logged and dropped — Resonate's lease-timeout retry will
//! re-emit the message.

use std::sync::Arc;

use async_trait::async_trait;

use crate::persistence::TaskAcquireParams;
use crate::transport::cm::CmDispatcher;
use crate::transport::{parse_address, Address};

use crate::cm::module::parse_handler_request;
use crate::cm::Runtime;

#[async_trait]
impl CmDispatcher for Runtime {
    async fn send(&self, address: &str, payload: &serde_json::Value) {
        // ── 1. Parse the module_id from the wasm-cm address ──────────────────
        // Use `resonate::transport::parse_address` — the same parser the engine
        // uses internally, so we stay consistent with how the engine routes.
        let module_id = match parse_address(address) {
            Some(Address::WasmCm(addr)) => addr.module_id,
            _ => {
                tracing::warn!(
                    address = %address,
                    "CmDispatcher: malformed or non-wasm-cm address, dropped"
                );
                return;
            }
        };

        // ── 2. Look up the module entry ───────────────────────────────────────
        // Drop the DashMap `Ref` before any `.await` — DashMap Refs are not
        // `Send` and holding one across an await is unsound.
        let entry = match self.modules.get(&module_id) {
            Some(e) => Arc::clone(e.value()),
            None => {
                tracing::warn!(
                    module_id = %module_id,
                    address = %address,
                    "CmDispatcher: module not loaded; dropping (lease retry will recover)"
                );
                return;
            }
        }; // <- Ref dropped here

        // ── 3. Enrich the envelope if necessary ──────────────────────────────
        // Two callers send into us:
        //  (a) production — `processing_messages::process_batch` emits the
        //      lean shape `{kind, head, data:{task:{id,version}}}` and expects
        //      the receiving transport to fetch the promise itself.
        //  (b) tests / `test_simulator::engine_tick` — historically passed an
        //      already-enriched payload that includes `/data/promise/param/data`.
        //      Keeping that path lets test helpers continue to seed via
        //      `task_create` (which auto-acquires to v=1) without the dispatcher
        //      double-acquiring and dropping.
        //
        // Strategy: if `/data/promise/param/data` is already present, use the
        // payload as-is. Otherwise pull task_id+version out of the envelope and
        // call `task_acquire` (the wasm-exec pattern in `transport_exec_wasm.rs`).
        let enriched_owned;
        let envelope: &serde_json::Value = if payload
            .pointer("/data/promise/param/data")
            .and_then(|v| v.as_str())
            .is_some()
        {
            payload
        } else {
            let task_id = match payload.pointer("/data/task/id").and_then(|v| v.as_str()) {
                Some(s) => s.to_string(),
                None => {
                    tracing::warn!(
                        module_id = %module_id,
                        "CmDispatcher: missing /data/task/id, dropped"
                    );
                    return;
                }
            };
            let task_version = payload
                .pointer("/data/task/version")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);

            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let lease_timeout = self.config().lease_timeout_ms as i64;
            let pid = format!(
                "cm-dispatch-{}-{}",
                module_id,
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            );
            let task_id_acq = task_id.clone();
            let pid_acq = pid.clone();
            let acquire_result = self
                .storage
                .transact(move |db| {
                    db.task_acquire(&TaskAcquireParams {
                        task_id: &task_id_acq,
                        version: task_version,
                        time: now,
                        ttl: lease_timeout,
                        pid: &pid_acq,
                    })
                })
                .await;
            let acquire_result = match acquire_result {
                Ok(r) if r.was_acquired => r,
                Ok(_) => {
                    tracing::debug!(
                        module_id = %module_id,
                        task_id = %task_id,
                        "CmDispatcher: task not acquired (raced or already settled), dropping"
                    );
                    return;
                }
                Err(e) => {
                    tracing::warn!(
                        module_id = %module_id,
                        task_id = %task_id,
                        error = %e,
                        "CmDispatcher: task_acquire failed, dropping (lease retry will recover)"
                    );
                    return;
                }
            };
            let promise = match acquire_result.promise {
                Some(p) => p,
                None => {
                    tracing::warn!(
                        module_id = %module_id,
                        task_id = %task_id,
                        "CmDispatcher: no promise on acquired task, dropping"
                    );
                    return;
                }
            };
            let acquired_version = acquire_result.task_version.unwrap_or(task_version + 1);

            enriched_owned = serde_json::json!({
                "kind": "execute",
                "head": {},
                "data": {
                    "task": { "id": task_id, "version": acquired_version },
                    "promise": {
                        "id": promise.id,
                        "param": {
                            "data": promise.param.data,
                            "headers": promise.param.headers,
                        }
                    }
                }
            });
            &enriched_owned
        };

        // ── 4. Decode HandlerRequest from the (now enriched) payload ─────────
        let req = match parse_handler_request(envelope) {
            Some(r) => r,
            None => {
                tracing::warn!(
                    module_id = %module_id,
                    "CmDispatcher: malformed envelope after enrichment, dropped"
                );
                return;
            }
        };

        // ── 5. Forward to module_loop (non-blocking) ──────────────────────────
        // `try_send` is non-blocking; if the channel is saturated, log + drop.
        // Resonate will retry on the next lease-timeout expiry.
        if let Err(err) = entry.handler_req_tx.try_send(req) {
            tracing::warn!(
                module_id = %module_id,
                ?err,
                "CmDispatcher: handler_req channel saturated, dropped (lease retry will recover)"
            );
        }
    }
}
