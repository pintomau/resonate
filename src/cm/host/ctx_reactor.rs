//! `ctx.reactor` resource methods.
//!
//! `reactor.detached` uses the same `task_create + task_release` auto-acquire
//! workaround as `workflow.detached` — see `host/ctx_workflow.rs` for the
//! rationale. Both delegate to `host::detached_inner`.
//!
//! Guest examples:
//! - `tests/fixtures/signal_echo/src/lib.rs` — reactor that detaches a
//!   workflow on each signal.
//! - `tests/fixtures/publisher/src/lib.rs` — workflow that publishes via the
//!   reactor's `publish` import.

use std::sync::Arc;

use crate::cm::ctx::Ctx;
use crate::cm::host::bindings;
use crate::cm::host::{detached_inner, detached_inner_sync};
use bindings::resonate::cm::ctx::{Host, HostReactor, Reactor};

// The ctx::Host supertrait unifies HostWorkflow + HostReactor.
// There is no blanket impl, so we implement it explicitly.
impl Host for Ctx {}

// Sync methods — implemented on `HostReactor`
impl HostReactor for Ctx {
    /// `reactor.detached` — fire-and-forget workflow spawn from the reactor.
    ///
    /// Identical semantics to `workflow.detached`: pre-generate the id
    /// synchronously, spawn the `task_create + task_release` storage work
    /// as a background tokio task (fire-and-forget), return the id to the
    /// guest immediately.
    fn detached(
        &mut self,
        _self_: wasmtime::component::Resource<Reactor>,
        name: String,
        input: Vec<u8>,
    ) -> wasmtime::Result<String> {
        let module_id = self.module_id.clone();
        let storage = Arc::clone(&self.storage);
        let id = detached_inner_sync(&module_id);
        let id_for_spawn = id.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    detached_inner(&module_id, &storage, &id_for_spawn, name, input).await;
                });
            }
            Err(e) => {
                tracing::warn!(
                    module_id = %module_id,
                    error = %e,
                    "reactor.detached: no tokio runtime handle; skipping storage (task id: {})",
                    id
                );
            }
        }
        Ok(id)
    }

    /// `reactor.publish(topic, payload)` — best-effort fire-and-forget.
    ///
    /// Reactor is NOT fenced: reactors are short-lived, stateless signal
    /// handlers — they don't have Resonate tasks or fence state. Publishing
    /// from a reactor is an at-most-once emit; currently a debug log.
    ///
    /// NOTE: CM-async makes the guest-side call `async` even though the host
    /// signature is `fn` — the guest must `.await` it.
    fn publish(
        &mut self,
        _self_: wasmtime::component::Resource<Reactor>,
        topic: String,
        payload: Vec<u8>,
    ) -> wasmtime::Result<()> {
        tracing::debug!(
            module_id = %self.module_id,
            topic = %topic,
            bytes = payload.len(),
            "reactor.publish (best-effort)"
        );
        Ok(())
    }

    fn drop(&mut self, _rep: wasmtime::component::Resource<Reactor>) -> wasmtime::Result<()> {
        Ok(())
    }
}
