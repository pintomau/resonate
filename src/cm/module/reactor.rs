//! Reactor fiber.
//!
//! `ReactorFiberTask` calls the guest's `invoke-reactor(reactor, signals)`
//! export with an owned `StreamReader<Signal>`. Spawned by `module_loop` via
//! `accessor.spawn` once per module, immediately after entering
//! `Store::run_concurrent`. Runs for the module's lifetime; exits when the
//! stream sees EOF (the `MpscStreamProducer` driving the reader returned
//! `StreamResult::Dropped`).
//!
//! This fiber does NOT register a `FiberState` — `reactor.publish` and
//! `reactor.detached` are fence-free best-effort host imports, verified by
//! `tests/workflow_dispatch.rs::reactor_publish_is_fire_and_forget_no_fence`.

use std::sync::Arc;
use wasmtime::component::{Accessor, AccessorTask, Resource, StreamReader};

use crate::cm::ctx::Ctx;
use crate::cm::host::bindings::resonate::cm::ctx::Reactor;
use crate::cm::host::bindings::resonate::cm::types::Signal;
use crate::cm::host::bindings::Cm;

pub struct ReactorFiberTask {
    pub cm: Arc<Cm>,
    pub stream_reader: StreamReader<Signal>,
}

// In wasmtime 46.0.0 `AccessorTask<T, D = HasSelf<T>>` takes 2 generic
// params. We use the default `D = HasSelf<Ctx>` shape matching how the
// module_loop's outer accessor is parameterized at spawn time.
impl AccessorTask<Ctx> for ReactorFiberTask {
    async fn run(self, accessor: &Accessor<Ctx>) -> wasmtime::Result<()> {
        // Allocate a fresh Reactor resource for the guest. Reactor identity
        // is scoped to this Store; cross-module reactor routing is a
        // deferred design question (see docs/ARCHITECTURE.md).
        let reactor_resource: Resource<Reactor> = Resource::new_own(0);
        let host_accessor = accessor.with_getter::<Ctx>(|t| t);
        let result = self
            .cm
            .resonate_cm_guest()
            .call_invoke_reactor(&host_accessor, reactor_resource, self.stream_reader)
            .await;
        match result {
            Ok(()) => {
                tracing::debug!("reactor fiber: invoke-reactor returned cleanly");
            }
            Err(e) => {
                tracing::error!(?e, "reactor fiber: invoke-reactor trapped");
            }
        }
        Ok(())
    }
}
