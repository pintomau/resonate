//! `ctx.workflow` host imports.
//!
//! ## Per-fiber state recovery
//!
//! Each call to the guest's `invoke-workflow` export carries a host-allocated
//! `Resource<Workflow>` whose `rep` keys a `FiberState` registered in
//! `Ctx::fiber_states` (see `module/loop.rs::call_invoke_workflow`). Host
//! imports recover the calling fiber's identity by reading the `self_` arg's
//! rep and looking it up in `Ctx::fiber_states`.
//!
//! This sidesteps a wasmtime / `tokio::task_local!` mismatch: wasmtime polls
//! component-model-async host-import futures from
//! `ConcurrentState::futures` (a `FuturesUnordered` driven by the
//! run-concurrent loop) — they aren't polled inside the outer `Store::
//! run_concurrent` future's task-local scope, so a `task_local!` set
//! around the parent's `call_invoke_workflow` would be unset by the time the
//! host import body executes.

use std::sync::Arc;

use base64::Engine as _;
use wasmtime::component::{Accessor, AccessorTask, Resource};

use crate::cm::ctx::Ctx;
use crate::cm::fences;
use crate::cm::fiber::FiberState;
use crate::cm::host::bindings;
use crate::cm::lineage;
use bindings::resonate::cm::ctx::{HostWorkflow, HostWorkflowWithStore, Workflow};

// ── Sync methods — implemented on `HostWorkflow` ──────────────────────────────

impl HostWorkflow for Ctx {
    /// `workflow.detached` — fire-and-forget workflow spawn.
    ///
    /// Generates a unique task id, then spawns a background tokio task that
    /// performs `task_create + task_release` (the auto-acquire workaround:
    /// `task_create` auto-acquires with the caller's pid; `task_release`
    /// immediately flips it back to `pending` so the engine's dispatch loop
    /// can route it via `wasm-cm://{module_id}`).
    ///
    /// The caller receives the new task id IMMEDIATELY without waiting for
    /// storage — this is intentional (fire-and-forget semantics). The spawned
    /// task runs asynchronously on the tokio runtime. Storage failures are
    /// logged at warn level and do not propagate to the guest.
    ///
    /// **WIT sync vs CM-async guest semantics.** `detached` is `func` (sync)
    /// in the WIT, so the host binding is a sync `fn`. However, in CM-async
    /// mode the guest still sees it as returning a Future (all imports become
    /// async from the guest's perspective). The guest must `.await` it. On the
    /// host side, `Accessor` is NOT available for sync bindings, so we use
    /// `tokio::runtime::Handle::try_current().spawn(...)` to fire the storage
    /// work off-thread — without blocking the wasmtime fiber executor's OS
    /// thread (other fibers must still make progress).
    ///
    /// Guest example: `tests/fixtures/detached/src/lib.rs`.
    fn detached(
        &mut self,
        _self_: Resource<Workflow>,
        name: String,
        input: Vec<u8>,
    ) -> wasmtime::Result<String> {
        let module_id = self.module_id.clone();
        let storage = Arc::clone(&self.storage);
        let id = detached_inner_sync(&module_id);
        let id_for_spawn = id.clone();
        // Try to get the runtime handle first to verify we're in a tokio context.
        // If no handle is available (shouldn't happen in production — module_loop
        // always runs on a tokio task), log a warning and skip the storage work.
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
                    "workflow.detached: no tokio runtime handle; skipping storage (task id: {})",
                    id
                );
            }
        }
        Ok(id)
    }

    /// Resource drop: clear the fiber-state entry keyed by this workflow's
    /// `rep`. Defensive in addition to the explicit `unregister_fiber` call
    /// in `call_invoke_workflow` after the guest returns.
    fn drop(&mut self, rep: Resource<Workflow>) -> wasmtime::Result<()> {
        self.unregister_fiber(rep.rep());
        Ok(())
    }
}

// ── Async methods — implemented on `HostWorkflowWithStore` ────────────────────

impl HostWorkflowWithStore for Ctx {
    /// `workflow.run` — sibling-fiber dispatch (Option γ).
    ///
    /// Allocates a positional fence ID from the parent's `FiberState`,
    /// creates a fenced child promise, spawns a sibling fiber that calls the
    /// named guest export under a freshly-registered `FiberState`, awaits the
    /// sibling via `tokio::oneshot`, and settles the fence with the result.
    ///
    /// Crucially, NO Resonate task is created — `ctx.run` is purely
    /// in-process. The fence promise (id = `task-N.M`) is the only durable
    /// record. On replay, the fence cache short-circuits if the child
    /// already resolved.
    ///
    /// Mirrors `resonate-sdk-rs/resonate/src/context.rs::run` (line 244).
    ///
    /// Guest example: `tests/fixtures/parent_run/src/lib.rs`.
    async fn run<T: Send + 'static>(
        accessor: &Accessor<T, Self>,
        self_: Resource<Workflow>,
        name: String,
        input: Vec<u8>,
    ) -> wasmtime::Result<Result<Vec<u8>, String>> {
        // 1. Look up the calling fiber's state by the workflow resource's
        //    rep. `Ctx::fiber_states` is populated by `call_invoke_workflow`
        //    on every invocation; if it's not present, the host has been
        //    called from an unsupported path (e.g. a test that bypasses
        //    module_loop).
        let parent_fiber = accessor.with(|mut a| a.get().fiber_for(self_.rep()));
        let parent_fiber = match parent_fiber {
            Some(f) => f,
            None => {
                return Ok(Err(format!(
                    "workflow.run: no fiber state for resource rep {}",
                    self_.rep()
                )));
            }
        };

        // 2. Allocate the fence id synchronously from the PARENT's
        //    FiberState. Mirrors `resonate-sdk-rs/resonate/src/context.rs::run`
        //    line 249: `let child_id = self.next_id();` happens before any
        //    await, so parallel `ctx.run` from the same parent (e.g.
        //    `tokio::join!`) allocates IDs deterministically by lexical call
        //    order.
        let fence_id = parent_fiber.next_fence_id();
        let parent_task_version = parent_fiber.task_version;
        let parent_root_task_id = parent_fiber.root_task_id.clone();

        // 3. Pull Ctx state via the accessor (synchronous projection — no
        //    await inside `with`).
        let (origin_id, storage) = accessor.with(|mut a| {
            let ctx = a.get();
            (ctx.origin_id.clone(), Arc::clone(&ctx.storage))
        });
        let ctx_snap = parent_fiber.snapshot_for_fence(&origin_id);

        // 4. fence_call_create — also guarantees the parent task is still
        //    acquired. `ctx.run` inherits the parent's branch id (local
        //    sub-tree stays on one branch).
        let tags =
            lineage::local_child_tags(&ctx_snap.origin_id, &ctx_snap.task_id, &ctx_snap.task_id);
        let create = match fences::fence_call_create(
            &storage,
            &ctx_snap,
            &fence_id,
            "pending",
            Some(&base64_json(&name, &input)),
            i64::MAX,
            None, // sibling fiber — no remote address
            &tags,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                parent_fiber.set_outcome(crate::cm::ctx::WorkflowOutcome::Transient {
                    reason: format!("fence_create: {e}"),
                });
                return Ok(Err(format!("fence_create: {e}")));
            }
        };
        if !create.fence_ok {
            parent_fiber.set_outcome(crate::cm::ctx::WorkflowOutcome::Transient {
                reason: "fence displaced".into(),
            });
            return Ok(Err("transient: fence displaced".into()));
        }

        // Replay short-circuit: if the child promise already resolved, return
        // the cached value without re-executing. Settled values are
        // base64-encoded (see step 6); decode before returning to the guest.
        if let Some(promise) = create.promise.as_ref() {
            if promise.state.as_str() == "resolved" {
                let raw = promise.value.data.clone().unwrap_or_default();
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(raw.as_bytes())
                    .map_err(|e| wasmtime::Error::msg(format!("fence_value decode: {e}")))?;
                return Ok(Ok(decoded));
            }
            if promise.state.as_str() == "rejected" {
                let raw = promise.value.data.clone().unwrap_or_default();
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(raw.as_bytes())
                    .unwrap_or_default();
                return Ok(Err(String::from_utf8_lossy(&bytes).into_owned()));
            }
        }

        // 5. Sibling-fiber spawn: invoke the named guest export concurrently
        //    with a freshly-registered `FiberState`. The sibling's `task_id`
        //    is the fence_id we just allocated; its `fence_seq` starts fresh
        //    at 0. This mirrors `resonate-sdk-rs/resonate/src/context.rs::
        //    Context::child` (line 83) — each child fiber is logically its
        //    own Context with its own counter.
        //
        //    `root_task_id` INHERITS — sibling has no Resonate task of its
        //    own, so any nested ctx.rpc/sleep/promise inside the sibling
        //    must task_suspend the SAME root task.
        let child_fiber = FiberState::new(
            fence_id.clone(),
            parent_task_version,
            parent_root_task_id.clone(),
        );

        // Sibling-fiber spawn API note (discovered by Task 1's spike, commit
        // 1506ab7). wit-bindgen 0.57.1's `AccessorTask` has NO blanket impl
        // for closures — the closure-form `accessor.spawn(|acc| Box::pin(...))`
        // does not compile. Canonical idiom: declare a struct holding the
        // captured state, implement `AccessorTask<T, D>` for it, pass an
        // instance.
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<Vec<u8>, String>>();
        accessor.spawn(CtxRunSiblingTask::<T> {
            workflow_name: name.clone(),
            input: input.clone(),
            child_fiber: Arc::new(child_fiber),
            result_tx: tx,
            _phantom: std::marker::PhantomData,
        });
        let result = match rx.await {
            Ok(r) => r,
            Err(_) => Err("child fiber dropped".to_string()),
        };

        // 6. fence_call_settle. Both success and failure paths base64-encode
        // the settled value bytes so replay decoders have one consistent
        // shape.
        let (state, value_bytes) = match &result {
            Ok(v) => ("resolved", v.clone()),
            Err(e) => ("rejected", e.clone().into_bytes()),
        };
        let encoded = base64::engine::general_purpose::STANDARD.encode(&value_bytes);
        if let Err(e) =
            fences::fence_call_settle(&storage, &ctx_snap, &fence_id, state, Some(&encoded)).await
        {
            // Settle failed — surface as a permanent error on the parent
            // workflow. The fence is still in `pending` state in the DB; a
            // future replay would re-execute, which is acceptable
            // (`fence_call_settle` failures are rare backend errors).
            return Ok(Err(format!("fence_settle: {e}")));
        }

        Ok(result)
    }

    /// `workflow.rpc` — terminate-and-replay round-trip via Resonate task.
    ///
    /// Allocates a positional fence id, creates a fenced child promise with the
    /// `wasm-cm://{module_id}` (or caller-supplied) `target` address so the
    /// engine emits an `outgoing_execute` for it, then `task_suspend`s the
    /// parent task on the new fence and returns Err to terminate the current
    /// invocation. `module_loop` reads `ctx.outcome = Suspended { fence_id }`
    /// and skips `task_fulfill` — the task stays in `'suspended'` state. When
    /// the engine settles the fence (via the child's `task_fulfill` chain), it
    /// re-dispatches the parent via `outgoing_execute`; the new invocation
    /// replays and the fence cache short-circuits via
    /// `create.promise.state == "resolved"`.
    ///
    /// Mirrors `resonate/src/transport/transport_exec_wasm.rs:416-426` and
    /// `resonate-sdk-rs/resonate/src/context.rs::rpc`.
    ///
    /// Guest example: `tests/fixtures/parent_rpc/src/lib.rs`.
    async fn rpc<T: Send>(
        accessor: &Accessor<T, Self>,
        self_: Resource<Workflow>,
        name: String,
        input: Vec<u8>,
        target: Option<String>,
    ) -> wasmtime::Result<Result<Vec<u8>, String>> {
        use crate::cm::ctx::WorkflowOutcome;

        // 1. Look up the calling fiber's state by the workflow resource's
        //    rep. Identical to `run` — fiber identity lives in `Ctx::
        //    fiber_states`, not in a `tokio::task_local!` (see Ctx doc).
        let parent_fiber = accessor.with(|mut a| a.get().fiber_for(self_.rep()));
        let parent_fiber = match parent_fiber {
            Some(f) => f,
            None => {
                return Ok(Err(format!(
                    "workflow.rpc: no fiber state for resource rep {}",
                    self_.rep()
                )));
            }
        };

        // 2. Synchronous fence-id allocation — matches
        //    `resonate-sdk-rs/resonate/src/context.rs::rpc` (line 381).
        //    Allocation happens before any `.await`, so concurrent
        //    `tokio::join!(c.rpc(...), c.rpc(...))` from the same fiber gets
        //    deterministic IDs in lexical order.
        let fence_id = parent_fiber.next_fence_id();
        // Capture the ACTUAL Resonate task id for task_suspend. At top level
        // this equals `parent_fiber.task_id`; inside a `ctx.run` sibling it
        // differs (sibling's `task_id` is the fence id; `root_task_id` still
        // points at the real Resonate task). Suspending the wrong id is a
        // silent bug — `task_matched=false` returns and the task is not
        // suspended.
        let parent_root_task_id = parent_fiber.root_task_id.clone();
        let parent_task_version = parent_fiber.task_version;

        // 3. Pull Ctx state via the accessor (sync projection — no await).
        let (origin_id, default_addr, storage) = accessor.with(|mut a| {
            let ctx = a.get();
            (
                ctx.origin_id.clone(),
                format!("wasm-cm://{}", ctx.module_id),
                Arc::clone(&ctx.storage),
            )
        });
        let root_addr = target.unwrap_or(default_addr);
        let ctx_snap = parent_fiber.snapshot_for_fence(&origin_id);

        // 4. fence_call_create with the `target` address so Resonate emits an
        //    outgoing_execute message routed there. Tags use
        //    `remote_child_tags` (global scope + target) so the engine
        //    dispatches the child as a normal task.
        let tags = lineage::remote_child_tags(
            &ctx_snap.origin_id,
            &ctx_snap.task_id,
            &fence_id,
            &root_addr,
        );
        let create = match fences::fence_call_create(
            &storage,
            &ctx_snap,
            &fence_id,
            "pending",
            Some(&base64_json(&name, &input)),
            i64::MAX,
            Some(&root_addr),
            &tags,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                parent_fiber.set_outcome(WorkflowOutcome::Transient {
                    reason: format!("fence_create: {e}"),
                });
                return Ok(Err(format!("fence_create: {e}")));
            }
        };
        if !create.fence_ok {
            // Parent task was displaced — signal transient so module_loop
            // releases.
            parent_fiber.set_outcome(WorkflowOutcome::Transient {
                reason: "fence displaced".into(),
            });
            return Ok(Err("transient: fence displaced".into()));
        }

        // 5. Replay short-circuit: if the fence promise is already settled,
        //    the child task ran on a prior invocation. Return the cached
        //    value without re-suspending. Values are base64-encoded by
        //    `task_fulfill` (uniform encoding — matches Task 8's ctx.run
        //    settle and Task 13's task_fulfill).
        if let Some(promise) = create.promise.as_ref() {
            if promise.state.as_str() == "resolved" {
                let raw = promise.value.data.clone().unwrap_or_default();
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(raw.as_bytes())
                    .map_err(|e| wasmtime::Error::msg(format!("fence_value decode: {e}")))?;
                return Ok(Ok(decoded));
            }
            if promise.state.as_str() == "rejected" {
                let raw = promise.value.data.clone().unwrap_or_default();
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(raw.as_bytes())
                    .unwrap_or_default();
                return Ok(Err(String::from_utf8_lossy(&bytes).into_owned()));
            }
        }

        // 6. Suspend the ROOT Resonate task on the child fence. Inside a
        //    `ctx.run` sibling, `parent_fiber.task_id` is the sibling's
        //    fence_id (used for fence allocation), but `task_suspend` must
        //    target the actual Resonate task — that's `root_task_id`. For the
        //    top-level invocation these are equal; for nested `ctx.rpc`
        //    inside `ctx.run` they diverge and the distinction matters
        //    (suspending the fence_id would return `task_matched=false`
        //    silently).
        let suspend_storage = Arc::clone(&storage);
        let fence_id_for_suspend = fence_id.clone();
        let root_id_for_suspend = parent_root_task_id.clone();
        if let Err(e) = suspend_storage
            .transact(move |db| {
                db.task_suspend(
                    &root_id_for_suspend,
                    parent_task_version,
                    &[fence_id_for_suspend.as_str()],
                )
            })
            .await
        {
            // Suspension failed at the backend layer — surface as transient.
            parent_fiber.set_outcome(WorkflowOutcome::Transient {
                reason: format!("task_suspend: {e}"),
            });
            return Ok(Err(format!("task_suspend: {e}")));
        }

        // 7. Record Suspended outcome so WorkflowInvocationTask skips
        //    task_fulfill. Return an Err to terminate this invocation
        //    cleanly — the workflow function propagates via `?`,
        //    invoke_workflow returns Err, the spawned task reads
        //    `fiber.outcome` and leaves the task in `'suspended'`. The
        //    engine re-dispatches when the fence resolves; the new
        //    invocation replays and hits the short-circuit above. The Err
        //    message is informational only — the dispatch decision comes
        //    from `fiber.outcome`, not from the Err string.
        parent_fiber.set_outcome(WorkflowOutcome::Suspended {
            fence_id: fence_id.clone(),
        });
        Ok(Err(format!("__resonate_suspended__:{fence_id}")))
    }

    /// `workflow.sleep(ms)` — terminate-and-replay model.
    ///
    /// Allocates a positional fence id, creates a timer-tagged fenced promise
    /// (`resonate:timer = "true"` so the engine's timeout processor flips it
    /// to `"resolved"` after `ms` milliseconds), suspends the root task, and
    /// returns `Ok(Err("__resonate_suspended__:{fence_id}"))` to terminate
    /// the current invocation.
    ///
    /// On replay (after the engine re-dispatches post-timeout), the fence cache
    /// short-circuits via `create.promise.state == "resolved"` → `Ok(Ok(()))`.
    ///
    /// Mirrors `resonate-sdk-rs/resonate/src/context.rs::sleep` (line 319).
    ///
    /// Guest example: `tests/fixtures/sleeper/src/lib.rs`.
    async fn sleep<T: Send>(
        accessor: &Accessor<T, Self>,
        self_: Resource<Workflow>,
        ms: u64,
    ) -> wasmtime::Result<Result<(), String>> {
        use crate::cm::ctx::WorkflowOutcome;

        // 1. Look up the calling fiber's state by the workflow resource's rep.
        let parent_fiber = accessor.with(|mut a| a.get().fiber_for(self_.rep()));
        let parent_fiber = match parent_fiber {
            Some(f) => f,
            None => {
                return Ok(Err(format!(
                    "workflow.sleep: no fiber state for resource rep {}",
                    self_.rep()
                )));
            }
        };

        // 2. Synchronous fence-id allocation before any `.await`.
        let fence_id = parent_fiber.next_fence_id();
        let parent_root_task_id = parent_fiber.root_task_id.clone();
        let parent_task_version = parent_fiber.task_version;

        // 3. Pull Ctx state via the accessor (sync projection).
        let (origin_id, storage) = accessor.with(|mut a| {
            let ctx = a.get();
            (ctx.origin_id.clone(), Arc::clone(&ctx.storage))
        });
        let ctx_snap = parent_fiber.snapshot_for_fence(&origin_id);

        // 4. fence_call_create with timer tags — engine flips to "resolved" on
        //    timeout. `address: None` — timer fences are not dispatched remotely.
        let tags = lineage::timer_child_tags(&ctx_snap.origin_id, &ctx_snap.task_id, &fence_id);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let timeout_at = now + ms as i64;

        let create = match fences::fence_call_create(
            &storage, &ctx_snap, &fence_id, "pending", None, timeout_at,
            None, // no remote address — timer-only
            &tags,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                parent_fiber.set_outcome(WorkflowOutcome::Transient {
                    reason: format!("fence_create: {e}"),
                });
                return Ok(Err(format!("transient: fence_create: {e}")));
            }
        };

        if !create.fence_ok {
            parent_fiber.set_outcome(WorkflowOutcome::Transient {
                reason: "fence displaced".into(),
            });
            return Ok(Err("transient: fence displaced".into()));
        }

        // 5. Replay short-circuit: if the timer already fired, skip suspend.
        if let Some(promise) = create.promise.as_ref() {
            if promise.state.as_str() == "resolved" {
                return Ok(Ok(()));
            }
        }

        // 6. Suspend the ROOT Resonate task on the timer fence.
        let root_id_for_suspend = parent_root_task_id.clone();
        let fence_id_for_suspend = fence_id.clone();
        if let Err(e) = storage
            .transact(move |db| {
                db.task_suspend(
                    &root_id_for_suspend,
                    parent_task_version,
                    &[fence_id_for_suspend.as_str()],
                )
            })
            .await
        {
            parent_fiber.set_outcome(WorkflowOutcome::Transient {
                reason: format!("task_suspend: {e}"),
            });
            return Ok(Err(format!("task_suspend: {e}")));
        }

        // 7. Record Suspended outcome so WorkflowInvocationTask skips
        //    task_fulfill.
        parent_fiber.set_outcome(WorkflowOutcome::Suspended {
            fence_id: fence_id.clone(),
        });
        Ok(Err(format!("__resonate_suspended__:{fence_id}")))
    }

    /// `workflow.promise(key, timeout_ms)` — terminate-and-replay, external
    /// resolver.
    ///
    /// Creates a pending, unaddressed fence promise (no `target` address — the
    /// external resolver settles it via Resonate's `promise_resolve` API).
    /// Suspends the root task on the fence and returns the suspend sentinel.
    ///
    /// On replay (after the external resolver settles the fence), the fence
    /// cache short-circuits: if resolved, return the base64-decoded value;
    /// if rejected, return an error.
    ///
    /// Mirrors `resonate-sdk-rs/resonate/src/context.rs::promise` (line 352).
    ///
    /// Guest example: `tests/fixtures/promise_workflows/src/lib.rs`.
    async fn promise<T: Send>(
        accessor: &Accessor<T, Self>,
        self_: Resource<Workflow>,
        key: String,
        timeout_ms: u64,
    ) -> wasmtime::Result<Result<Vec<u8>, String>> {
        use crate::cm::ctx::WorkflowOutcome;

        // 1. Look up the calling fiber's state.
        let parent_fiber = accessor.with(|mut a| a.get().fiber_for(self_.rep()));
        let parent_fiber = match parent_fiber {
            Some(f) => f,
            None => {
                return Ok(Err(format!(
                    "workflow.promise: no fiber state for resource rep {}",
                    self_.rep()
                )));
            }
        };

        // 2. Synchronous fence-id allocation.
        let fence_id = parent_fiber.next_fence_id();
        let parent_root_task_id = parent_fiber.root_task_id.clone();
        let parent_task_version = parent_fiber.task_version;

        // 3. Pull Ctx state.
        let (origin_id, storage) = accessor.with(|mut a| {
            let ctx = a.get();
            (ctx.origin_id.clone(), Arc::clone(&ctx.storage))
        });
        let ctx_snap = parent_fiber.snapshot_for_fence(&origin_id);

        // 4. fence_call_create — pending, no address (external resolver).
        //    Use remote_child_tags (global scope, with target pointing back to
        //    this module so the engine can route the callback when it resolves).
        let module_target = format!(
            "wasm-cm://{}",
            ctx_snap
                .origin_id
                .strip_prefix("module:")
                .unwrap_or(&ctx_snap.origin_id)
        );
        let tags = lineage::remote_child_tags(
            &ctx_snap.origin_id,
            &ctx_snap.task_id,
            &fence_id,
            &module_target,
        );
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let timeout_at = now + timeout_ms as i64;

        let create = match fences::fence_call_create(
            &storage,
            &ctx_snap,
            &fence_id,
            "pending",
            Some(&base64_json(&key, &[])),
            timeout_at,
            None, // no address — external resolver
            &tags,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                parent_fiber.set_outcome(WorkflowOutcome::Transient {
                    reason: format!("fence_create: {e}"),
                });
                return Ok(Err(format!("transient: fence_create: {e}")));
            }
        };

        if !create.fence_ok {
            parent_fiber.set_outcome(WorkflowOutcome::Transient {
                reason: "fence displaced".into(),
            });
            return Ok(Err("transient: fence displaced".into()));
        }

        // 5. Replay short-circuit: external resolver already settled the fence.
        if let Some(promise) = create.promise.as_ref() {
            if promise.state.as_str() == "resolved" {
                let raw = promise.value.data.clone().unwrap_or_default();
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(raw.as_bytes())
                    .map_err(|e| wasmtime::Error::msg(format!("fence_value decode: {e}")))?;
                return Ok(Ok(decoded));
            }
            if promise.state.as_str() == "rejected" {
                let raw = promise.value.data.clone().unwrap_or_default();
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(raw.as_bytes())
                    .unwrap_or_default();
                return Ok(Err(String::from_utf8_lossy(&bytes).into_owned()));
            }
        }

        // 6. Suspend the ROOT Resonate task on the fence.
        let root_id_for_suspend = parent_root_task_id.clone();
        let fence_id_for_suspend = fence_id.clone();
        if let Err(e) = storage
            .transact(move |db| {
                db.task_suspend(
                    &root_id_for_suspend,
                    parent_task_version,
                    &[fence_id_for_suspend.as_str()],
                )
            })
            .await
        {
            parent_fiber.set_outcome(WorkflowOutcome::Transient {
                reason: format!("task_suspend: {e}"),
            });
            return Ok(Err(format!("task_suspend: {e}")));
        }

        // 7. Record Suspended outcome.
        parent_fiber.set_outcome(WorkflowOutcome::Suspended {
            fence_id: fence_id.clone(),
        });
        Ok(Err(format!("__resonate_suspended__:{fence_id}")))
    }

    /// `workflow.publish(topic, payload)` — fenced, exactly-once, no suspend.
    ///
    /// Creates the fence promise ALREADY in `state = "resolved"` (skipping the
    /// create-pending → settle-resolved dance). This guarantees exactly-once
    /// delivery under replay: on the second invocation `fence_call_create` sees
    /// the existing "resolved" promise and is a no-op. The caller continues
    /// immediately — no `task_suspend`.
    ///
    /// The resolved fence is wired into the signal-stream producer so
    /// same-module subscribers receive the payload.
    ///
    /// Errors are logged at warn level and NOT returned (fire-and-forget publish
    /// semantics — a temporary backend error must not crash the workflow).
    ///
    /// Mirrors `resonate-sdk-rs/resonate/src/context.rs::publish` (publish is
    /// fenced for exactly-once at the promise layer, but does not suspend the
    /// caller — it's a side-effect emit, not a wait-for-result).
    ///
    /// Guest example: `tests/fixtures/publisher/src/lib.rs`.
    async fn publish<T: Send>(
        accessor: &Accessor<T, Self>,
        self_: Resource<Workflow>,
        topic: String,
        payload: Vec<u8>,
    ) -> wasmtime::Result<Result<(), String>> {
        // 1. Look up the calling fiber's state.
        let parent_fiber = accessor.with(|mut a| a.get().fiber_for(self_.rep()));
        let parent_fiber = match parent_fiber {
            Some(f) => f,
            None => {
                tracing::warn!(
                    rep = self_.rep(),
                    topic = %topic,
                    "workflow.publish: no fiber state for resource rep; skipping fence"
                );
                return Ok(Ok(()));
            }
        };

        // 2. Synchronous fence-id allocation.
        let fence_id = parent_fiber.next_fence_id();

        // 3. Pull Ctx state.
        let (origin_id, storage) = accessor.with(|mut a| {
            let ctx = a.get();
            (ctx.origin_id.clone(), Arc::clone(&ctx.storage))
        });
        let ctx_snap = parent_fiber.snapshot_for_fence(&origin_id);

        // 4. Build tags — publish routes back to this module's own address so
        //    same-module subscribers receive the event via the signal stream.
        let module_target = format!(
            "wasm-cm://{}",
            ctx_snap
                .origin_id
                .strip_prefix("module:")
                .unwrap_or(&ctx_snap.origin_id)
        );
        let tags = lineage::remote_child_tags(
            &ctx_snap.origin_id,
            &ctx_snap.task_id,
            &fence_id,
            &module_target,
        );

        // 5. fence_call_create already in "resolved" state — no settle needed.
        //    `param.data` carries the topic + payload so the signal-stream
        //    producer can decode it from the fence promise.
        if let Err(e) = fences::fence_call_create(
            &storage,
            &ctx_snap,
            &fence_id,
            "resolved",
            Some(&base64_json(&topic, &payload)),
            i64::MAX,
            None, // not dispatched remotely
            &tags,
        )
        .await
        {
            tracing::warn!(
                topic = %topic,
                fence_id = %fence_id,
                error = %e,
                "workflow.publish: fence_call_create failed; publish may be lost on replay"
            );
        }

        Ok(Ok(()))
    }
}

/// `AccessorTask` impl used by `ctx.run` to spawn the sibling fiber.
///
/// wit-bindgen 0.57.1 requires a struct + trait impl here — closure-form
/// spawning isn't supported (no blanket `AccessorTask` impl for closures).
/// Reference: `tests/sibling_fiber_spike.rs::WorkflowsCallerTask` from
/// Task 1's spike (commit 1506ab7).
///
/// The struct is generic over `T` because `HostWorkflowWithStore::run` is
/// `async fn run<T: Send>(accessor: &Accessor<T, Self>, ...)`. The `_phantom`
/// carries `T` so the impl can be `impl<T: Send + 'static> AccessorTask<T,
/// Ctx> for CtxRunSiblingTask<T>` (matching the accessor we got from the
/// trait method).
struct CtxRunSiblingTask<T: Send + 'static> {
    workflow_name: String,
    input: Vec<u8>,
    child_fiber: Arc<FiberState>,
    result_tx: tokio::sync::oneshot::Sender<Result<Vec<u8>, String>>,
    _phantom: std::marker::PhantomData<fn() -> T>,
}

impl<T: Send + 'static> AccessorTask<T, Ctx> for CtxRunSiblingTask<T> {
    async fn run(self, accessor: &Accessor<T, Ctx>) -> wasmtime::Result<()> {
        let CtxRunSiblingTask {
            workflow_name,
            input,
            child_fiber,
            result_tx,
            ..
        } = self;
        // `call_invoke_workflow` registers `child_fiber` against a fresh
        // workflow-resource rep before entering the guest; the sibling's
        // host imports recover it from `Ctx::fiber_states` keyed by their
        // `self_` arg's rep, so nested `ctx.run` inside the sibling
        // produces correctly namespaced fence IDs (`fence_id.0`, `.1`, ...).
        let result = crate::cm::module::r#loop::call_invoke_workflow::<T>(
            accessor,
            child_fiber,
            &workflow_name,
            &input,
        )
        .await;
        let _ = result_tx.send(result);
        Ok(())
    }
}

/// Module-level helper used by all fenced ctx host imports. Base64-encodes the
/// JSON `{func, args, version: 1}` envelope into the form Resonate stores in
/// `param.data`.
///
/// **Args encoding note.** `args: &[u8]` is serialized as a JSON array of
/// integers (`[72, 101, ...]`) by `serde_json::json!`. This matches the
/// existing wasm:// transport's wire shape (CLAUDE.md "TS SDK codec":
/// `base64({"func":"name","args":["arg"],"version":1})` — TS args are
/// already-serialized JSON values; for CM where args are arbitrary bytes,
/// the JSON-array-of-ints form preserves the byte content but at ~3-4×
/// size overhead. We accept this for wire compatibility with the TS SDK;
/// a future change could swap to a base64-string form (`"args": "<b64>"`)
/// for size, but that diverges from the TS SDK shape.
pub(crate) fn base64_json(func: &str, args: &[u8]) -> String {
    let envelope = serde_json::json!({
        "func": func,
        "args": args,
        "version": 1,
    });
    base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&envelope).unwrap())
}

/// Synchronous ID-only portion of the detached flow.
///
/// Uses a 64-bit `fastrand::u64(..)` suffix (rendered as 16 hex chars). The
/// previous incarnation of this function used `SystemTime::now().as_nanos()`,
/// which is fine for "two `ctx.detached` calls separated by user think-time"
/// but breaks under burst dispatch: a host scenario where a reactor processes
/// queued signals back-to-back can call this twice within the clock's
/// effective resolution, yielding identical ids. SQLite's `INSERT OR IGNORE`
/// in `task_create` then silently merges the two intended-to-be-independent
/// tasks onto one row — and the second invocation's `task_release` bumps
/// version out from under the first, surfacing as `fence_displaced` panics
/// downstream in `ctx.run`. Random suffixes (≈2^64 space) make collisions
/// statistically irrelevant for the lifetime of any sensible deployment.
///
/// `fastrand` is already a direct dependency of the `resonate` crate
/// (see `transport_exec_wasm.rs:run_task` for prior use of `fastrand::u64(..)`),
/// so this introduces no new dep.
pub(crate) fn detached_inner_sync(module_id: &str) -> String {
    format!("workflow-root-{}-{:016x}", module_id, fastrand::u64(..))
}

/// Async body of `ctx.detached`: `task_create` + `task_release`.
///
/// Called from a `tokio::spawn` in both `workflow.detached` and
/// `reactor.detached`. The id is pre-generated by `detached_inner_sync` so
/// the caller can return it immediately without awaiting storage.
///
/// ## Auto-acquire workaround
///
/// `task_create` auto-acquires the new task (sets `state=acquired`,
/// `version=1`, `pid=<caller's pid>`). For a fire-and-forget detached spawn
/// we want the task in `pending` state so the engine's dispatch loop routes
/// it to `wasm-cm://{module_id}`. The fix: `task_release` immediately after
/// `task_create` flips it back to `pending`. This is the spec's
/// "auto-acquire workaround" documented in §"Verification findings".
///
/// Storage failures are logged at warn level and do NOT propagate — the
/// returned id has already been delivered to the guest.
pub(crate) async fn detached_inner(
    module_id: &str,
    storage: &Arc<crate::persistence::Storage>,
    id: &str,
    name: String,
    input: Vec<u8>,
) {
    use crate::persistence::TaskCreateParams;

    let tags = crate::cm::lineage::workflow_root_tags(module_id, id);
    let payload = base64_json(&name, &input);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    let id_owned = id.to_string();
    let tags_owned = tags;
    let payload_owned = payload;

    let create_result = storage
        .transact(move |db| {
            db.task_create(&TaskCreateParams {
                promise_id: &id_owned,
                state: "pending",
                param_headers: None,
                param_data: Some(&payload_owned),
                tags: &tags_owned,
                timeout_at: now + 86_400_000, // 24h default
                created_at: now,
                settled_at: None,
                already_timedout: false,
                ttl: 30_000,
                pid: "", // immediately released
            })
        })
        .await;

    let ver = match create_result {
        Ok(r) => match (r.task_version, r.task_state) {
            (Some(v), Some(_)) => v,
            _ => {
                tracing::warn!(
                    module_id = %module_id,
                    task_id = %id,
                    "ctx.detached: task_create did not return version/state"
                );
                return;
            }
        },
        Err(e) => {
            tracing::warn!(
                module_id = %module_id,
                task_id = %id,
                error = %e,
                "ctx.detached: task_create failed"
            );
            return;
        }
    };

    // Release the auto-acquired task back to pending so the engine routes it.
    let id_for_release = id.to_string();
    if let Err(e) = storage
        .transact(move |db| db.task_release(&id_for_release, ver, now, 30_000))
        .await
    {
        tracing::warn!(
            module_id = %module_id,
            task_id = %id,
            error = %e,
            "ctx.detached: task_release failed (task remains acquired)"
        );
    }
}
