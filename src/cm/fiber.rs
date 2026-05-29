//! Per-fiber state for fence-id allocation and workflow outcome.
//!
//! `FiberState` mirrors `resonate-sdk-rs/resonate/src/context.rs::Context`:
//! each spawned sibling gets a fresh `FiberState` with its own `task_id` and
//! atomic `fence_seq` counter, so nested `ctx.run` produces correctly
//! namespaced fence IDs (`parent.0.0`, `parent.0.1`, …) and parallel
//! `ctx.run` calls from the same parent allocate IDs deterministically
//! without racing.
//!
//! ## Where instances live
//!
//! Each `FiberState` is wrapped in an `Arc` and stored in `Ctx::fiber_states`,
//! a `HashMap<u32, Arc<FiberState>>` keyed by a `Resource<Workflow>` rep
//! that the host allocates per `invoke-workflow` invocation. Host imports
//! recover the calling fiber via `Ctx::fiber_for(self_.rep())`. Concurrent
//! siblings live in the map simultaneously; the rep is the natural per-call
//! discriminator. Callers (`WorkflowInvocationTask`, `CtxRunSiblingTask`)
//! also hold an `Arc` clone so they can read `take_outcome()` after the
//! guest returns.
//!
//! ## Why `Ctx::fiber_states` rather than a `tokio::task_local!`
//!
//! An earlier design stored the active `FiberState` in a `task_local!` slot.
//! That breaks under wasmtime's component-model-async: host-import futures
//! are polled from `ConcurrentState::futures` (a `FuturesUnordered` driven
//! by the `Store::run_concurrent` body), not directly inside the outer
//! future's task-local scope. A `task_local!` set around
//! `call_invoke_workflow` is therefore unset by the time the host import
//! body runs. Keying off a host-allocated `Resource<Workflow>` rep
//! sidesteps this entirely.
//!
//! ## Invariants
//!
//! - **Per-fiber outcome.** `outcome` lives here, not on `Ctx`. A shared
//!   `Ctx` slot would race under N-fiber dispatch: sibling fibers reading
//!   and writing concurrently could observe each other's values. Per-fiber
//!   storage trivially eliminates that — the outcome a fiber reads is the
//!   one a host import on the same fiber set.
//! - **`root_task_id` inheritance.** A `ctx.run` sibling's `task_id` is the
//!   parent-allocated fence id (e.g. `task-1.0`), but its `root_task_id`
//!   stays equal to the parent's so `ctx.rpc` inside a sibling still
//!   `task_suspend`s the right Resonate task.
//!
//! The `FIBER` `tokio::task_local!` slot defined below is unused by the
//! current host imports (kept for future synchronous code paths that could
//! benefit, e.g. a terminate-and-replay path that runs inside the host
//! import body and CAN see a task-local).

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;

use crate::cm::ctx::WorkflowOutcome;

/// Per-fiber state. Lives in `Ctx::fiber_states`, one instance per workflow
/// fiber (top-level or `ctx.run` sibling). Mirrors
/// `resonate-sdk-rs/resonate/src/context.rs::Context`: each spawned sibling
/// gets a fresh `FiberState` with its own `task_id` and `seq` counter, so
/// nested `ctx.run` produces correctly namespaced fence IDs
/// (`parent.0.0`, `parent.0.1`, ...) and parallel `ctx.run` from the same
/// parent allocates IDs deterministically via the atomic counter without
/// racing.
pub struct FiberState {
    /// Logical fiber id — used as the prefix for fence allocation
    /// (`{task_id}.{seq}`). For the top-level workflow this equals
    /// `root_task_id`; for a `ctx.run` sibling this is the fence_id the
    /// parent allocated (e.g. `task-1.0`).
    pub task_id: String,
    /// Resonate task version. Inherited unchanged across `ctx.run` sibling
    /// spawns — siblings don't have their own Resonate task, so they share
    /// the root task's version for the duration of the invocation.
    pub task_version: i64,
    /// The actual Resonate task id this invocation belongs to — the one
    /// `task_suspend` operates on. For the top-level workflow this equals
    /// `task_id`. For nested fibers it stays the same as the parent's
    /// `root_task_id`, even when `task_id` is rewritten to the fence id.
    /// Without this, `ctx.rpc` inside a `ctx.run` sibling would call
    /// `task_suspend(fence_id, ...)` which doesn't match any task —
    /// task_matched=false → silent suspension failure.
    pub root_task_id: String,
    /// Monotonically increasing counter for positional fence-id allocation.
    pub fence_seq: AtomicU32,
    /// Per-fiber workflow outcome. Set by host imports that terminate the
    /// current invocation (`ctx.rpc`, `ctx.sleep`, `ctx.promise`, plus
    /// permanent / transient failures). Read by `WorkflowInvocationTask`
    /// after the guest returns to decide whether to call `task_fulfill`
    /// (Resolved / Permanent), `task_release` (Transient), or do nothing
    /// (Suspended — task stays in `'suspended'` state).
    ///
    /// Lives on `FiberState` rather than `Ctx` to avoid a race under N-fiber
    /// dispatch: with a Ctx-shared outcome, sibling fibers reading and
    /// writing it concurrently could observe each other's values. Per-fiber
    /// storage makes the lifetime trivially correct — the outcome a fiber
    /// reads is the one a host import on the same fiber set.
    pub outcome: Mutex<Option<WorkflowOutcome>>,
}

impl FiberState {
    /// Construct a fresh `FiberState` with `outcome = None` and `fence_seq = 0`.
    pub fn new(task_id: String, task_version: i64, root_task_id: String) -> Self {
        Self {
            task_id,
            task_version,
            root_task_id,
            fence_seq: AtomicU32::new(0),
            outcome: Mutex::new(None),
        }
    }

    /// Allocate the next fence id: `{task_id}.{seq}`. Synchronous — all
    /// allocation happens before any `.await` inside a host import, so
    /// `tokio::join!(c.run(...), c.run(...))` from the same fiber gets
    /// deterministic IDs (seq 0, 1, 2... in lexical order of the `ctx.run`
    /// calls), matching the SDK semantics.
    pub fn next_fence_id(&self) -> String {
        let seq = self.fence_seq.fetch_add(1, Ordering::SeqCst);
        format!("{}.{}", self.task_id, seq)
    }

    /// Build a `CtxFenceSnapshot` for passing into `fences::fence_call_*`.
    /// Uses `task_id` (the logical fiber id) for fence ANCHORING — fences
    /// are owned by the fiber. Callers needing the actual Resonate task id
    /// for `task_suspend` should read `self.root_task_id` separately.
    /// Caller provides `origin_id` from the Store-scoped `Ctx` (which is
    /// shared across all fibers — they're all in the same module).
    pub fn snapshot_for_fence(&self, origin_id: &str) -> crate::cm::ctx::CtxFenceSnapshot {
        crate::cm::ctx::CtxFenceSnapshot {
            origin_id: origin_id.to_string(),
            task_id: self.task_id.clone(),
            task_version: self.task_version,
        }
    }

    /// Record the outcome for this fiber. Called from host imports that
    /// drive non-Resolved transitions (Suspended / Transient / Permanent).
    /// In debug builds, panics if called twice on the same fiber — that
    /// indicates either a host-import logic error or a race that the
    /// per-fiber migration was supposed to prevent.
    pub fn set_outcome(&self, outcome: WorkflowOutcome) {
        let mut guard = self.outcome.lock().unwrap();
        debug_assert!(
            guard.is_none(),
            "FiberState::set_outcome called twice — race or logic error"
        );
        *guard = Some(outcome);
    }

    /// Consume and return the current outcome. Called by
    /// `WorkflowInvocationTask` once per invocation, after the call returns.
    pub fn take_outcome(&self) -> Option<WorkflowOutcome> {
        self.outcome.lock().unwrap().take()
    }

    /// Non-consuming check of the outcome slot. Used in debug_asserts where
    /// `take_outcome()` would silently consume an outcome (data loss).
    pub fn peek_outcome_is_none(&self) -> bool {
        self.outcome.lock().unwrap().is_none()
    }
}

tokio::task_local! {
    /// Per-fiber state slot. Set by `module_loop` when dispatching an
    /// `InvokeWorkflow` request, and re-scoped by `ctx.run` when spawning
    /// a sibling fiber. Host imports read fence state via `FIBER.with(...)`.
    pub static FIBER: FiberState;
}
