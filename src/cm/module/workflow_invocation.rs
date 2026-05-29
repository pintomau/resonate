//! `WorkflowInvocationTask` — N-fiber dispatch.
//!
//! Spawned per `InvokeWorkflow` `HandlerRequest` as a sibling fiber inside
//! `Store::run_concurrent` (NOT as a `tokio::spawn`). The select arm spawns
//! the task and returns immediately, so N workflow invocations per module
//! can be in-flight concurrently — the next `InvokeWorkflow` does not wait
//! for the prior one to finish.
//!
//! Invariants enforced by debug-assert in `run`:
//!   - `register_fiber` returns a non-zero rep.
//!   - The freshly-registered fiber is found by `fiber_for(rep)`.
//!   - `in_flight` has exactly one matching `(task_id, version)` after push.
//!   - Outcome is read from THIS fiber's `Arc<FiberState>`, never from a
//!     shared Ctx slot — sibling fibers cannot clobber each other's outcomes.
//!   - `in_flight` pop removes exactly one entry.
//!   - `unregister_fiber` actually removes the entry.
//!   - `hooks.notify_exit()` fires AFTER fiber unregistration and in_flight
//!     pop, so any test waiting on the hook sees consistent state.

use std::sync::Arc;
use tokio::sync::Mutex;
use wasmtime::component::{Accessor, AccessorTask};

use crate::persistence::Storage;

use crate::cm::ctx::{Ctx, WorkflowOutcome};
use crate::cm::fiber::FiberState;
use crate::cm::module::loop_helpers::{release_task, settle_workflow};
use crate::cm::module::r#loop::call_invoke_workflow;
use crate::cm::runtime_hooks::RuntimeHooks;
use crate::cm::RuntimeConfig;

/// Per-invocation fiber state for top-level workflow dispatch. Constructed by
/// `module_loop`'s `InvokeWorkflow` arm; spawned via `accessor.spawn`.
pub(crate) struct WorkflowInvocationTask {
    pub task_id: String,
    pub task_version: i64,
    pub workflow_name: String,
    pub args: Vec<u8>,
    pub fiber: Arc<FiberState>,
    pub module_id: String,
    pub storage: Arc<Storage>,
    pub config: RuntimeConfig,
    pub in_flight: Arc<Mutex<Vec<(String, i64)>>>,
    pub hooks: Arc<RuntimeHooks>,
}

impl AccessorTask<Ctx> for WorkflowInvocationTask {
    async fn run(self, accessor: &Accessor<Ctx>) -> wasmtime::Result<()> {
        let WorkflowInvocationTask {
            task_id,
            task_version,
            workflow_name,
            args,
            fiber,
            module_id,
            storage,
            config,
            in_flight,
            hooks,
        } = self;

        // Debug invariant: the fiber we own matches the (task_id, version)
        // the dispatch arm built it for.
        debug_assert_eq!(
            fiber.task_id, task_id,
            "WorkflowInvocationTask: fiber.task_id mismatches task_id"
        );
        debug_assert_eq!(
            fiber.task_version, task_version,
            "WorkflowInvocationTask: fiber.task_version mismatches task_version"
        );
        debug_assert_eq!(
            fiber.root_task_id, task_id,
            "WorkflowInvocationTask: top-level fiber root_task_id != task_id"
        );
        debug_assert!(
            fiber.peek_outcome_is_none(),
            "WorkflowInvocationTask: fresh fiber should have no outcome — was construction racy?"
        );

        // 1. Push to in_flight BEFORE entering the guest so the heartbeat
        //    arm sees the lease while the workflow is live.
        //    All mutations and debug_asserts happen under ONE lock acquisition
        //    so that N-fiber concurrency (N≥2 simultaneous pushes) cannot
        //    interleave between the before-length read and the post-push check.
        {
            let mut guard = in_flight.lock().await;
            let before = guard.len();
            guard.push((task_id.clone(), task_version));
            // Debug invariant: push grew by exactly one.
            debug_assert_eq!(
                guard.len(),
                before + 1,
                "in_flight: push grew the vec by exactly one"
            );
            // Debug invariant: exactly one matching entry now.
            debug_assert_eq!(
                guard
                    .iter()
                    .filter(|(tid, tv)| tid == &task_id && *tv == task_version)
                    .count(),
                1,
                "in_flight: expected exactly one (task_id, version) match after push"
            );
        }
        // Sanity: task_version must be a positive Resonate version. Version 0
        // is engine-reserved (uncreated task); a dispatched task always has
        // version >= 1.
        debug_assert!(
            task_version >= 1,
            "WorkflowInvocationTask: task_version must be >= 1, got {}",
            task_version
        );

        // 2. Invoke the guest. `call_invoke_workflow` registers our fiber
        //    against a fresh rep and unregisters it after the guest returns
        //    (or traps). Host imports recover the fiber via the rep stored
        //    in their `self_: Resource<Workflow>` arg.
        //
        // AccessorTask gives us Accessor<Ctx, HasSelf<Ctx>>, but call_invoke_workflow
        // (and other host-side helpers parameterized as `Accessor<T, Ctx>`) needs the
        // projection from HasSelf<Ctx> to Ctx. This is wit-bindgen's standard pattern
        // for going from spawn-side to host-side accessor shapes.
        let host_accessor = accessor.with_getter::<Ctx>(|t| t);
        let result =
            call_invoke_workflow::<Ctx>(&host_accessor, Arc::clone(&fiber), &workflow_name, &args)
                .await;

        // 3. Read THIS fiber's outcome. Outcome lives per-fiber on
        //    `FiberState`, so a sibling `WorkflowInvocationTask` running
        //    concurrently has its own `Arc<FiberState>` and cannot clobber
        //    ours.
        let outcome = fiber.take_outcome();

        // 4. Match (outcome, result) — 6 branches covering every combination
        //    of "host import terminated the invocation" and "guest returned".
        match (outcome, result) {
            (Some(WorkflowOutcome::Suspended { fence_id }), _) => {
                tracing::debug!(
                    module_id = %module_id,
                    task_id = %task_id,
                    %fence_id,
                    "workflow suspended"
                );
            }
            (Some(WorkflowOutcome::Transient { reason }), _) => {
                tracing::warn!(
                    module_id = %module_id,
                    task_id = %task_id,
                    %reason,
                    "workflow transient — releasing"
                );
                release_task(
                    &storage,
                    &task_id,
                    task_version,
                    config.lease_timeout_ms as i64,
                )
                .await;
            }
            (Some(WorkflowOutcome::Permanent { reason }), _) => {
                tracing::warn!(
                    module_id = %module_id,
                    task_id = %task_id,
                    %reason,
                    "workflow rejected (permanent)"
                );
                settle_workflow(
                    &storage,
                    &task_id,
                    task_version,
                    "rejected",
                    reason.as_bytes(),
                )
                .await;
            }
            (None, Err(reason)) => {
                tracing::warn!(
                    module_id = %module_id,
                    task_id = %task_id,
                    %reason,
                    "workflow rejected"
                );
                settle_workflow(
                    &storage,
                    &task_id,
                    task_version,
                    "rejected",
                    reason.as_bytes(),
                )
                .await;
            }
            (Some(WorkflowOutcome::Resolved { value }), _) => {
                settle_workflow(&storage, &task_id, task_version, "resolved", &value).await;
            }
            (None, Ok(value)) => {
                settle_workflow(&storage, &task_id, task_version, "resolved", &value).await;
            }
        }

        // 5. Pop from in_flight.
        let popped = {
            let mut guard = in_flight.lock().await;
            let before = guard.len();
            guard.retain(|(tid, tv)| !(tid == &task_id && *tv == task_version));
            before - guard.len()
        };
        debug_assert_eq!(
            popped, 1,
            "in_flight pop: expected exactly 1 match for ({}, {})",
            task_id, task_version
        );

        // 6. Debug invariant: outcome was consumed — the slot must be empty
        //    now. Uses `peek_outcome_is_none()` rather than `take_outcome()`
        //    so the assert cannot silently consume a real value.
        debug_assert!(
            fiber.peek_outcome_is_none(),
            "WorkflowInvocationTask: outcome should already have been consumed"
        );

        // 7. notify_exit fires AFTER both fiber unregistration (done inside
        //    call_invoke_workflow) AND in_flight pop, so any test observing
        //    `wait_for_exits` sees consistent state. We record the count
        //    snapshot first as a sanity check.
        #[cfg(feature = "test-simulator")]
        let exits_before = hooks.workflow_exit_count();
        hooks.notify_exit();
        #[cfg(feature = "test-simulator")]
        debug_assert!(
            hooks.workflow_exit_count() > exits_before,
            "notify_exit must monotonically grow workflow_exit_count"
        );

        tracing::info!(
            module_id = %module_id,
            task_id = %task_id,
            "workflow done"
        );
        Ok(())
    }
}
