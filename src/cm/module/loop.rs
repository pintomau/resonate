//! Module event loop.
//!
//! `module_loop` is the single long-lived `tokio::task` spawned per installed
//! module. The installer pre-builds the wasmtime `Engine`, compiles the
//! guest component, registers all host bindings via `Cm::add_to_linker`,
//! and instantiates the guest asynchronously; this function takes ownership
//! of the resulting `Store<Ctx>` and drives it for the module's lifetime.
//!
//! ## Inside `Store::run_concurrent`
//!
//! Once the loop enters `Store::run_concurrent`, it does two things:
//!
//! 1. Spawns the **reactor fiber** (`ReactorFiberTask`) once. The fiber
//!    owns a `StreamReader<Signal>` built from an `MpscStreamProducer` that
//!    drains the per-module `signal_rx` channel. The reactor fiber runs for
//!    the module's lifetime; it exits when the producer signals EOF.
//! 2. Runs a `tokio::select!` loop with **four arms**:
//!    - `unload_rx` — graceful drain. Closes the reactor stream first
//!      (so the guest reactor sees EOF before suspend runs), calls
//!      `lifecycle::suspend`, persists the returned bytes to
//!      `kv["__lifecycle__"]`, then breaks.
//!    - `handler_req_rx` — workflow dispatch. Each `InvokeWorkflow` is
//!      spawned via `accessor.spawn(WorkflowInvocationTask)` as a sibling
//!      fiber; the arm returns immediately, so N concurrent invocations
//!      result in N sibling fibers (see `super::workflow_invocation`).
//!    - heartbeat tick — batched lease extension for every task currently
//!      in `in_flight` (one `Storage::transact` per tick, regardless of
//!      `in_flight` size; see `super::heartbeat`).
//!    - the `tokio::select!` `biased;` directive guarantees the unload arm
//!      always wins when it and another arm fire simultaneously — required
//!      for clean shutdown ordering.
//!
//! ## Closure form for `Store::run_concurrent`
//!
//! `Store::run_concurrent` takes `impl AsyncFnOnce(&Accessor<T>) -> R`,
//! which requires a Higher-Ranked Trait Bound (HRTB) over the `Accessor`
//! lifetime. The `|accessor| Box::pin(async move { ... })` pattern does
//! NOT satisfy this bound — the inner `async move` block captures a
//! specific lifetime. We must use Rust's native `async` closure syntax
//! (`async move |_accessor| { ... }`), which the compiler infers as
//! higher-ranked.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, watch};
use wasmtime::component::{Accessor, Resource, StreamReader};
use wasmtime::{AsContextMut, Store};

use crate::persistence::Storage;

use super::workflow_invocation::WorkflowInvocationTask;
use super::{HandlerRequest, MpscStreamProducer, ReactorFiberTask, Signal};
use crate::cm::ctx::Ctx;
use crate::cm::fiber::FiberState;
use crate::cm::host::bindings::resonate::cm::ctx::Workflow;
use crate::cm::host::bindings::Cm;
use crate::cm::kv::KvStore;
use crate::cm::runtime_hooks::RuntimeHooks;
use crate::cm::RuntimeConfig;

/// Per-module event loop. One task per `install_module` call; exits when
/// `unload_rx` fires `true`. Receives the pre-built `Store<Ctx>` and
/// `Arc<Cm>` from the install path — compile and instantiation happen
/// upstream so failures surface synchronously as `RuntimeError::WasmCompile`.
#[allow(clippy::too_many_arguments)]
pub async fn module_loop(
    module_id: String,
    mut store: Store<Ctx>,
    cm: Arc<Cm>,
    storage: Arc<Storage>,
    config: RuntimeConfig,
    pid: String,
    kv: Arc<KvStore>,
    hooks: Arc<RuntimeHooks>,
    signal_rx: mpsc::Receiver<Signal>,
    forwarder_unload_rx: watch::Receiver<bool>,
    forwarder_unload_tx: watch::Sender<bool>,
    mut handler_req_rx: mpsc::Receiver<HandlerRequest>,
    mut unload_rx: watch::Receiver<bool>,
    mut query_rx: mpsc::Receiver<super::StateQuery>,
) {
    // Defensive: ensure Ctx.cm is wired. The caller (install_module_from_bytes)
    // should already have done this; doing it again is cheap and protects
    // against future callers that forget.
    {
        let data = store.data_mut();
        if data.cm.lock().unwrap().is_none() {
            *data.cm.lock().unwrap() = Some(Arc::clone(&cm));
        }
    }
    tracing::info!(module_id = %module_id, "module_loop: starting");

    // ── In-flight task set for heartbeat batching ────────────────────────────
    let heartbeat_interval_ms = (config.lease_timeout_ms / 3).max(1000);
    let mut heartbeat_tick = tokio::time::interval(Duration::from_millis(heartbeat_interval_ms));
    // Consume the first tick that fires immediately so the heartbeat arm
    // doesn't wake up spuriously on the first select! iteration.
    heartbeat_tick.tick().await;

    // Snapshot of in-flight task IDs + versions used by the heartbeat tick
    // to extend leases in one batched `Storage::transact`.
    let in_flight: Arc<tokio::sync::Mutex<Vec<(String, i64)>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    // ── Main select! loop inside Store::run_concurrent ───────────────────────
    //
    // IMPORTANT: `run_concurrent` takes `impl AsyncFnOnce(&Accessor<T>) -> R`.
    // The `async move |_accessor: &Accessor<Ctx>|` form satisfies the HRTB
    // because the compiler can infer the closure is higher-ranked over the
    // `Accessor` lifetime.  The `Box::pin(async move { ... })` wrapper does
    // NOT satisfy it (the inner block captures a specific lifetime `'2`).
    //
    // `module_id` is cloned here so the outer function retains a copy for
    // the error/exit log lines after `run_concurrent` returns.
    let module_id_loop = module_id.clone();
    let storage_loop = Arc::clone(&storage);
    let config_loop = config.clone();
    let kv_loop = Arc::clone(&kv);
    let hooks_loop = Arc::clone(&hooks);
    // Capture cm clone for the reactor fiber; the run_concurrent body itself
    // doesn't need cm (call_invoke_workflow pulls it from Ctx).
    let cm_for_reactor = Arc::clone(&cm);
    drop(cm);
    let run_result: wasmtime::Result<wasmtime::Result<()>> = Store::run_concurrent(&mut store, async move |accessor: &Accessor<Ctx>| {
        let module_id = module_id_loop;
        let storage = storage_loop;
        let config = config_loop;
        let hooks = hooks_loop;

        // ── Spawn the reactor fiber as a sibling.
        //
        // Construct the StreamReader<Signal> from MpscStreamProducer, then
        // hand the owned reader to the reactor fiber. The producer polls
        // `signal_rx` for new items; dropping `signal_rx`'s sender (or
        // flipping `forwarder_unload_rx` to true) signals EOF.
        //
        // No FiberState registered for the reactor fiber (non-negotiable
        // §2.1.6): reactor.publish / reactor.detached are fence-free.
        let producer = MpscStreamProducer {
            rx: signal_rx,
            unload_signal: forwarder_unload_rx,
        };
        let stream_reader_res: wasmtime::Result<StreamReader<Signal>> = accessor
            .with(|mut a| {
                let mut store_ctx_mut = a.as_context_mut();
                StreamReader::new(&mut store_ctx_mut, producer)
            });
        let stream_reader = match stream_reader_res {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(module_id = %module_id, ?e, "module_loop: StreamReader::new failed");
                return wasmtime::Result::Ok(());
            }
        };
        let _reactor_handle = accessor.spawn(ReactorFiberTask {
            cm: cm_for_reactor,
            stream_reader,
        });

        loop {
            tokio::select! {
                biased;

                // Highest-priority arm: graceful unload signal.
                _ = unload_rx.changed() => {
                    if *unload_rx.borrow() {
                        tracing::info!(
                            module_id = %module_id,
                            "module_loop: unload signal received, draining"
                        );

                        // Close the reactor stream FIRST so the guest reactor
                        // sees EOF and invoke-reactor exits before suspend
                        // runs (otherwise suspend can race with an in-flight
                        // reactor invocation). The MpscStreamProducer checks
                        // `unload_signal.borrow()` at the top of poll_produce
                        // and returns StreamResult::Dropped immediately when
                        // set.
                        let _ = forwarder_unload_tx.send(true);
                        // Yield so the producer wakes and the reactor fiber
                        // gets a chance to exit before suspend.
                        tokio::task::yield_now().await;

                        // Call the guest's lifecycle::suspend and persist
                        // returned bytes to kv["__lifecycle__"]. Failures are
                        // non-fatal — a buggy guest must not brick unload.
                        // The next install would see no `__lifecycle__` and
                        // call resume(None), which is a recoverable cold-start.
                        let cm_local = accessor
                            .with(|mut a| a.get().cm.lock().unwrap().as_ref().map(Arc::clone));
                        if let Some(cm_local) = cm_local {
                            let host_accessor = accessor.with_getter::<Ctx>(|t| t);
                            match cm_local
                                .resonate_cm_lifecycle()
                                .call_suspend(&host_accessor)
                                .await
                            {
                                Ok(bytes) => {
                                    if let Err(e) =
                                        kv_loop.put_lifecycle(&module_id, bytes).await
                                    {
                                        tracing::warn!(
                                            module_id = %module_id,
                                            ?e,
                                            "lifecycle::suspend persist failed"
                                        );
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        module_id = %module_id,
                                        ?e,
                                        "lifecycle::suspend call failed; proceeding with drain"
                                    );
                                }
                            }
                        }

                        // Release every in-flight task back to pending. TTL is
                        // the configured lease — matches what `release_task`
                        // and other callers use. We snapshot the in-flight
                        // set under the mutex, drop the lock, then iterate.
                        let snapshot = in_flight.lock().await.clone();
                        let now = system_time_ms();
                        let ttl = config.lease_timeout_ms as i64;
                        for (task_id, version) in snapshot {
                            let id = task_id.clone();
                            let v = version;
                            let _ = storage
                                .transact(move |db| db.task_release(&id, v, now, ttl))
                                .await;
                        }
                        tracing::info!(
                            module_id = %module_id,
                            "module_loop drained, exiting"
                        );
                        break;
                    }
                }

                // Workflow dispatch arm.
                //
                // Each `InvokeWorkflow` is spawned via
                // `accessor.spawn(WorkflowInvocationTask)`. The select arm
                // returns immediately, so N concurrent `InvokeWorkflow`
                // requests result in N sibling fibers running inside this
                // `Store::run_concurrent` alongside the reactor fiber.
                // Cross-fiber outcome state lives on `FiberState::outcome`
                // (per-fiber `Arc`), avoiding races on shared Ctx state.
                Some(req) = handler_req_rx.recv() => {
                    match req {
                        HandlerRequest::InvokeWorkflow { task_id, task_version, workflow_name, args, root_id: _ } => {
                            // Build the top-level FiberState for this
                            // invocation. Top-level: logical fiber id ==
                            // real Resonate task id.
                            let fiber = Arc::new(FiberState::new(
                                task_id.clone(),
                                task_version,
                                task_id.clone(),
                            ));

                            // Project the top-level `Accessor<Ctx, HasSelf<Ctx>>` into
                            // `Accessor<Ctx, Ctx>` — `WorkflowInvocationTask` impl
                            // matches `AccessorTask<Ctx>` which has `D = HasSelf<Ctx>`;
                            // `accessor.spawn` accepts via the same accessor shape.
                            accessor.spawn(WorkflowInvocationTask {
                                task_id,
                                task_version,
                                workflow_name,
                                args,
                                fiber,
                                module_id: module_id.clone(),
                                storage: Arc::clone(&storage),
                                config: config.clone(),
                                in_flight: Arc::clone(&in_flight),
                                hooks: Arc::clone(&hooks),
                            });
                        }
                    }
                }

                // No `signal_rx` arm here: signal forwarding lives in the
                // `MpscStreamProducer` (drained by the wasmtime concurrent
                // driver via `poll_produce`) and is consumed by
                // `ReactorFiberTask`.

                // Heartbeat tick arm — batched lease extension for all
                // in-flight tasks in this module. One Storage::transact per
                // tick regardless of in_flight size.
                _ = heartbeat_tick.tick() => {
                    let snapshot = in_flight.lock().await.clone();
                    crate::cm::module::heartbeat::batched_heartbeat(
                        &storage,
                        &pid,
                        &snapshot,
                    ).await;
                }

                // State-query arm. Calls the guest's `state::read-state` export
                // inline (same shape as the `lifecycle::suspend` call in the
                // unload arm) and answers the waiting `get_state` caller.
                Some(super::StateQuery { key, reply }) = query_rx.recv() => {
                    let cm_local = accessor
                        .with(|mut a| a.get().cm.lock().unwrap().as_ref().map(Arc::clone));
                    let result = if let Some(cm_local) = cm_local {
                        let host_accessor = accessor.with_getter::<Ctx>(|t| t);
                        cm_local
                            .resonate_cm_state()
                            .call_read_state(&host_accessor, key)
                            .await
                            .unwrap_or(None)
                    } else {
                        None
                    };
                    // Receiver may have dropped (caller timed out); ignore.
                    let _ = reply.send(result);
                }
            }
        }
        wasmtime::Result::Ok(())
    })
    .await;

    if let Err(err) = run_result {
        tracing::error!(
            module_id = %module_id,
            ?err,
            "module_loop: run_concurrent exited with error"
        );
    }

    tracing::info!(module_id = %module_id, "module_loop exited");
}

/// Call the guest's `invoke-workflow` export with a host-allocated `Workflow`
/// resource. Pulls the previously-stashed `Cm` instance from `Ctx` and routes
/// the call through `Cm::resonate_cm_guest().call_invoke_workflow(...)`, which
/// uses `TypedFunc::call_concurrent(accessor, ...)` under the hood.
///
/// `TypedFunc::call_async` is incompatible here — it needs `StoreContextMut`
/// which can't be held across an await inside `Accessor::with`. The smoke
/// test (`tests/smoke.rs:63-87`) uses `call_async` because it doesn't run
/// inside `run_concurrent`; that pattern is not applicable to a live
/// `run_concurrent` body.
///
/// Used by both the top-level invocation in `module_loop`'s `InvokeWorkflow`
/// arm and by the sibling-fiber spawn in `workflow.run` (`CtxRunSiblingTask`).
/// In both call sites the surrounding `FIBER::scope` provides the per-fiber
/// fence state — `call_invoke_workflow` itself doesn't touch FIBER.
///
/// Returns `Result<Vec<u8>, String>` matching the WIT guest signature.
/// Call the guest's `invoke-workflow` export with a per-call `Workflow`
/// resource whose `rep` keys a freshly-registered `FiberState` in
/// `Ctx::fiber_states`. Host imports (`workflow.run` / `workflow.rpc` /
/// `workflow.sleep` / `workflow.promise` / `workflow.publish`) recover the
/// fiber state by reading their `self_: Resource<Workflow>` arg's rep and
/// looking it up in `Ctx::fiber_states` — NOT from a `tokio::task_local!`,
/// because wasmtime polls the host-import futures from
/// `ConcurrentState::futures` outside the outer `Store::run_concurrent`
/// future's task-local scope (see `Ctx::fiber_states` docs).
pub(crate) async fn call_invoke_workflow<T: Send + 'static>(
    accessor: &Accessor<T, Ctx>,
    fiber: Arc<FiberState>,
    name: &str,
    args: &[u8],
) -> Result<Vec<u8>, String> {
    // 1. Pull the cached `Arc<Cm>` from Ctx (set by `module_loop` after
    //    `Cm::instantiate_async`). Cheap `Arc` clone.
    let cm = accessor.with(|mut a| a.get().cm.lock().unwrap().as_ref().map(Arc::clone));
    let cm = match cm {
        Some(c) => c,
        None => {
            return Err(
                "invoke-workflow: Cm not initialized (module_loop never ran instantiate)".into(),
            );
        }
    };
    // 2. Register the per-invocation fiber state under a fresh rep. Callers
    //    (`WorkflowInvocationTask`, `CtxRunSiblingTask`) hold their own
    //    `Arc<FiberState>` clone so they can read `take_outcome()` after the
    //    guest returns — the `Ctx::fiber_states` map shares ownership.
    let rep = accessor.with(|mut a| a.get().register_fiber(Arc::clone(&fiber)));
    debug_assert!(rep > 0, "register_fiber returned sentinel rep 0");
    // 3. Build the `Workflow` resource that the guest passes back to host
    //    imports as `self_` — the rep is our discriminator.
    let workflow: Resource<Workflow> = Resource::new_own(rep);
    let res = cm
        .resonate_cm_guest()
        .call_invoke_workflow(accessor, name.to_string(), workflow, args.to_vec())
        .await;
    // 4. Clean up the fiber-state entry. (Belt-and-braces — the resource
    //    drop handler also clears it; doing it here too keeps the
    //    fiber_states map bounded even if the guest leaks the handle.)
    accessor.with(|mut a| a.get().unregister_fiber(rep));
    match res {
        Ok(inner) => inner,
        // wasmtime-level error (trap, link failure, etc.) — treat as a
        // rejection with the error string. Traps aren't classified
        // transient vs permanent today; future work could refine this.
        Err(e) => Err(format!("invoke-workflow trap: {e}")),
    }
}

fn system_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
