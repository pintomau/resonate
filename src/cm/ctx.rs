//! Per-Store host state.
//!
//! One `Ctx` per loaded module's Store. Holds module-scoped state that the
//! WIT-binding trait implementations need: WASI ctx and resource table,
//! `module_id` and `origin_id`, the file-backed [`KvStore`] handle, the
//! Resonate [`Storage`], a handle to the bindgen-generated [`Cm`] (so host
//! imports can spawn `ctx.run` sibling fibers), and the per-fiber state
//! map.
//!
//! ## Per-fiber identity
//!
//! Each in-flight workflow invocation has its own [`FiberState`] (fence
//! counter, outcome slot, task identity). Instances live in
//! `Ctx::fiber_states`, keyed by the `Resource<Workflow>` rep the host
//! allocates per `invoke-workflow` call; host imports recover the caller
//! via `Ctx::fiber_for(self_.rep())`. The design rationale (why a map keyed
//! by rep rather than a `tokio::task_local!`) and the per-fiber outcome
//! invariant are documented in [`crate::fiber`].

use std::collections::HashMap;
use std::sync::atomic::AtomicU32;
use std::sync::{Arc, Mutex};

use crate::persistence::Storage;
use wasmtime::component::{HasData, ResourceTable};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};

use crate::cm::fiber::FiberState;
use crate::cm::host::bindings::Cm;
use crate::cm::kv::KvStore;

/// Per-Store host state.
pub struct Ctx {
    pub wasi: WasiCtx,
    pub table: ResourceTable,

    /// File-backed per-module KV scoped to this Store's `module_id`. Host
    /// imports trampoline through `KvStore::{get,put_user,delete_user}` using
    /// `module_id` as the scope.
    pub kv: Arc<KvStore>,

    /// Module identity. Used in log lines and fence-id construction.
    pub module_id: String,

    /// Always `"module:{module_id}"`. Used as the lineage origin tag for all
    /// promises and tasks created by this module's workflows.
    pub origin_id: String,

    /// Resonate persistence layer. Shared between all host imports in this
    /// Store.
    pub storage: Arc<Storage>,

    /// Per-module process id. Scopes lease ownership to the module loop:
    /// heartbeats use it (Task 12), `task_acquire` claims tasks under it,
    /// and `unload_module`'s release happens under it.
    pub pid: String,

    /// Cached `Cm` bindgen instance for the guest. Set by `module_loop`
    /// immediately after `Cm::instantiate_async` so that `workflow.run` host
    /// imports can spawn a sibling fiber that calls back into the guest's
    /// `invoke-workflow` export via
    /// `Cm::resonate_cm_guest().call_invoke_workflow(accessor, ...)`.
    ///
    /// Wrapped in `Arc` because bindgen's `Cm` struct isn't derive-`Clone`able
    /// (the per-interface `Guest` types are `Clone` but `Cm` itself isn't —
    /// bindgen elects not to derive it). `Arc<Cm>` is cheap to clone and
    /// `Cm` is read-only after instantiation.
    ///
    /// `None` until set (e.g. during early host stub calls in tests that
    /// don't go through `module_loop`).
    pub cm: Mutex<Option<Arc<Cm>>>,

    /// Per-`Workflow`-resource fiber state. Each call to the guest's
    /// `invoke-workflow` export receives a fresh `Resource<Workflow>` whose
    /// `rep` keys into this map; the `FiberState` carries `task_id` /
    /// `task_version` / `root_task_id` / `fence_seq` for that fiber.
    ///
    /// Why a Ctx-resident map instead of `tokio::task_local!`? wasmtime's
    /// component-model-async host-import futures aren't polled inside the
    /// outer `Store::run_concurrent` future's task-local scope — they live
    /// in `ConcurrentState::futures` (a `FuturesUnordered`) that the
    /// run-concurrent driver polls in its own poll-cycle. So a
    /// `tokio::task_local!` slot set around the parent's
    /// `call_invoke_workflow` call is NOT visible inside the host import's
    /// future. The fiber identity therefore needs a Store-shared carrier;
    /// the `Resource<Workflow>` rep is the natural keying mechanism because
    /// every host-import on a workflow takes a `Resource<Workflow>` as its
    /// `self_` arg.
    ///
    /// Concurrent siblings live in the map simultaneously — keys are unique
    /// per spawn. Cleanup happens via the resource's `drop` handler (the
    /// guest drops the workflow handle when its `invoke-workflow` call
    /// returns), but we also remove the entry from `call_invoke_workflow`
    /// when its outer future completes for safety.
    pub fiber_states: Mutex<HashMap<u32, Arc<FiberState>>>,

    /// Monotonic counter for `Resource<Workflow>` rep allocation. Each
    /// invocation of the guest's `invoke-workflow` (from `module_loop` and
    /// from sibling spawns) gets a fresh rep — this both gives us a unique
    /// `fiber_states` key and ensures the guest never sees two live
    /// workflow handles with the same rep.
    pub next_workflow_rep: AtomicU32,
}

/// Result of a workflow invocation, as observed by `module_loop` after the
/// guest returns. Set by host imports that need to drive task lifecycle in
/// ways `Result<Vec<u8>, String>` can't express on its own.
#[derive(Clone, Debug)]
pub enum WorkflowOutcome {
    /// Host import called `task_suspend` — task stays `'suspended'`; do not
    /// fulfill. Engine re-dispatches when `fence_id` resolves; the new
    /// invocation short-circuits through the fence cache.
    Suspended { fence_id: String },
    /// Workflow returned a value normally — `task_fulfill(state=resolved)`.
    Resolved { value: Vec<u8> },
    /// Workflow returned an error treated as permanent — `task_fulfill(state=rejected)`.
    Permanent { reason: String },
    /// Storage backend signalled retriable error (`StorageError::Serialization`)
    /// — `task_release` and let the engine retry. Mirrors the 503-retriable
    /// classification in the resonate server (CLAUDE.md "Error mapping").
    Transient { reason: String },
}

/// The slice of state that fence helpers need. Built via
/// `FiberState::snapshot_for_fence(&ctx.origin_id)` at the top of each host
/// import; passed into `fences::fence_call_*` which captures it into the
/// `Storage::transact` closure (cheap clone of three owned strings/ints).
#[derive(Clone, Debug)]
pub struct CtxFenceSnapshot {
    pub origin_id: String,
    pub task_id: String,
    pub task_version: i64,
}

impl Ctx {
    pub fn new(module_id: String, storage: Arc<Storage>, pid: String, kv: Arc<KvStore>) -> Self {
        let origin_id = format!("module:{}", module_id);
        Self {
            wasi: WasiCtx::builder().build(),
            table: ResourceTable::new(),
            kv,
            module_id,
            origin_id,
            storage,
            pid,
            cm: Mutex::new(None),
            fiber_states: Mutex::new(HashMap::new()),
            // Start at 1 so 0 stays a sentinel "no fiber bound" rep — useful
            // for the (rare) test paths that construct a workflow resource
            // outside `call_invoke_workflow`.
            next_workflow_rep: AtomicU32::new(1),
        }
    }

    /// Allocate a fresh `Resource<Workflow>` rep and register `state` against
    /// it. The returned rep is unique within this `Ctx`'s lifetime.
    ///
    /// Takes `Arc<FiberState>` so the caller can retain its own handle —
    /// `WorkflowInvocationTask` keeps an `Arc` to read `take_outcome()` after
    /// `call_invoke_workflow` returns.
    pub fn register_fiber(&self, state: Arc<FiberState>) -> u32 {
        let rep = self
            .next_workflow_rep
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let prev = self.fiber_states.lock().unwrap().insert(rep, state);
        debug_assert!(
            prev.is_none(),
            "register_fiber: rep {} already in fiber_states — counter overflowed or mis-seeded",
            rep
        );
        rep
    }

    /// Look up the `FiberState` for a given `Resource<Workflow>` rep. Returns
    /// `None` if the rep is unknown — typically a stub-host code path.
    pub fn fiber_for(&self, rep: u32) -> Option<Arc<FiberState>> {
        self.fiber_states.lock().unwrap().get(&rep).cloned()
    }

    /// Remove the fiber state for a rep. Called when the workflow resource
    /// is dropped (guest finishes) or when `call_invoke_workflow` returns.
    pub fn unregister_fiber(&self, rep: u32) {
        self.fiber_states.lock().unwrap().remove(&rep);
    }
}

impl WasiView for Ctx {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl HasData for Ctx {
    type Data<'a> = &'a mut Self;
}
