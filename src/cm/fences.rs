// crates/resonate-cm-runtime/src/fences.rs

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::persistence::{
    Storage, StorageResult, TaskFenceCreateParams, TaskFenceResult, TaskFenceSettleParams,
};

/// Create a fenced child promise. Returns `TaskFenceResult` so callers can
/// inspect `fence_ok`: on `false`, the parent task has been displaced
/// (re-acquired by another process) and the caller must return `Transient` /
/// stop progress.
///
/// `child_id` should be allocated by the calling host import via
/// `FIBER.with(|f| f.next_fence_id())` — the positional `{task_id}.{seq}`
/// format the spec mandates (see `fiber::FiberState`).
///
/// `tags` is the full JSON tags string for the child promise. Callers pick the
/// appropriate helper from `lineage`: `remote_child_tags` for `ctx.rpc` /
/// `ctx.promise` / `ctx.publish`, `local_child_tags` for `ctx.run`,
/// `timer_child_tags` for `ctx.sleep`. There is no default — different host
/// imports need different `scope` / `target` / marker tags, and silently
/// defaulting to "local" semantics is the kind of bug that only shows up under
/// crash recovery.
#[allow(clippy::too_many_arguments)]
pub async fn fence_call_create(
    storage: &Arc<Storage>,
    ctx_snap: &crate::cm::ctx::CtxFenceSnapshot,
    child_id: &str,
    child_state: &str,
    param_data: Option<&str>,
    timeout_at_ms: i64,
    address: Option<&str>,
    tags: &str,
) -> StorageResult<TaskFenceResult> {
    let tags = tags.to_string();
    let now = system_time_ms();
    let task_id = ctx_snap.task_id.clone();
    let version = ctx_snap.task_version;
    let child_id = child_id.to_string();
    let child_state = child_state.to_string();
    let param_data = param_data.map(String::from);
    let address = address.map(String::from);

    storage
        .transact(move |db| {
            db.task_fence_create(&TaskFenceCreateParams {
                task_id: &task_id,
                version,
                promise_id: &child_id,
                state: &child_state,
                param_headers: None,
                param_data: param_data.as_deref(),
                tags: &tags,
                timeout_at: timeout_at_ms,
                created_at: now,
                settled_at: None,
                already_timedout: false,
                address: address.as_deref(),
            })
        })
        .await
}

/// Settle a fenced child promise. Returns `TaskFenceResult` so callers can
/// inspect `fence_ok`: on `false`, the parent task has been displaced and the
/// caller must return `Transient` / stop progress.
///
/// Typically called after in-process work completes (e.g. a sibling fiber
/// returned a value for `ctx.run`). For out-of-process children (`ctx.rpc`,
/// `ctx.sleep`), the engine settles the fence via its own `outgoing_execute`
/// callbacks path — `fence_call_settle` is only used when the caller
/// itself needs to drive settlement (e.g. `ctx.run` after the sibling fiber
/// resolves).
pub async fn fence_call_settle(
    storage: &Arc<Storage>,
    ctx_snap: &crate::cm::ctx::CtxFenceSnapshot,
    child_id: &str,
    state: &str,
    value_data: Option<&str>,
) -> StorageResult<TaskFenceResult> {
    let task_id = ctx_snap.task_id.clone();
    let version = ctx_snap.task_version;
    let child_id = child_id.to_string();
    let state = state.to_string();
    let value_data = value_data.map(String::from);
    let now = system_time_ms();

    storage
        .transact(move |db| {
            db.task_fence_settle(&TaskFenceSettleParams {
                task_id: &task_id,
                version,
                promise_id: &child_id,
                state: &state,
                value_headers: None,
                value_data: value_data.as_deref(),
                settled_at: now,
            })
        })
        .await
}

fn system_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
