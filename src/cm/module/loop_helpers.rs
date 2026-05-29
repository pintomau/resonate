//! Outcome-handling helpers shared between `module/loop.rs` and
//! `module/workflow_invocation.rs`.
//!
//! `release_task` and `settle_workflow` are called from
//! `WorkflowInvocationTask::run` after a workflow invocation returns. They
//! translate a `WorkflowOutcome` + guest result into the appropriate
//! Resonate storage call (`task_fulfill` / `task_release` / no-op on
//! `Suspended`).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;

use crate::persistence::{Storage, TaskFulfillParams};

/// Fulfill the workflow root task with the encoded value bytes. Mirrors
/// `transport_exec_wasm.rs:460-498`. Uniform base64 encoding — fence cache
/// replay decodes the same way.
pub(crate) async fn settle_workflow(
    storage: &Arc<Storage>,
    task_id: &str,
    version: i64,
    state: &str,
    value_bytes: &[u8],
) {
    debug_assert!(
        state == "resolved" || state == "rejected",
        "settle_workflow: state must be 'resolved' or 'rejected', got {state}"
    );
    let encoded = base64::engine::general_purpose::STANDARD.encode(value_bytes);
    let now = system_time_ms();
    let task_id_owned = task_id.to_string();
    let state_owned = state.to_string();
    let _ = storage
        .transact(move |db| {
            db.task_fulfill(&TaskFulfillParams {
                task_id: &task_id_owned,
                version,
                promise_id: &task_id_owned, // workflow-root task's promise_id == its own id
                state: &state_owned,
                value_headers: None,
                value_data: Some(&encoded),
                settled_at: now,
            })
        })
        .await;
}

/// Release the task back to pending with the configured TTL. Engine will
/// re-emit `outgoing_execute` after `ttl` elapses (or sooner on cleanup).
pub(crate) async fn release_task(storage: &Arc<Storage>, task_id: &str, version: i64, ttl: i64) {
    let now = system_time_ms();
    let task_id_owned = task_id.to_string();
    let _ = storage
        .transact(move |db| db.task_release(&task_id_owned, version, now, ttl))
        .await;
}

pub(crate) fn system_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
