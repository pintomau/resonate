//! Property assertion helpers for the concurrent tests.
//!
//! Two assertions:
//! - `read_kv_counter(rt, module_id)` — reads `kv["counter"]` as a u64 LE
//!   value. The `concurrency_tests` fixture stores the counter as 8 LE bytes.
//! - `assert_all_tasks_resolved(rt, module_id)` — verifies that no task
//!   belonging to `module_id` is in a non-terminal state. Terminal task states
//!   are `"fulfilled"` (success) and `"halted"` (terminal failure). Task states
//!   `"pending"`, `"acquired"`, and `"suspended"` indicate outstanding work.
//!   (Note: `"rejected"` is a *promise* state, not a task state.)

use resonate::cm::Runtime;
use std::sync::Arc;

/// Read the current state of a promise by ID.
///
/// Returns the state string (`"pending"`, `"resolved"`, `"rejected"`) or
/// `None` if the promise does not exist in storage.
///
/// Used in promise lifecycle tests to verify that fence promises transition
/// from `"pending"` to `"resolved"` after external settlement.
pub async fn read_promise_state(rt: &Arc<Runtime>, promise_id: &str) -> Option<String> {
    let pid = promise_id.to_string();
    rt.storage
        .query(move |db| db.promise_get(&pid))
        .await
        .unwrap_or_else(|e| {
            panic!("read_promise_state: promise_get({promise_id}) failed: {e}");
        })
        .map(|p| p.state.to_string())
}

/// Read `kv["counter"]` for the given module as a `u64` (little-endian bytes).
///
/// Returns `0` if the key does not exist yet (i.e., no `increment` workflow
/// has completed). Panics if the KV store returns an error or if the stored
/// bytes are not exactly 8 bytes long.
pub async fn read_kv_counter(rt: &Arc<Runtime>, module_id: &str) -> u64 {
    match rt
        .kv
        .get(module_id, "counter")
        .await
        .unwrap_or_else(|e| panic!("read_kv_counter: kv.get failed: {e}"))
    {
        None => 0,
        Some(bytes) => {
            assert_eq!(
                bytes.len(),
                8,
                "read_kv_counter: expected 8 LE bytes for counter; got {} bytes",
                bytes.len()
            );
            u64::from_le_bytes(bytes.try_into().unwrap())
        }
    }
}

/// Assert that all tasks associated with `module_id` are in terminal states.
///
/// Queries `promise_search` for promises with `resonate:origin = module:{id}`,
/// then looks up each task by promise-ID. Tasks in `"fulfilled"` (success) or
/// `"halted"` (terminal failure) state are considered resolved. Tasks in any
/// other non-absent state cause the assertion to fail.
///
/// Note: it is normal for some promise IDs (lineage root, fence rows) to have
/// no corresponding task row — those are simply skipped.
///
/// # Panics
///
/// Panics if any task is in a non-terminal state, printing the full list of
/// outstanding tasks.
pub async fn assert_all_tasks_resolved(rt: &Arc<Runtime>, module_id: &str) {
    let origin_tag = format!(r#"{{"resonate:origin":"module:{module_id}"}}"#);
    let origin_tag_cloned = origin_tag.clone();

    let promises = rt
        .storage
        .query(move |db| db.promise_search(None, Some(&origin_tag_cloned), None, 256))
        .await
        .unwrap_or_else(|e| {
            panic!("assert_all_tasks_resolved: promise_search failed: {e}");
        });

    let mut outstanding: Vec<(String, String)> = Vec::new();

    for p in &promises {
        let promise_id = p.id.clone();
        let task = rt
            .storage
            .query({
                let pid = promise_id.clone();
                move |db| db.task_get(&pid)
            })
            .await
            .unwrap_or_else(|e| {
                panic!("assert_all_tasks_resolved: task_get({promise_id}) failed: {e}");
            });

        if let Some(t) = task {
            let state = t.state.as_str();
            // Terminal task states are "fulfilled" (success) and "halted" (terminal failure).
            // "rejected" is a PROMISE state, not a task state — never appears in the tasks table.
            if state != "fulfilled" && state != "halted" {
                outstanding.push((promise_id, state.to_string()));
            }
        }
    }

    assert!(
        outstanding.is_empty(),
        "assert_all_tasks_resolved: {module_id} has {} outstanding task(s): {outstanding:?}",
        outstanding.len()
    );
}
