//! Property test: promise lifecycle.
//!
//! K=20 iterations × N=3 concurrent workflows each creating + externally
//! settling their own promise fence. Verifies each promise transitions
//! exactly once (pending → resolved), no promises stuck pending.
//!
//! Protocol per iteration:
//!   1. Seed N workflows: `create_and_settle` fixture calls `ctx.promise(...)`.
//!   2. `drive_to_completion` → each workflow suspends; N workflow-exits (Suspended).
//!   3. Externally settle each fence promise (`{task_id}.0`).
//!   4. `drive_to_completion` → each workflow resumes, reads cached value, completes;
//!      N more workflow-exits (Fulfilled).
//!   5. Verify: fence promises are `"resolved"`, all tasks resolved.
//!      Total exits past `start` = 2 × N.

#![cfg(feature = "test-simulator")]

#[path = "cm_common/mod.rs"]
mod common;

use base64::Engine as _;
use common::*;
use resonate::cm::Runtime;
use resonate::persistence::PromiseSettleParams;
use std::sync::Arc;
use std::time::Duration;

const ITERATIONS: usize = 20;
const N_PROMISES: usize = 3;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_promises_each_settle_exactly_once() {
    for iteration in 0..ITERATIONS {
        let rt = make_test_runtime();
        install_promise_fixture(&rt, "m1").await;
        let start = rt.workflow_exit_count();

        // Build task IDs — must be unique across iterations.
        let task_ids: Vec<String> = (0..N_PROMISES)
            .map(|i| format!("promise-test-iter{iteration}-{i}"))
            .collect();

        // Step 1: Seed N workflows. Each calls ctx.promise("ext-promise", 60_000).
        for task_id in &task_ids {
            invoke_workflow_for_test(&rt, "m1", "create_and_settle", task_id).await;
        }

        // Step 2: Drive until quiescent — each workflow suspends at ctx.promise.
        // Each suspension counts as one workflow_exit (WorkflowOutcome::Suspended).
        drive_to_completion(&rt).await;

        // Wait for N suspend-exits before settling so we know the fence promises
        // exist in storage (suspend writes the fence promise as 'pending').
        tokio::time::timeout(
            Duration::from_secs(10),
            rt.wait_for_exits(start, N_PROMISES as u64),
        )
        .await
        .unwrap_or_else(|_| {
            let observed = rt.workflow_exit_count();
            panic!(
                "iter {iteration}: timeout waiting for suspend exits — \
                 expected {N_PROMISES} exits past {start}, observed {observed}"
            )
        });

        // Verify all fence promises are 'pending' after suspension.
        for task_id in &task_ids {
            let fence_id = format!("{task_id}.0");
            assert_eq!(
                read_promise_state(&rt, &fence_id).await.as_deref(),
                Some("pending"),
                "iter {iteration}: fence {fence_id} should be pending after first drive"
            );
        }

        // Step 3: Externally settle each fence promise.
        // `promise_settle` triggers `resumption_enqueued` which flips the parent
        // task from 'suspended' → 'pending' and inserts an outgoing_execute row.
        for task_id in &task_ids {
            let fence_id = format!("{task_id}.0");
            settle_fence_promise(&rt, &fence_id, b"settled").await;
        }

        // Step 4: Drive until quiescent — each workflow resumes via the fence
        // cache short-circuit and completes (WorkflowOutcome::Fulfilled).
        drive_to_completion(&rt).await;

        // Wait for N resume+complete exits (total 2N exits past `start`).
        tokio::time::timeout(
            Duration::from_secs(10),
            rt.wait_for_exits(start, (N_PROMISES * 2) as u64),
        )
        .await
        .unwrap_or_else(|_| {
            let observed = rt.workflow_exit_count();
            panic!(
                "iter {iteration}: timeout waiting for resume exits — \
                 expected {} exits past {start}, observed {observed}",
                N_PROMISES * 2
            )
        });

        // Step 5: Assertions.
        // Each fence promise must be 'resolved' (settled by us in step 3).
        for task_id in &task_ids {
            let fence_id = format!("{task_id}.0");
            assert_eq!(
                read_promise_state(&rt, &fence_id).await.as_deref(),
                Some("resolved"),
                "iter {iteration}: fence {fence_id} should be resolved"
            );
        }

        // No tasks should be outstanding (all workflows completed).
        assert_all_tasks_resolved(&rt, "m1").await;

        rt.shutdown().await.unwrap();
    }
}

// ── Private helpers ──────────────────────────────────────────────────────────

/// Settle a fence promise to `"resolved"` with the given value bytes.
///
/// The value is base64-encoded before storage, matching the wire convention
/// that `settle_workflow` and `fence_call_create` use on the host side.
/// `promise_settle` internally calls `resumption_enqueued`, which flips the
/// suspended parent task back to `"pending"` and inserts an `outgoing_execute`
/// row so the simulator can re-dispatch it.
async fn settle_fence_promise(rt: &Arc<Runtime>, fence_id: &str, value: &[u8]) {
    let fence_id_owned = fence_id.to_string();
    let value_b64 = base64::engine::general_purpose::STANDARD.encode(value);
    let now = system_time_ms();
    rt.storage
        .transact(move |db| {
            db.promise_settle(&PromiseSettleParams {
                id: &fence_id_owned,
                state: "resolved",
                value_headers: None,
                value_data: Some(&value_b64),
                settled_at: now,
            })
        })
        .await
        .unwrap_or_else(|e| panic!("settle_fence_promise({fence_id}): promise_settle failed: {e}"));
}

fn system_time_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
