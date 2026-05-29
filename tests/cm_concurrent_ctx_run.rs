//! Property test: `ctx.run` siblings.
//!
//! K=20 iterations of the `parent_siblings` workflow, which spawns 5
//! sequential `ctx.run` children each incrementing the KV counter. The
//! children run sequentially within one workflow invocation (siblings of
//! the same parent share a `.await` chain inside the parent's body), so
//! exactly one `workflow_exit` fires per iteration.
//!
//! Property: after `parent_siblings` completes, `counter == 5` and all
//! tasks are in a terminal state (`fulfilled` or `halted`).

#![cfg(feature = "test-simulator")]

#[path = "cm_common/mod.rs"]
mod common;

use common::*;
use std::time::Duration;

const ITERATIONS: usize = 20;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctx_run_5_siblings_increment_correctly() {
    for iteration in 0..ITERATIONS {
        let rt = make_test_runtime();
        install_concurrency_fixture(&rt, "m1").await;
        let start = rt.workflow_exit_count();

        // Issue parent_siblings; it internally spawns 5 sequential ctx.run children.
        let task_id = format!("ctx-run-test-iter-{iteration}");
        invoke_workflow_for_test(&rt, "m1", "parent_siblings", &task_id).await;

        drive_to_completion(&rt).await;

        // parent_siblings = 1 top-level workflow invocation; its 5 ctx.run
        // children are siblings WITHIN that invocation, not separate top-level
        // workflow invocations. So we wait for exactly 1 workflow_exit
        // (the parent_siblings task completing).
        tokio::time::timeout(Duration::from_secs(5), rt.wait_for_exits(start, 1))
            .await
            .unwrap_or_else(|_| {
                panic!("iter {iteration}: timeout waiting for parent_siblings exit")
            });

        let counter = read_kv_counter(&rt, "m1").await;
        assert_eq!(
            counter, 5,
            "iter {iteration}: 5 ctx.run siblings should yield counter=5, got {counter}"
        );
        assert_all_tasks_resolved(&rt, "m1").await;

        rt.shutdown().await.unwrap();
    }
}
