//! Property test: N-fiber dispatch correctness.
//!
//! K=20 iterations × N=5 `invoke_workflow_for_test` calls issued via
//! `tokio::spawn` (genuinely concurrent at the test-runner level). Each
//! invocation spawns its own `WorkflowInvocationTask` sibling fiber inside
//! the module's `Store::run_concurrent` body — N fibers cooperatively
//! scheduled by wasmtime's fiber executor.
//!
//! Property: after all N exits, `counter == N` and all tasks resolved.
//! A failure here typically means outcome misattribution, an `in_flight`
//! race, or a fiber-registry collision.

#![cfg(feature = "test-simulator")]

#[path = "cm_common/mod.rs"]
mod common;

use common::*;
use std::sync::Arc;
use std::time::Duration;

const ITERATIONS: usize = 20;
const N_CONCURRENT: usize = 5;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n_fiber_5_concurrent_increments_all_count() {
    for iteration in 0..ITERATIONS {
        let rt = make_test_runtime();
        install_concurrency_fixture(&rt, "m1").await;
        let start = rt.workflow_exit_count();

        // Issue N concurrent invocations via tokio::spawn — genuinely
        // parallel task creation at the test-runner level.
        let mut handles = Vec::with_capacity(N_CONCURRENT);
        for i in 0..N_CONCURRENT {
            let rt = Arc::clone(&rt);
            let task_id = format!("n-fiber-iter-{iteration}-invoke-{i}");
            handles.push(tokio::spawn(async move {
                invoke_workflow_for_test(&rt, "m1", "increment", &task_id).await
            }));
        }
        for h in handles {
            h.await.expect("invoke_workflow_for_test spawn panic");
        }

        drive_to_completion(&rt).await;

        // Each invocation is a top-level workflow producing exactly one
        // workflow_exit. We expect N exits past `start`.
        tokio::time::timeout(
            Duration::from_secs(10),
            rt.wait_for_exits(start, N_CONCURRENT as u64),
        )
        .await
        .unwrap_or_else(|_| {
            let observed = rt.workflow_exit_count();
            panic!(
                "iter {iteration}: timeout — expected {N_CONCURRENT} exits past {start}, observed {observed}"
            )
        });

        let counter = read_kv_counter(&rt, "m1").await;
        assert_eq!(
            counter, N_CONCURRENT as u64,
            "iter {iteration}: {N_CONCURRENT} concurrent increments should yield counter={N_CONCURRENT}, got {counter}"
        );
        assert_all_tasks_resolved(&rt, "m1").await;

        rt.shutdown().await.unwrap();
    }
}
