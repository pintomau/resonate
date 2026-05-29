//! Property test: reactor + workflow interleaving.
//!
//! K=20 iterations × N=3 signals on topic `"increment"` (each spawns a
//! detached increment workflow via `c.detached`) plus 1 concurrent `read`
//! workflow invocation. Reactor and workflow fibers interleave inside the
//! module's `Store::run_concurrent` body.
//!
//! Property: `counter == N`, `read` completes, all tasks resolved.

#![cfg(feature = "test-simulator")]

#[path = "cm_common/mod.rs"]
mod common;

use common::*;
use std::time::Duration;

const ITERATIONS: usize = 20;
const N_SIGNALS: usize = 3;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reactor_signals_plus_workflow_consistent() {
    for iteration in 0..ITERATIONS {
        let rt = make_test_runtime();
        install_concurrency_fixture(&rt, "m1").await;
        let start = rt.workflow_exit_count();

        // Send N signals — reactor spawns N detached increment workflows.
        for _ in 0..N_SIGNALS {
            rt.send_signal("m1", "increment".into(), b"".to_vec())
                .await
                .unwrap();
        }

        // Concurrently invoke a `read` workflow.
        let read_task_id = format!("reactor-test-iter-{iteration}-read");
        invoke_workflow_for_test(&rt, "m1", "read", &read_task_id).await;

        drive_to_completion(&rt).await;

        // N reactor-spawned increments + 1 read workflow = N + 1 top-level exits.
        tokio::time::timeout(
            Duration::from_secs(10),
            rt.wait_for_exits(start, (N_SIGNALS + 1) as u64),
        )
        .await
        .unwrap_or_else(|_| {
            let observed = rt.workflow_exit_count();
            panic!(
                "iter {iteration}: timeout — expected {} exits past {start}, observed {observed}",
                N_SIGNALS + 1
            )
        });

        let counter = read_kv_counter(&rt, "m1").await;
        assert_eq!(
            counter, N_SIGNALS as u64,
            "iter {iteration}: {N_SIGNALS} reactor-spawned increments should yield counter={N_SIGNALS}, got {counter}"
        );
        assert_all_tasks_resolved(&rt, "m1").await;

        rt.shutdown().await.unwrap();
    }
}
