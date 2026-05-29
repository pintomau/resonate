//! `RuntimeHooks` feature-gated test API for concurrent tests.

#![cfg(feature = "test-simulator")]

use resonate::cm::{Runtime, RuntimeConfig};
use std::sync::Arc;
use std::time::Duration;

fn make_runtime() -> Arc<Runtime> {
    let config = RuntimeConfig {
        kv_db_path: ":memory:".to_string(),
        ..Default::default()
    };
    Arc::new(Runtime::new(config).unwrap())
}

#[tokio::test]
async fn counter_starts_at_zero() {
    let rt = make_runtime();
    assert_eq!(rt.workflow_exit_count(), 0);
}

#[tokio::test]
async fn notify_exit_increments_counter() {
    let rt = make_runtime();
    let start = rt.workflow_exit_count();
    rt.hooks_for_test().notify_exit();
    assert_eq!(rt.workflow_exit_count(), start + 1);
    rt.hooks_for_test().notify_exit();
    rt.hooks_for_test().notify_exit();
    assert_eq!(rt.workflow_exit_count(), start + 3);
}

#[tokio::test]
async fn wait_for_exits_returns_when_target_reached() {
    let rt = make_runtime();
    let start = rt.workflow_exit_count();

    let rt_clone = rt.clone();
    let trigger = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        rt_clone.hooks_for_test().notify_exit();
        rt_clone.hooks_for_test().notify_exit();
    });

    rt.wait_for_exits(start, 2).await;
    assert!(rt.workflow_exit_count() >= start + 2);

    trigger.await.unwrap();
}
