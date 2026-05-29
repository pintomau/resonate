//! Host-initiated `get_state` reads of live in-guest state.

#![cfg(feature = "test-simulator")]

#[path = "cm_common/mod.rs"]
mod common;
use common::*;

fn decode_u64(v: Option<Vec<u8>>) -> u64 {
    let b = v.expect("get_state returned None for counter");
    assert_eq!(b.len(), 8, "counter must be 8 LE bytes, got {}", b.len());
    u64::from_le_bytes(b.try_into().unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_state_reads_live_in_memory_counter() {
    let rt = make_test_runtime();
    install_concurrency_fixture(&rt, "m").await;

    // Fresh module: counter hydrates to 0.
    let v = rt.get_state("m", "counter").await.expect("get_state");
    assert_eq!(decode_u64(v), 0);

    // Run 3 increments through the engine (each seeds a task + drives to quiescence).
    for i in 0..3 {
        invoke_workflow_for_test(&rt, "m", "increment", &format!("inc-{i}")).await;
        drive_to_completion(&rt).await;
    }

    // get_state reflects the live in-memory counter.
    let v = rt.get_state("m", "counter").await.expect("get_state");
    assert_eq!(decode_u64(v), 3);

    // Unknown key → None.
    let none = rt
        .get_state("m", "does-not-exist")
        .await
        .expect("get_state");
    assert!(none.is_none(), "unknown key must return None, got {none:?}");

    // Unknown module → error.
    assert!(
        rt.get_state("nope", "counter").await.is_err(),
        "unknown module must return Err"
    );
}
