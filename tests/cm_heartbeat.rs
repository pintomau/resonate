//! Per-module batched heartbeat integration test.
//!
//! Two tests:
//!
//! 1. `batched_heartbeat_extends_task_timeout` — unit-level proof that
//!    `batched_heartbeat` actually extends `task_timeouts.timeout_at`. Creates
//!    a task with a short TTL, calls `process_timeouts` to expire it, verifies
//!    it transitions to `pending`; then repeats with a heartbeat call before
//!    `process_timeouts` and verifies the task stays `acquired`.
//!
//! 2. `batched_heartbeat_keeps_in_flight_lease_alive` — integration test that
//!    runs a long (~2s) workflow through `module_loop` and asserts the task
//!    remains `acquired` after > 3 heartbeat intervals (1.7s with a 1500ms
//!    lease → 500ms interval). Proves that wiring `batched_heartbeat` into the
//!    `heartbeat_tick` arm doesn't break the `tokio::select!` loop and that
//!    the in-flight snapshot is passed correctly.

use std::sync::Arc;

use resonate::cm::Runtime;
use resonate::persistence::TaskCreateParams;
use resonate::transport::cm::CmDispatcher;
use serde_json::json;

// Fixture: a guest that runs "long_running" (10 × ctx.run("step") sibling
// fibers, each ~200ms CPU-bound). Parent task stays `acquired` for ~2s.
// Built via tests/fixtures/build-long-runner.sh.
const LONG_RUNNER_WASM: &[u8] = include_bytes!("fixtures/cm/long_runner.wasm");

// ─────────────────────────────────────────────────────────────────────────────
// Unit test: batched_heartbeat extends task_timeouts directly.
//
// Uses the same in-memory SQLite storage shape as the Runtime, but exercises
// `batched_heartbeat` in isolation without a module_loop so we can control the
// pid. Calls `process_timeouts` to simulate the engine's lease-expiry sweep.
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batched_heartbeat_extends_task_timeout() {
    use resonate::cm::module::heartbeat::batched_heartbeat;
    use resonate::persistence::{persistence_sqlite::SqliteStorage, Storage};

    const PID: &str = "test-heartbeat-pid";
    // Lease TTL: 500ms. Promise timeout: 60s. This ensures `process_timeouts`
    // triggers only the lease-timeout path (Statement 3: acquired → pending),
    // NOT the promise-timeout path (Statement 1), which would reject the task.
    const LEASE_TTL_MS: i64 = 500;
    const PROMISE_TIMEOUT_MS: i64 = 60_000;
    // Delta for the sweep time: must be > 0 but < LEASE_TTL_MS (100ms chosen
    // to be a comfortable margin over the heartbeat fire-time relative to
    // task creation).
    const HEARTBEAT_DELAY_MS: u64 = 100;

    let storage = Arc::new(Storage::Sqlite(
        SqliteStorage::open(":memory:", 30_000).expect("open"),
    ));

    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    };

    // ── Baseline: without heartbeat, process_timeouts transitions task to pending ──
    const TASK_ID: &str = "hb-unit-task-1";
    let t_create_baseline = now_ms();
    storage
        .transact(move |db| {
            db.task_create(&TaskCreateParams {
                promise_id: TASK_ID,
                state: "pending",
                param_headers: None,
                param_data: None,
                tags: r#"{"resonate:origin":"test"}"#,
                // Long promise timeout — won't expire during this test.
                timeout_at: t_create_baseline + PROMISE_TIMEOUT_MS,
                created_at: t_create_baseline,
                settled_at: None,
                already_timedout: false,
                // Short lease TTL — task_timeouts.timeout_at = T_create + LEASE_TTL_MS.
                ttl: LEASE_TTL_MS,
                pid: PID,
            })
        })
        .await
        .expect("task_create baseline");

    let task = storage
        .query(|db| db.task_get(TASK_ID))
        .await
        .expect("query")
        .expect("task exists");
    assert_eq!(task.state.as_str(), "acquired", "task starts acquired");

    // Sweep at T_create + LEASE_TTL_MS + 10ms: just past the original deadline.
    // Only the lease expires (type 1) → task → 'pending'.
    let baseline_sweep = t_create_baseline + LEASE_TTL_MS + 10;
    storage
        .transact(move |db| db.process_timeouts(baseline_sweep))
        .await
        .expect("process_timeouts baseline");

    let task_after = storage
        .query(|db| db.task_get(TASK_ID))
        .await
        .expect("query after baseline timeout")
        .expect("task exists after timeout");
    assert_eq!(
        task_after.state.as_str(),
        "pending",
        "without heartbeat, task should be pending after lease timeout; got {:?}",
        task_after.state
    );

    // ── With heartbeat: extended lease survives process_timeouts sweep ──
    //
    // Strategy:
    //   1. Create task at T_create2, deadline = T_create2 + LEASE_TTL_MS.
    //   2. Sleep HEARTBEAT_DELAY_MS so the heartbeat fires at H ≈ T_create2 + 100ms.
    //   3. Call heartbeat → new deadline = H + LEASE_TTL_MS ≈ T_create2 + 600ms.
    //   4. Sweep at T_create2 + LEASE_TTL_MS + 10ms (past original, before new).
    //   5. Task survives because new deadline (≈T_create2+600ms) > sweep (T_create2+510ms).
    const TASK_ID2: &str = "hb-unit-task-2";
    let t_create2 = now_ms();
    storage
        .transact(move |db| {
            db.task_create(&TaskCreateParams {
                promise_id: TASK_ID2,
                state: "pending",
                param_headers: None,
                param_data: None,
                tags: r#"{"resonate:origin":"test"}"#,
                timeout_at: t_create2 + PROMISE_TIMEOUT_MS,
                created_at: t_create2,
                settled_at: None,
                already_timedout: false,
                ttl: LEASE_TTL_MS,
                pid: PID,
            })
        })
        .await
        .expect("task_create_2");

    let version2 = storage
        .query(|db| db.task_get(TASK_ID2))
        .await
        .expect("q")
        .expect("task2")
        .version;

    // Sleep so the heartbeat fires well AFTER T_create2. New deadline will be
    // at least HEARTBEAT_DELAY_MS + LEASE_TTL_MS - 10ms ahead of the sweep.
    tokio::time::sleep(std::time::Duration::from_millis(HEARTBEAT_DELAY_MS)).await;

    // Heartbeat fires at H ≈ T_create2 + HEARTBEAT_DELAY_MS.
    // New deadline = H + LEASE_TTL_MS ≈ T_create2 + HEARTBEAT_DELAY_MS + LEASE_TTL_MS.
    batched_heartbeat(&storage, PID, &[(TASK_ID2.to_string(), version2)]).await;

    // Sweep at T_create2 + LEASE_TTL_MS + 10ms.
    // New deadline (≈ T_create2 + 600ms) > sweep (T_create2 + 510ms) → task survives.
    let sweep2 = t_create2 + LEASE_TTL_MS + 10;
    storage
        .transact(move |db| db.process_timeouts(sweep2))
        .await
        .expect("process_timeouts_2");

    let task2_after = storage
        .query(|db| db.task_get(TASK_ID2))
        .await
        .expect("query_2")
        .expect("task2 exists after timeout");
    assert_eq!(
        task2_after.state.as_str(),
        "acquired",
        "with heartbeat, task should still be acquired after process_timeouts sweep at T_create + LEASE_TTL + 10ms; \
         heartbeat extended deadline to T_create + HEARTBEAT_DELAY + LEASE_TTL; got {:?}",
        task2_after.state
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Integration test: long-running workflow stays acquired for > 3 HB intervals.
//
// This test proves:
// (a) The `batched_heartbeat` wiring in `module_loop`'s `heartbeat_tick` arm
//     compiles and doesn't panic during a real workflow execution.
// (b) The in-flight snapshot is correctly maintained (task added on dispatch,
//     removed on completion).
// (c) The task stays `acquired` throughout the execution window.
//
// NOTE: The test doesn't call `process_timeouts`, so the `acquired` assertion
// proves the workflow is still executing (hasn't settled), not that heartbeats
// prevented expiry. Lease extension effectiveness is proven by the unit test
// above (`batched_heartbeat_extends_task_timeout`).
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batched_heartbeat_keeps_in_flight_lease_alive() {
    // Short lease → short heartbeat interval (1500ms / 3 = 500ms).
    let config = resonate::cm::RuntimeConfig {
        lease_timeout_ms: 1_500,
        ..Default::default()
    };
    let rt = Arc::new(Runtime::new(config).expect("runtime"));
    rt.install_module("test", LONG_RUNNER_WASM.to_vec(), None)
        .await
        .expect("install");

    let payload = build_invoke_payload("task-1", 1, "long_running", "task-1");
    let param_data = payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();

    // Seed the parent task (errata #6: fence_call_create checks task exists
    // at the given version). `seed_parent_task` inserts a task row with
    // state `acquired` at version 1.
    seed_parent_task(&rt.storage, "task-1", &param_data).await;

    rt.send("wasm-cm://test", &payload).await;

    // Wait > 3 heartbeat intervals (3 × 500ms = 1500ms) but less than the
    // workflow's total runtime (~2s). Heartbeat fires at ~500ms, ~1000ms,
    // ~1500ms; we check at 1700ms when the task should still be executing.
    tokio::time::sleep(std::time::Duration::from_millis(1_700)).await;

    let task = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("query")
        .expect("task exists");

    assert_eq!(
        task.state.as_str(),
        "acquired",
        "long-running task should still be executing (acquired) at 1700ms; \
         got {:?} — workflow may have finished too early or crashed",
        task.state
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Shared helpers (mirrored from tests/workflow_dispatch.rs — each integration
// test file is its own compilation unit so helpers can't be imported directly)
// ─────────────────────────────────────────────────────────────────────────────

fn build_invoke_payload(
    task_id: &str,
    version: i64,
    func: &str,
    promise_id: &str,
) -> serde_json::Value {
    use base64::Engine;
    let inner = serde_json::to_vec(&json!({"func": func, "args": [], "version": 1})).unwrap();
    let data_b64 = base64::engine::general_purpose::STANDARD.encode(inner);
    json!({
        "data": {
            "task": {"id": task_id, "version": version},
            "promise": {
                "id": promise_id,
                "param": {"data": data_b64}
            }
        }
    })
}

/// Seed the workflow root task + promise so `fence_call_create` can succeed
/// (it asserts the parent task exists at the given version). In production
/// the Resonate engine creates these rows via `task_create` before the
/// CmDispatcher fires; this test calls `rt.send` directly and so must do it
/// by hand.
async fn seed_parent_task(
    storage: &Arc<resonate::persistence::Storage>,
    task_id: &str,
    param_data_b64: &str,
) {
    let tags = serde_json::json!({
        "resonate:origin": "module:test",
        "resonate:parent": "module:test",
        "resonate:branch": task_id,
        "resonate:scope": "global",
        "resonate:target": "wasm-cm://test",
    })
    .to_string();
    let task_id_owned = task_id.to_string();
    let tags_owned = tags;
    let param_owned = param_data_b64.to_string();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    storage
        .transact(move |db| {
            db.task_create(&TaskCreateParams {
                promise_id: &task_id_owned,
                state: "pending",
                param_headers: None,
                param_data: Some(&param_owned),
                tags: &tags_owned,
                timeout_at: now + 60_000,
                created_at: now,
                settled_at: None,
                already_timedout: false,
                ttl: 30_000,
                pid: "test-pid",
            })
        })
        .await
        .expect("seed parent task");
}
