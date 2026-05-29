//! Workflow dispatch helpers for the property tests.
//!
//! These helpers insert a task+promise into Resonate storage (mimicking what
//! the real Resonate engine does before dispatching a `wasm-cm://` task) and
//! then drive the test simulator until the engine quiesces.
//!
//! ## How task dispatch works through the simulator
//!
//! The test simulator (`test_simulator::engine_tick`) reads from the
//! `outgoing_execute` table. That table is populated via one of:
//!
//! 1. `promise_create` with `address` set (direct path — the promise itself
//!    carries the dispatch address).
//! 2. `task_create` → creates the task in `'acquired'` state (version 1) →
//!    then `task_release(task_id, 1, now, ttl)` transitions it to `'pending'`
//!    and inserts an `outgoing_execute` row whose address comes from
//!    `json_extract(tags, '$.resonate:target')` (a SQLite GENERATED column).
//!
//! We use path 2 here because we want to supply both the lineage tags AND the
//! parameter data, matching the pattern the real Resonate engine uses via
//! `task.create` + `task.release` in the server API.

use resonate::cm::test_simulator::drive_until_quiescent;
use resonate::cm::Runtime;
use resonate::persistence::{TaskCreateParams, TaskReleaseResult};
use serde_json::json;
use std::sync::Arc;

/// Seed one named workflow task into Resonate storage so the test simulator
/// can dispatch it, then return the promise-ID.
///
/// Steps:
/// 1. Encode the workflow name as `base64({"func": name, "args": [], "version": 1})`.
/// 2. Call `task_create` — SQLite creates the task in `'acquired'` state
///    (version 1) and the promise with all lineage tags.
/// 3. Call `task_release(task_id, 1, ...)` — transitions the task to
///    `'pending'` and inserts an `outgoing_execute` row using
///    `promises.target` (= `json_extract(tags, '$.resonate:target')` =
///    `"wasm-cm://{module_id}"`).
///
/// Returns the `task_id` (= promise-ID) so callers can query it later.
///
/// # Panics
///
/// Panics if any storage operation fails (e.g., duplicate `task_id` — use
/// unique IDs per invocation).
pub async fn invoke_workflow_for_test(
    rt: &Arc<Runtime>,
    module_id: &str,
    workflow_name: &str,
    task_id: &str,
) -> String {
    let param_data = build_param_data(workflow_name);
    seed_task_in_storage(&rt.storage, module_id, task_id, &param_data).await;
    task_id.to_string()
}

/// Seed one named workflow task with custom input bytes into Resonate storage
/// so the test simulator can dispatch it, then return the promise-ID.
///
/// Like [`invoke_workflow_for_test`] but encodes `extra_args` as the JSON
/// array in the param envelope's `args` field. This lets the guest fixture
/// receive structured input (e.g. a seed value for promise lifecycle tests).
///
/// `extra_args` should be a JSON-serialisable `serde_json::Value` that is
/// an array, e.g. `json!([42u32])`. Pass `json!([])` for no args.
pub async fn invoke_workflow_for_test_with_args(
    rt: &Arc<Runtime>,
    module_id: &str,
    workflow_name: &str,
    task_id: &str,
    extra_args: serde_json::Value,
) -> String {
    let param_data = build_param_data_with_args(workflow_name, extra_args);
    seed_task_in_storage(&rt.storage, module_id, task_id, &param_data).await;
    task_id.to_string()
}

/// Drive the test simulator until the engine quiesces (3 consecutive empty
/// ticks), with a budget of 1 000 iterations. This is the same discipline as
/// `drive_until_quiescent` in `test_simulator.rs`.
///
/// # Panics
///
/// Panics if the budget is exhausted (likely indicates a stuck workflow).
pub async fn drive_to_completion(rt: &Arc<Runtime>) {
    drive_until_quiescent(&rt.storage, rt.as_ref(), 1_000)
        .await
        .expect("drive_to_completion: simulator budget exhausted — possible stuck workflow");
}

// ── Private helpers ──────────────────────────────────────────────────────────

/// Encode a workflow name with custom `args` as
/// `base64({"func": name, "args": <args>, "version": 1})`.
fn build_param_data_with_args(workflow_name: &str, args: serde_json::Value) -> String {
    use base64::Engine as _;
    let inner =
        serde_json::to_vec(&serde_json::json!({"func": workflow_name, "args": args, "version": 1}))
            .unwrap();
    base64::engine::general_purpose::STANDARD.encode(inner)
}

/// Encode a workflow name as `base64({"func": name, "args": [], "version": 1})`.
/// This is the wire format that `parse_handler_request` decodes on the host
/// side (see `src/module/handler.rs` + `workflow_dispatch.rs` for the
/// authoritative reference).
fn build_param_data(workflow_name: &str) -> String {
    use base64::Engine as _;
    let inner =
        serde_json::to_vec(&json!({"func": workflow_name, "args": [], "version": 1})).unwrap();
    base64::engine::general_purpose::STANDARD.encode(inner)
}

/// Insert a task + promise via `task_create` then `task_release` so the
/// simulator's `take_outgoing` will dispatch it.
///
/// `task_create` (SQLite implementation) always creates the task in
/// `'acquired'` state (version 1), ignoring the `state` field in the params.
/// `task_release` then:
///   - transitions `'acquired'` → `'pending'`
///   - inserts an `outgoing_execute` row with `address =
///     json_extract(tags, '$.resonate:target')` = `"wasm-cm://{module_id}"`
///
/// The `acquire` version number used in `task_release` is retrieved by calling
/// `task_acquire` first so we get the exact version the row was created with.
/// In practice `task_create` always uses version 1 for SQLite, but this is
/// defensive.
async fn seed_task_in_storage(
    storage: &Arc<resonate::persistence::Storage>,
    module_id: &str,
    task_id: &str,
    param_data_b64: &str,
) {
    let tags = json!({
        "resonate:origin": format!("module:{module_id}"),
        "resonate:parent": format!("module:{module_id}"),
        "resonate:branch": task_id,
        "resonate:scope": "global",
        "resonate:target": format!("wasm-cm://{module_id}"),
    })
    .to_string();

    let task_id_owned = task_id.to_string();
    let tags_owned = tags;
    let param_owned = param_data_b64.to_string();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    // Step 1: task_create — creates task in 'acquired' state, version 1.
    let create_result = storage
        .transact(move |db| {
            db.task_create(&TaskCreateParams {
                promise_id: &task_id_owned,
                state: "pending", // SQLite ignores this; always creates 'acquired'
                param_headers: None,
                param_data: Some(&param_owned),
                tags: &tags_owned,
                timeout_at: now + 60_000,
                created_at: now,
                settled_at: None,
                already_timedout: false,
                ttl: 30_000,
                pid: "test-sim",
            })
        })
        .await
        .expect("invoke_workflow_for_test: task_create failed — duplicate task ID?");

    assert!(
        create_result.task_created,
        "invoke_workflow_for_test: task_create returned task_created=false for task_id={task_id}. \
         Is this task_id being reused across test invocations?"
    );

    // The task version after creation — always 1 for SQLite task_create.
    let task_version = create_result
        .task_version
        .expect("task_create must return a version for a newly-created task");

    // Step 2: task_release — transitions 'acquired' → 'pending' and inserts
    // into outgoing_execute with address = resonate:target from tags.
    let task_id_release = task_id.to_string();
    let release_result: TaskReleaseResult = storage
        .transact(move |db| db.task_release(&task_id_release, task_version, now, 30_000))
        .await
        .expect("invoke_workflow_for_test: task_release failed");

    assert!(
        release_result.task_released,
        "invoke_workflow_for_test: task_release did not release the task — \
         task may already be in a non-acquired state. task_id={task_id}, version={task_version}"
    );
}
