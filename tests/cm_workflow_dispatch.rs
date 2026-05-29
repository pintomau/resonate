//! Workflow dispatch integration tests — structural invariants per host
//! import (which promises exist, with what tags, in what state).
//!
//! Asserts:
//!   - Exactly ONE task exists with resonate:origin = "module:test" (the parent)
//!     excluding the lineage-root promise "module:test" itself.
//!   - A fence promise "task-1.0" exists with state "resolved".
//!
//! If ctx.run incorrectly creates a Resonate task, the first assertion fails.
//! If fence_call_create / fence_call_settle don't fire, the second assertion fails.

use resonate::cm::Runtime;
use resonate::persistence::{PromiseCreateParams, TaskCreateParams};
use resonate::transport::cm::CmDispatcher;
use serde_json::json;
use std::sync::Arc;

// Fixture: a guest that exports `parent_calls_run`, which internally calls
// ctx.run("child", []). Built via tests/fixtures/parent_run/.
const PARENT_RUN_WASM: &[u8] = include_bytes!("fixtures/cm/parent_run.wasm");

// Fixture: a guest that exports `parent_calls_rpc`, which internally calls
// ctx.rpc("child", [], None). Built via tests/fixtures/parent_rpc/.
const PARENT_RPC_WASM: &[u8] = include_bytes!("fixtures/cm/parent_rpc.wasm");

// Fixture: a guest that exports `spawner` (calls ctx.detached("child", []))
// and `child`. Built via tests/fixtures/build-detached.sh.
const DETACHED_WASM: &[u8] = include_bytes!("fixtures/cm/detached.wasm");

// Fixture: a guest that exports `sleeper` (calls ctx.sleep(100).await).
// Built via tests/fixtures/build-sleeper.sh.
const SLEEPER_WASM: &[u8] = include_bytes!("fixtures/cm/sleeper.wasm");

// Fixture: a guest that exports `publish_workflow` (calls ctx.publish) and
// `promise_workflow` (calls ctx.promise). Also has a reactor that calls
// reactor.publish. Built via tests/fixtures/build-publisher.sh.
const PUBLISHER_WASM: &[u8] = include_bytes!("fixtures/cm/publisher.wasm");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctx_run_does_not_create_resonate_task() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", PARENT_RUN_WASM.to_vec(), None)
        .await
        .expect("install");

    // Manually seed the parent task + promise. In production, the Resonate
    // engine creates these via `task_create` before dispatching; this test
    // bypasses the engine by calling `rt.send` directly, so we must set the
    // storage state up by hand.
    let payload = build_invoke_payload("task-1", 1, "parent_calls_run", "task-1");
    let param_data = payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();
    seed_parent_task(&rt.storage, "task-1", &param_data).await;

    rt.send("wasm-cm://test", &payload).await;

    // Wait for the workflow to complete.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Query: only ONE task should exist (the parent). ctx.run did NOT spawn
    // a separate Resonate task — it spawned a sibling fiber.
    let promises = rt
        .storage
        .query(|db| {
            db.promise_search(
                None,
                Some(r#"{"resonate:origin":"module:test"}"#),
                None,
                100,
            )
        })
        .await
        .expect("query");

    let parent_count = promises
        .iter()
        .filter(|p| p.id != "module:test") // exclude the lineage root
        .filter(|p| {
            // Tasks have promise IDs that match "task-*" without dots (fences are
            // "task-N.M"). Equivalent: the parent task promise has id == promise-1
            // for this test; but a more general filter is "anything not a fence".
            // We simply count promises that aren't the lineage root and aren't
            // fences (no '.' in the id with a task- prefix).
            !p.id.contains('.')
        })
        .count();

    assert_eq!(
        parent_count, 1,
        "ctx.run should not create a Resonate task; found {} non-fence promises (besides lineage root). All: {:?}",
        parent_count,
        promises.iter().map(|p| p.id.clone()).collect::<Vec<_>>()
    );

    // A fence row should exist for the ctx.run call: id == "task-1.0".
    let fence = rt
        .storage
        .query(|db| db.promise_get("task-1.0"))
        .await
        .expect("query");
    assert!(
        fence.is_some(),
        "ctx.run should have created a fence promise task-1.0"
    );
    assert_eq!(
        fence.unwrap().state.to_string(),
        "resolved",
        "fence should be settled"
    );
}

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
    // Silence unused-import warning if PromiseCreateParams ever becomes
    // unused — it's imported for diagnostic completeness.
    let _ = std::marker::PhantomData::<PromiseCreateParams<'_>>;
}

/// Task 10: ctx.detached — auto-acquire workaround.
///
/// The `spawner` workflow calls `c.detached("child", &[])`. The host's
/// `workflow.detached` import pre-generates a task id, then spawns a background
/// tokio task that calls `task_create + task_release` (the auto-acquire
/// workaround). The spawner continues immediately, returning `b"spawned"`.
///
/// Load-bearing assertions:
/// 1. Exactly one child task exists with `resonate:parent = "module:test"`.
/// 2. That child task is in `'pending'` state (released back from auto-acquired).
/// 3. Its tags include all `workflow_root_tags` fields.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctx_detached_creates_pending_task_with_workflow_root_tags() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", DETACHED_WASM.to_vec(), None)
        .await
        .expect("install");

    let payload = build_invoke_payload("task-1", 1, "spawner", "task-1");
    rt.send("wasm-cm://test", &payload).await;

    // Give the module loop time to compile + start + process the handler,
    // and the background tokio::spawn time to complete task_create + task_release.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    // Search for all promises with origin = "module:test".
    let promises = rt
        .storage
        .query(|db| {
            db.promise_search(
                None,
                Some(r#"{"resonate:origin":"module:test"}"#),
                None,
                100,
            )
        })
        .await
        .expect("query");

    // Collect child tasks: origin=module:test, parent=module:test, id != "module:test".
    // These are workflow-root tasks spawned by ctx.detached.
    let detached: Vec<_> = promises
        .iter()
        .filter(|p| {
            p.id != "module:test"
                && p.tags.get("resonate:parent").map(String::as_str) == Some("module:test")
        })
        .collect();

    assert_eq!(
        detached.len(),
        1,
        "expected exactly one detached child task; got {}. All: {:?}",
        detached.len(),
        promises
            .iter()
            .map(|p| (p.id.clone(), p.tags.clone()))
            .collect::<Vec<_>>()
    );

    let child = &detached[0];

    // Verify workflow_root_tags fields.
    assert_eq!(
        child.tags.get("resonate:origin").map(String::as_str),
        Some("module:test"),
        "origin tag"
    );
    assert_eq!(
        child.tags.get("resonate:parent").map(String::as_str),
        Some("module:test"),
        "parent tag"
    );
    assert_eq!(
        child.tags.get("resonate:branch").map(String::as_str),
        Some(child.id.as_str()),
        "branch tag should equal task id"
    );
    assert_eq!(
        child.tags.get("resonate:scope").map(String::as_str),
        Some("global"),
        "scope tag"
    );
    assert_eq!(
        child.tags.get("resonate:target").map(String::as_str),
        Some("wasm-cm://test"),
        "target tag"
    );

    // Extract the child id to an owned string before dropping `promises`.
    let child_id = child.id.clone();

    // The task itself must be in 'pending' state (auto-acquire workaround worked).
    let task = rt
        .storage
        .query(move |db| db.task_get(&child_id))
        .await
        .expect("query")
        .expect("child task must exist in tasks table");
    assert_eq!(
        task.state.as_str(),
        "pending",
        "child task must be 'pending' after task_release (auto-acquire workaround), got {:?}",
        task.state
    );
}

/// Task 9: ctx.rpc terminate-and-replay.
///
/// The workflow calls `c.rpc("child", &[], None)`. The host's `workflow.rpc`
/// import allocates fence id `task-1.0`, creates a fenced child promise with
/// `resonate:parent = "task-1"`, calls `task_suspend("task-1", ..., ["task-1.0"])`,
/// and returns Err. `module_loop` reads `ctx.outcome = Suspended` and does
/// NOT call `task_fulfill` — the task stays in `'suspended'` state.
///
/// Load-bearing: the parent must end in `'suspended'`. If `module_loop`
/// inadvertently calls `task_fulfill` (e.g., because `ctx.outcome` is unset),
/// the parent transitions to `'fulfilled'` and the terminate-and-replay
/// contract is broken — the engine would never re-dispatch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctx_rpc_creates_child_task_and_suspends_parent() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", PARENT_RPC_WASM.to_vec(), None)
        .await
        .expect("install");

    let payload = build_invoke_payload("task-1", 1, "parent_calls_rpc", "task-1");
    let param_data = payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();
    // Seed the parent task so `fence_call_create` can assert it exists at
    // version 1. In production the engine creates these rows via `task_create`
    // before dispatching; this test calls `rt.send` directly.
    seed_parent_task(&rt.storage, "task-1", &param_data).await;

    rt.send("wasm-cm://test", &payload).await;

    // Give the parent time to issue the rpc and suspend.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // After the rpc, a child task should exist with origin = "module:test"
    // and parent = "task-1".
    let promises = rt
        .storage
        .query(|db| {
            db.promise_search(
                None,
                Some(r#"{"resonate:origin":"module:test"}"#),
                None,
                100,
            )
        })
        .await
        .expect("query");
    assert!(
        promises
            .iter()
            .any(|p| { p.tags.get("resonate:parent").map(String::as_str) == Some("task-1") }),
        "expected a child task with parent=task-1; got {:?}",
        promises
            .iter()
            .map(|p| (p.id.clone(), p.tags.clone()))
            .collect::<Vec<_>>()
    );

    // Load-bearing: the parent task must be in 'suspended' state.
    // Terminate-and-replay correctness depends on this — `module_loop`
    // calling `task_fulfill` here would mean the workflow appears to have
    // completed without actually awaiting the rpc. The engine relies on the
    // 'suspended' state + callbacks to re-dispatch when the child resolves.
    let parent = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("q")
        .expect("parent task exists");
    assert_eq!(
        parent.state.as_str(),
        "suspended",
        "parent task must be 'suspended' (terminate-and-replay), got {:?}",
        parent.state
    );
}

/// Task 11: ctx.sleep — terminate-and-replay with timer-tagged fence.
///
/// The `sleeper` workflow calls `c.sleep(100).await`. The host's `workflow.sleep`
/// import allocates fence id `task-1.0`, creates a timer-tagged fenced promise
/// (`resonate:timer = "true"` so the engine's timeout processor will flip it to
/// `"resolved"` after 100ms), calls `task_suspend("task-1", ..., ["task-1.0"])`,
/// and returns `Err("__resonate_suspended__:task-1.0")`. `module_loop` reads
/// `ctx.outcome = Suspended` and does NOT call `task_fulfill`.
///
/// Load-bearing: the fence promise must have `resonate:timer = "true"` in its
/// tags (the engine uses this to route it through the timeout processor, not the
/// task-execute path). The parent must end in `'suspended'` state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctx_sleep_creates_timer_tagged_promise() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", SLEEPER_WASM.to_vec(), None)
        .await
        .expect("install");

    let payload = build_invoke_payload("task-1", 1, "sleeper", "task-1");
    let param_data = payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();
    seed_parent_task(&rt.storage, "task-1", &param_data).await;

    rt.send("wasm-cm://test", &payload).await;

    // Give the workflow time to call sleep and suspend.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // The fence promise for the sleep call must exist with id "task-1.0".
    let fence = rt
        .storage
        .query(|db| db.promise_get("task-1.0"))
        .await
        .expect("query")
        .expect("sleep fence promise must exist");

    // Load-bearing: timer tag must be "true" so the engine's timeout
    // processor resolves it (not the task-execute path).
    assert_eq!(
        fence.tags.get("resonate:timer").map(String::as_str),
        Some("true"),
        "sleep fence must have resonate:timer=true tag; got tags: {:?}",
        fence.tags
    );

    // The fence must be pending (not yet timed out — 100ms timer but we
    // asserted after 500ms... wait, 500ms > 100ms. The fence is pending
    // because the engine's timeout processor is not running in this test
    // — we're only verifying the fence was created correctly, not that it
    // fires. The in-memory SQLite engine doesn't run background processors
    // in tests).
    assert_eq!(
        fence.state.to_string(),
        "pending",
        "sleep fence must be pending (timer fires only when engine processes timeouts)"
    );

    // Load-bearing: parent must be in 'suspended' state.
    let parent = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("query")
        .expect("parent task must exist");
    assert_eq!(
        parent.state.as_str(),
        "suspended",
        "parent must be 'suspended' after ctx.sleep (terminate-and-replay), got {:?}",
        parent.state
    );
}

/// Task 11: ctx.promise — terminate-and-replay, pending unaddressed fence.
///
/// The `promise_workflow` calls `c.promise("my-promise", 60000).await`. The
/// host's `workflow.promise` import allocates fence id `task-1.0`, creates a
/// pending promise with `address = None` (external resolver settles it via
/// Resonate's `promise_resolve` API), calls `task_suspend`, and returns the
/// suspend sentinel.
///
/// Load-bearing: the fence must have `state = "pending"` and NO `resonate:target`
/// pointing at a remote transport address that would auto-dispatch it. The
/// `resonate:target` tag IS present (used for routing callbacks when resolved),
/// but the promise `address` field must be NULL in storage. Parent must be
/// `'suspended'`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctx_promise_creates_pending_unaddressed_fence() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", PUBLISHER_WASM.to_vec(), None)
        .await
        .expect("install");

    let payload = build_invoke_payload("task-1", 1, "promise_workflow", "task-1");
    let param_data = payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();
    seed_parent_task(&rt.storage, "task-1", &param_data).await;

    rt.send("wasm-cm://test", &payload).await;

    // Give the workflow time to call promise and suspend.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // The fence promise for the promise() call must exist with id "task-1.0".
    let fence = rt
        .storage
        .query(|db| db.promise_get("task-1.0"))
        .await
        .expect("query")
        .expect("promise fence must exist");

    // The fence must be pending — external resolver settles it.
    assert_eq!(
        fence.state.to_string(),
        "pending",
        "promise fence must be pending (external resolver settles it); got: {:?}",
        fence.state
    );

    // Load-bearing: parent must be 'suspended'.
    let parent = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("query")
        .expect("parent task must exist");
    assert_eq!(
        parent.state.as_str(),
        "suspended",
        "parent must be 'suspended' after ctx.promise (terminate-and-replay), got {:?}",
        parent.state
    );
}

/// Task 11: workflow.publish — fenced exactly-once, parent NOT suspended.
///
/// The `publish_workflow` calls `c.publish("my-topic", &[1, 2, 3]).await` and
/// then returns `b"published".to_vec()`. The host's `workflow.publish` import
/// creates the fence promise ALREADY in `state = "resolved"` (skipping the
/// create-pending → settle-resolved dance). The workflow continues immediately
/// without suspending.
///
/// Load-bearing: the fence row must exist with `state = "resolved"` immediately.
/// The parent must NOT be in `'suspended'` state — publish doesn't suspend.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_publish_is_fenced() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", PUBLISHER_WASM.to_vec(), None)
        .await
        .expect("install");

    let payload = build_invoke_payload("task-1", 1, "publish_workflow", "task-1");
    let param_data = payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string();
    seed_parent_task(&rt.storage, "task-1", &param_data).await;

    rt.send("wasm-cm://test", &payload).await;

    // Give the workflow time to call publish and complete.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // The fence promise for the publish() call must exist with id "task-1.0".
    let fence = rt
        .storage
        .query(|db| db.promise_get("task-1.0"))
        .await
        .expect("query")
        .expect("publish fence must exist (fenced exactly-once)");

    // Load-bearing: publish fence must be "resolved" immediately (created
    // already-resolved, no settle step needed).
    assert_eq!(
        fence.state.to_string(),
        "resolved",
        "publish fence must be resolved immediately; got: {:?}",
        fence.state
    );

    // The parent should NOT be in 'suspended' state — publish is fire-and-
    // forget, the workflow continues. module_loop calls task_fulfill.
    // Actually the parent task gets fulfilled after the workflow returns
    // b"published". Let's assert it's NOT suspended.
    let parent = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("query")
        .expect("parent task must exist");
    assert_ne!(
        parent.state.as_str(),
        "suspended",
        "parent must NOT be suspended after ctx.publish (publish is fire-and-forget); got {:?}",
        parent.state
    );
}

/// Task 11: reactor.publish — best-effort, no fence row created.
///
/// The publisher module's `invoke_reactor` calls `c.publish(...)`. The host's
/// `reactor.publish` is a no-op (best-effort): it logs and returns, without
/// creating any fence promise in storage.
///
/// Load-bearing: NO fence row should exist after a reactor.publish call. The
/// lineage root exists but no "task-1.0" fence.
///
/// Note: testing `invoke_reactor` requires triggering the reactor path, which
/// runs once at module load. For this test we simply install the module and
/// verify the signal handler (reactor) doesn't create stray fence rows.
/// The reactor runs its own loop; we just check storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reactor_publish_is_fire_and_forget_no_fence() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", PUBLISHER_WASM.to_vec(), None)
        .await
        .expect("install");

    // Give the module time to start and the reactor to run.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // Verify: no fence rows should exist (the reactor.publish is best-effort,
    // no fence). The only promise in storage should be the lineage root
    // "module:test".
    let all_promises = rt
        .storage
        .query(|db| {
            db.promise_search(
                None,
                Some(r#"{"resonate:origin":"module:test"}"#),
                None,
                100,
            )
        })
        .await
        .expect("query");

    // Only the lineage root should exist — no fences from reactor.publish.
    let fence_promises: Vec<_> = all_promises
        .iter()
        .filter(|p| p.id != "module:test") // exclude lineage root
        .collect();

    assert!(
        fence_promises.is_empty(),
        "reactor.publish must NOT create fence rows; found: {:?}",
        fence_promises
            .iter()
            .map(|p| (p.id.clone(), p.state.to_string()))
            .collect::<Vec<_>>()
    );
}
