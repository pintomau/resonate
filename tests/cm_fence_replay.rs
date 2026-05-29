//! Durability acceptance gate: fence cache short-circuits on replay.
//!
//! Scenario:
//!   1. Install `parent_rpc.wasm` as module "test".
//!   2. Seed parent task `task-1` in `acquired` state, version=1.
//!   3. First invocation: send `wasm-cm://test` with `task-1` v1 payload for
//!      `parent_calls_rpc`. The workflow calls `ctx.rpc("child", ...)`. The
//!      host import:
//!        - allocates fence id `task-1.0` (pending promise tagged with
//!          parent=task-1, target=wasm-cm://test);
//!        - calls `task_suspend(task-1, v=1, [task-1.0])` → parent state
//!          transitions to 'suspended';
//!        - sets `ctx.outcome = Suspended` and returns Err.
//!   4. SIMULATE the engine resolving the child:
//!        - `promise_settle("task-1.0", "resolved", value=base64("hello"))`.
//!        - The settle chain runs `resumption_enqueued` internally, which flips
//!          parent `task-1` from 'suspended' back to 'pending' (mirrors what
//!          Resonate's engine does when the child's task_fulfill chain fires —
//!          see `persistence_sqlite.rs::resumption_enqueued`).
//!   5. SIMULATE the engine re-acquiring the parent:
//!        - `task_acquire("task-1", version=1)` bumps version to 2 and sets
//!          state to 'acquired'. This is required because `fence_call_create`
//!          on the second invocation checks
//!          `t.state == Acquired && t.version == call_version` — without this
//!          step, the second invocation hits `fence_ok=false` and returns
//!          Transient (the "wrong-reason pass" the test guards against).
//!          Engineer note: this is the only step the agent task description
//!          claimed was unnecessary, but `fence_call_create`'s acquire-check
//!          makes it load-bearing. Without it, the test ALWAYS short-circuits
//!          via Transient — exactly the false-positive failure mode the
//!          verification gate exists to catch.
//!   6. Second invocation: send `wasm-cm://test` with `task-1` v2 payload.
//!      The workflow re-enters `parent_calls_rpc`, the host import allocates
//!      `task-1.0` again, `fence_call_create` sees `promise.state == "resolved"`,
//!      decodes the cached value, and returns Ok(b"hello") WITHOUT
//!      creating a new child or suspending. The workflow then returns
//!      `Ok(b"hello".to_vec())` and `module_loop` calls `task_fulfill`,
//!      transitioning parent to 'resolved'.
//!
//! Load-bearing assertions:
//!   (a) fence `task-1.0` is STILL `'resolved'` (not recreated to 'pending').
//!   (b) Child promise count tagged with `resonate:parent = "task-1"` is
//!       EXACTLY 1 — the workflow did not re-execute the rpc.
//!   (c) Parent task `task-1` is `'resolved'` and at version 2 (proving the
//!       second invocation actually ran AND took the cached-value path —
//!       not Transient/Suspended/Rejected).

use base64::Engine as _;
use resonate::cm::Runtime;
use resonate::persistence::{PromiseSettleParams, TaskAcquireParams, TaskCreateParams};
use resonate::transport::cm::CmDispatcher;
use serde_json::json;
use std::sync::Arc;

const PARENT_RPC_WASM: &[u8] = include_bytes!("fixtures/cm/parent_rpc.wasm");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fence_replay_skips_settled_calls() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("test", PARENT_RPC_WASM.to_vec(), None)
        .await
        .expect("install");

    // ── 1. First invocation — workflow calls ctx.rpc and suspends ─────────────
    let payload1 = build_invoke_payload("task-1", 1, "parent_calls_rpc", "task-1");
    let pd = extract_param(&payload1);
    seed_parent_task(&rt.storage, "task-1", &pd).await;

    rt.send("wasm-cm://test", &payload1).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // The fence promise must exist (created by host import's
    // `fence_call_create`) and the parent task must be in 'suspended' state
    // (set by `task_suspend`).
    let fence_after_first = rt
        .storage
        .query(|db| db.promise_get("task-1.0"))
        .await
        .expect("q")
        .expect("fence created on first invocation");
    assert_eq!(
        fence_after_first.state.to_string(),
        "pending",
        "fence must be created pending on first invocation (child has not run); got {:?}",
        fence_after_first.state
    );

    let parent_after_first = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("q")
        .expect("parent task exists");
    assert_eq!(
        parent_after_first.state.as_str(),
        "suspended",
        "parent task must be 'suspended' after ctx.rpc; got {:?}",
        parent_after_first.state
    );
    let v_before = parent_after_first.version;

    // Capture child count before the simulated settle. Whatever ctx.rpc
    // created should be the only child.
    let children_after_first: Vec<_> = rt
        .storage
        .query(|db| db.promise_search(None, Some(r#"{"resonate:parent":"task-1"}"#), None, 100))
        .await
        .expect("q");
    assert_eq!(
        children_after_first.len(),
        1,
        "expected exactly one child promise after ctx.rpc; got: {:?}",
        children_after_first
            .iter()
            .map(|p| p.id.clone())
            .collect::<Vec<_>>()
    );

    // ── 2. Simulate the engine resolving the child ────────────────────────────
    // In production the child task `task-1.0` would be dispatched via
    // `outgoing_execute` and the child's workflow would call `task_fulfill`
    // (which settles its own promise + runs `resumption_enqueued`). The
    // in-memory storage in this test has no engine driving outgoing_execute,
    // so we settle the fence promise directly. `promise_settle` runs the
    // same settlement chain as `task_fulfill` — including
    // `resumption_enqueued`, which flips parent `task-1` from 'suspended' to
    // 'pending'.
    let now = system_time_ms();
    let cached_value_b64 = base64::engine::general_purpose::STANDARD.encode(b"hello");
    rt.storage
        .transact({
            let val = cached_value_b64.clone();
            move |db| {
                db.promise_settle(&PromiseSettleParams {
                    id: "task-1.0",
                    state: "resolved",
                    value_headers: None,
                    value_data: Some(&val),
                    settled_at: now,
                })
            }
        })
        .await
        .expect("settle fence promise");

    // Fence is now resolved; parent should be back to 'pending'.
    let fence_after_settle = rt
        .storage
        .query(|db| db.promise_get("task-1.0"))
        .await
        .expect("q")
        .expect("fence still exists");
    assert_eq!(
        fence_after_settle.state.to_string(),
        "resolved",
        "fence should be resolved after manual settle (simulated child completion)"
    );
    let parent_after_settle = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("q")
        .expect("parent task exists");
    assert_eq!(
        parent_after_settle.state.as_str(),
        "pending",
        "parent should transition suspended→pending via resumption_enqueued; got {:?}",
        parent_after_settle.state
    );

    // ── 3. Simulate the engine re-acquiring the parent (bumps version) ─────────
    // `fence_call_create` requires `state == Acquired && version == call_version`.
    // Without this acquire, the second invocation's `fence_call_create` returns
    // `fence_ok=false` → Transient — the test would pass child-count==1 for
    // the wrong reason. `task_acquire` on a 'pending' task sets state to
    // 'acquired' and bumps version by 1.
    let acquire = rt
        .storage
        .transact(move |db| {
            db.task_acquire(&TaskAcquireParams {
                task_id: "task-1",
                version: v_before,
                time: now,
                ttl: 30_000,
                pid: "test-pid",
            })
        })
        .await
        .expect("acquire");
    assert!(
        acquire.was_acquired,
        "task_acquire should bump the parent to 'acquired' at the post-resumption version; got was_acquired=false"
    );
    let bumped_version = acquire.task_version.expect("acquire returns version");
    assert_eq!(
        bumped_version,
        v_before + 1,
        "task_acquire must bump version by exactly 1 (v_before={}, got={})",
        v_before,
        bumped_version
    );

    // ── 4. Second invocation — fence cache short-circuits ─────────────────────
    let payload2 = build_invoke_payload("task-1", bumped_version, "parent_calls_rpc", "task-1");
    rt.send("wasm-cm://test", &payload2).await;
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;

    // ── 5. Load-bearing assertions ────────────────────────────────────────────
    // (a) The fence promise is STILL `'resolved'`. If the host import had
    //     wrongly recreated the fence (e.g. fence_create with state=pending),
    //     it would now be 'pending'.
    let fence_final = rt
        .storage
        .query(|db| db.promise_get("task-1.0"))
        .await
        .expect("q")
        .expect("fence still exists");
    assert_eq!(
        fence_final.state.to_string(),
        "resolved",
        "fence task-1.0 must remain resolved (replay short-circuited, did not recreate); got {:?}",
        fence_final.state
    );

    // (b) Child promise count must NOT have doubled. The replay must
    //     short-circuit BEFORE creating a new child.
    let children_final: Vec<_> = rt
        .storage
        .query(|db| db.promise_search(None, Some(r#"{"resonate:parent":"task-1"}"#), None, 100))
        .await
        .expect("q");
    assert_eq!(
        children_final.len(),
        1,
        "child count must remain 1 on replay (got {}); the fence cache failed to short-circuit. children: {:?}",
        children_final.len(),
        children_final
            .iter()
            .map(|p| p.id.clone())
            .collect::<Vec<_>>()
    );

    // (c) Parent task is 'resolved' and at the bumped version. This is the
    //     EVIDENCE-OF-RUN check — without it, the test could pass for the
    //     wrong reason (second invocation never fired, or returned via
    //     Transient/Rejected instead of via the cached-value path).
    let parent_final = rt
        .storage
        .query(|db| db.task_get("task-1"))
        .await
        .expect("q")
        .expect("parent task exists");
    assert_eq!(
        parent_final.version,
        bumped_version,
        "parent task version must have bumped between invocations (v_before={}, bumped={}, final={}); \
         if version did not bump, the second invocation never fired",
        v_before,
        bumped_version,
        parent_final.version
    );
    // NOTE: task state name is "fulfilled" (TaskState::Fulfilled) — distinct
    // from promise state "resolved" (PromiseState::Resolved). `task_fulfill`
    // settles the workflow's root promise to "resolved" AND transitions the
    // task row to "fulfilled".
    assert_eq!(
        parent_final.state.as_str(),
        "fulfilled",
        "parent task must be 'fulfilled' after the second invocation — proving (i) the workflow ran, \
         (ii) it took the cached-value short-circuit (not Transient/Rejected/Suspended), \
         and (iii) `module_loop` invoked `task_fulfill` with the replayed return value. \
         Got state={:?}",
        parent_final.state
    );

    // Also assert the parent's promise (same id as task) ended up 'resolved'
    // with the cached value. This is the strongest possible evidence that
    // the workflow took the cached-value path — if it had been Rejected,
    // promise.state would be 'rejected'; if Transient/Suspended, the parent
    // wouldn't be 'fulfilled'.
    let parent_promise = rt
        .storage
        .query(|db| db.promise_get("task-1"))
        .await
        .expect("q")
        .expect("parent promise exists");
    assert_eq!(
        parent_promise.state.to_string(),
        "resolved",
        "parent promise must be 'resolved' (cached-value workflow return); got {:?}",
        parent_promise.state
    );
    // The settled value bytes are base64-encoded by `settle_workflow`. The
    // workflow returns whatever the rpc cached value was — b"hello".
    let raw = parent_promise.value.data.clone().unwrap_or_default();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(raw.as_bytes())
        .expect("decode settled value");
    assert_eq!(
        decoded,
        b"hello",
        "parent's resolved value must equal the fence-cache value b\"hello\"; got {:?}",
        String::from_utf8_lossy(&decoded)
    );
}

fn build_invoke_payload(
    task_id: &str,
    version: i64,
    func: &str,
    promise_id: &str,
) -> serde_json::Value {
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

fn extract_param(payload: &serde_json::Value) -> String {
    payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string()
}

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
    let now = system_time_ms();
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

fn system_time_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
