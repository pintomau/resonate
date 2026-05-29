//! Lineage isolation integration test.
//!
//! Two modules ("alpha" and "beta") each invoke `detached.wasm`'s `spawner`
//! workflow. The host's `workflow.detached` import creates a new child task
//! tagged with `resonate:origin = module:{id}`. We verify that:
//!
//! 1. Querying `promise_search` on `resonate:origin = "module:alpha"` returns
//!    only alpha's promises (root + spawned children) — no cross-contamination
//!    with beta's lineage.
//! 2. Symmetrically for beta.
//! 3. Every returned promise has the correct `resonate:origin` tag.
//!
//! This is the load-bearing isolation property the lineage tag exists to
//! guarantee — without it, `delete_module(id)` and crash-recovery enumeration
//! would mix promises across modules.

use resonate::cm::Runtime;
use resonate::persistence::TaskCreateParams;
use resonate::transport::cm::CmDispatcher;
use serde_json::json;
use std::sync::Arc;

// Fixture: a guest that exports `spawner` (calls ctx.detached("child", &[]))
// and `child`. Built via tests/fixtures/build-detached.sh.
const DETACHED_WASM: &[u8] = include_bytes!("fixtures/cm/detached.wasm");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn origin_tag_query_isolates_workflows_per_module() {
    let rt = Arc::new(Runtime::new(Default::default()).expect("runtime"));
    rt.install_module("alpha", DETACHED_WASM.to_vec(), None)
        .await
        .expect("install alpha");
    rt.install_module("beta", DETACHED_WASM.to_vec(), None)
        .await
        .expect("install beta");

    // Build payloads up front so we can extract param_data for seed.
    let payload_a1 = build_invoke_payload("ta-1", 1, "spawner", "ta-1");
    let payload_a2 = build_invoke_payload("ta-2", 1, "spawner", "ta-2");
    let payload_b1 = build_invoke_payload("tb-1", 1, "spawner", "tb-1");

    let pd_a1 = extract_param(&payload_a1);
    let pd_a2 = extract_param(&payload_a2);
    let pd_b1 = extract_param(&payload_b1);

    // Seed parent tasks for BOTH alpha and beta invocations (errata #6).
    // fence_call_create / fence/suspend paths in ctx.detached do NOT run, but
    // ctx.detached's `task_create` (the auto-acquire workaround) still tags
    // the child task with the parent's `resonate:origin` derived from the
    // module_id, not from any parent task state. The seed is required so that
    // `module_loop`'s `InvokeWorkflow` dispatch finds a real parent task in
    // 'acquired' state to fulfill upon successful workflow return. Without
    // it, `task_fulfill` no-ops silently — the test still passes for the
    // wrong reason because the child promises are independent.
    seed_parent_task(&rt.storage, "alpha", "ta-1", &pd_a1).await;
    seed_parent_task(&rt.storage, "alpha", "ta-2", &pd_a2).await;
    seed_parent_task(&rt.storage, "beta", "tb-1", &pd_b1).await;

    rt.send("wasm-cm://alpha", &payload_a1).await;
    rt.send("wasm-cm://alpha", &payload_a2).await;
    rt.send("wasm-cm://beta", &payload_b1).await;

    // Allow the module loops to dispatch, run `spawner`, and the background
    // `task_create + task_release` (auto-acquire workaround) to complete.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let alpha = rt
        .storage
        .query(|db| {
            db.promise_search(
                None,
                Some(r#"{"resonate:origin":"module:alpha"}"#),
                None,
                100,
            )
        })
        .await
        .expect("q alpha");
    let beta = rt
        .storage
        .query(|db| {
            db.promise_search(
                None,
                Some(r#"{"resonate:origin":"module:beta"}"#),
                None,
                100,
            )
        })
        .await
        .expect("q beta");

    let alpha_ids: Vec<String> = alpha.iter().map(|p| p.id.clone()).collect();
    let beta_ids: Vec<String> = beta.iter().map(|p| p.id.clone()).collect();
    eprintln!("alpha promises: {:?}", alpha_ids);
    eprintln!("beta  promises: {:?}", beta_ids);

    // alpha should contain >= 3 promises (root + 2 parent + child(ren) from spawner).
    assert!(
        alpha.len() >= 3,
        "alpha lineage must contain >= 3 promises (root + parents); got {} = {:?}",
        alpha.len(),
        alpha_ids
    );
    // beta should contain >= 2 promises (root + 1 parent + child).
    assert!(
        beta.len() >= 2,
        "beta lineage must contain >= 2 promises (root + parent); got {} = {:?}",
        beta.len(),
        beta_ids
    );

    // No cross-contamination — assert via the `resonate:origin` tag (errata
    // #4: `PromiseRecord.tags` is `HashMap<String, String>`, not JSON).
    fn origin(p: &resonate::types::PromiseRecord) -> Option<String> {
        p.tags.get("resonate:origin").cloned()
    }

    assert!(
        alpha
            .iter()
            .all(|p| origin(p).as_deref() == Some("module:alpha")),
        "alpha promises must all be tagged with origin=module:alpha; got: {:?}",
        alpha
            .iter()
            .map(|p| (p.id.clone(), origin(p)))
            .collect::<Vec<_>>()
    );
    assert!(
        beta.iter()
            .all(|p| origin(p).as_deref() == Some("module:beta")),
        "beta promises must all be tagged with origin=module:beta; got: {:?}",
        beta.iter()
            .map(|p| (p.id.clone(), origin(p)))
            .collect::<Vec<_>>()
    );

    // Isolation: no id from one module's lineage appears in the other.
    for id in &alpha_ids {
        assert!(
            !beta_ids.contains(id),
            "alpha promise id {} must not appear in beta's lineage",
            id
        );
    }
    for id in &beta_ids {
        assert!(
            !alpha_ids.contains(id),
            "beta promise id {} must not appear in alpha's lineage",
            id
        );
    }
}

/// Duplicated from tests/workflow_dispatch.rs — each integration test in Rust
/// is its own compilation unit, so we cannot `use` the helper from another
/// test file.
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

fn extract_param(payload: &serde_json::Value) -> String {
    payload
        .pointer("/data/promise/param/data")
        .and_then(|v| v.as_str())
        .unwrap()
        .to_string()
}

/// Seed the workflow root task + promise so `module_loop`'s dispatch path
/// sees a real parent task. Duplicated from `tests/workflow_dispatch.rs` per
/// errata #6 — every integration test must seed before `rt.send`.
async fn seed_parent_task(
    storage: &Arc<resonate::persistence::Storage>,
    module_id: &str,
    task_id: &str,
    param_data_b64: &str,
) {
    let tags = serde_json::json!({
        "resonate:origin": format!("module:{}", module_id),
        "resonate:parent": format!("module:{}", module_id),
        "resonate:branch": task_id,
        "resonate:scope": "global",
        "resonate:target": format!("wasm-cm://{}", module_id),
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
