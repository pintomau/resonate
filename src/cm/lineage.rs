//! Lineage tag helpers for Resonate CM promises and tasks.
//!
//! Each helper builds the JSON tag set that the Resonate engine uses to
//! index and route promises/tasks. The tag set mirrors the SDK conventions
//! from `resonate-sdk-rs/resonate/src/context.rs` — every dispatched task
//! needs `resonate:target` or the server will reject it
//! (`resonate/src/types.rs:355`).
//!
//! All helpers return a JSON string via `serde_json::json!({...}).to_string()`.

use serde_json::json;

/// Tags JSON for the settled `module:{id}` lineage-root promise.
/// Written once per `install_module` with `INSERT OR IGNORE`.
///
/// This promise is created already-resolved and is never dispatched, so it
/// does not need `scope`/`branch`/`target` tags — only `resonate:origin` so
/// the engine can index it as a lineage root.
pub fn lineage_root_tags(module_id: &str) -> String {
    json!({
        "resonate:origin": format!("module:{}", module_id),
    })
    .to_string()
}

/// Tags JSON for a workflow root TASK (one per `ctx.detached` spawn from the
/// reactor — the entry-point task that runs when a signal arrives).
///
/// Mirrors `resonate-sdk-rs/resonate/src/resonate.rs::build_root_tags`:
/// `origin = parent = module:{id}` (anchor at the lineage root),
/// `branch = task_id` (this task is the start of a new execution branch),
/// `scope = "global"` (dispatched via Resonate), `target = wasm-cm://{id}`
/// (routes back to this module via the CM transport).
pub fn workflow_root_tags(module_id: &str, task_id: &str) -> String {
    let module_root = format!("module:{}", module_id);
    let target = format!("wasm-cm://{}", module_id);
    json!({
        "resonate:origin": module_root.clone(),
        "resonate:parent": module_root,
        "resonate:branch": task_id,
        "resonate:scope": "global",
        "resonate:target": target,
    })
    .to_string()
}

/// Tags JSON for a child task dispatched globally via Resonate
/// (`ctx.rpc`, `ctx.detached` from inside a workflow, `ctx.promise`).
///
/// Mirrors `resonate-sdk-rs/resonate/src/context.rs::remote_create_req`:
/// origin is inherited from the workflow root; parent is the current fiber's
/// task id; branch is the new child's id; scope is `"global"`; target is the
/// resolved address (defaults to `wasm-cm://{module_id}` for same-module
/// dispatch, may be overridden for cross-module / cross-transport).
pub fn remote_child_tags(origin_id: &str, parent_id: &str, child_id: &str, target: &str) -> String {
    json!({
        "resonate:origin": origin_id,
        "resonate:parent": parent_id,
        "resonate:branch": child_id,
        "resonate:scope": "global",
        "resonate:target": target,
    })
    .to_string()
}

/// Tags JSON for a sibling-fiber child (`ctx.run` under Option γ — same
/// Store, no Resonate task created, promise-only).
///
/// Mirrors `resonate-sdk-rs/resonate/src/context.rs::local_create_req`:
/// `scope = "local"`, no `target` (the engine never dispatches it), branch
/// is inherited from the parent so the local sub-tree stays under one
/// branch identity for trace/visualization purposes.
pub fn local_child_tags(origin_id: &str, parent_id: &str, parent_branch_id: &str) -> String {
    json!({
        "resonate:origin": origin_id,
        "resonate:parent": parent_id,
        "resonate:branch": parent_branch_id,
        "resonate:scope": "local",
    })
    .to_string()
}

/// Tags JSON for `ctx.sleep` — global scope plus `resonate:timer = "true"`
/// so the engine's timeout processor picks it up. Mirrors
/// `resonate-sdk-rs/resonate/src/context.rs::sleep_create_req`.
pub fn timer_child_tags(origin_id: &str, parent_id: &str, child_id: &str) -> String {
    json!({
        "resonate:origin": origin_id,
        "resonate:parent": parent_id,
        "resonate:branch": child_id,
        "resonate:scope": "global",
        "resonate:timer": "true",
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lineage_root_has_origin() {
        let s = lineage_root_tags("foo");
        let v: serde_json::Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["resonate:origin"], "module:foo");
    }

    #[test]
    fn workflow_root_has_all_fields() {
        let s = workflow_root_tags("foo", "task-1");
        let v: serde_json::Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["resonate:origin"], "module:foo");
        assert_eq!(v["resonate:parent"], "module:foo");
        assert_eq!(v["resonate:branch"], "task-1");
        assert_eq!(v["resonate:scope"], "global");
        assert_eq!(v["resonate:target"], "wasm-cm://foo");
    }

    #[test]
    fn remote_child_has_target() {
        let s = remote_child_tags("module:foo", "task-1", "task-1.0", "wasm-cm://foo");
        let v: serde_json::Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["resonate:origin"], "module:foo");
        assert_eq!(v["resonate:parent"], "task-1");
        assert_eq!(v["resonate:branch"], "task-1.0");
        assert_eq!(v["resonate:scope"], "global");
        assert_eq!(v["resonate:target"], "wasm-cm://foo");
    }

    #[test]
    fn local_child_has_no_target() {
        let s = local_child_tags("module:foo", "task-1", "task-1");
        let v: serde_json::Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["resonate:scope"], "local");
        assert!(v.get("resonate:target").is_none());
    }

    #[test]
    fn timer_child_has_timer_flag() {
        let s = timer_child_tags("module:foo", "task-1", "task-1.0");
        let v: serde_json::Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["resonate:timer"], "true");
        assert!(v.get("resonate:target").is_none());
    }
}
