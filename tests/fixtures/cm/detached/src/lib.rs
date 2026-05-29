//! Guest fixture for the `ctx.detached` test.
//!
//! Exports two workflow names:
//!   - "spawner": calls `c.detached("child", &[])` (not async — detached is
//!     fire-and-forget) and returns `Ok(b"spawned".to_vec())`.
//!   - "child": returns `Ok(b"child-done".to_vec())`.
//!
//! Used by tests/workflow_dispatch.rs to verify that ctx.detached creates a
//! new pending task (auto-acquire workaround: task_create + task_release).

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["spawner".to_string(), "child".to_string()]
    }
    async fn topics() -> Vec<String> {
        Vec::new()
    }
}

impl exports::resonate::cm::lifecycle::Guest for Component {
    async fn resume(_prior_state: Option<Vec<u8>>) {}
    async fn suspend() -> Vec<u8> {
        Vec::new()
    }
}

impl exports::resonate::cm::state::Guest for Component {
    async fn read_state(_key: String) -> Option<Vec<u8>> {
        None
    }
}

impl exports::resonate::cm::guest::Guest for Component {
    async fn invoke_workflow(
        name: String,
        c: &resonate::cm::ctx::Workflow,
        _input: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        match name.as_str() {
            "spawner" => {
                // ctx.detached is defined as `func` (non-async) in the WIT, but
                // in CM-async mode all imports are futures on the guest side.
                // The host `HostWorkflow::detached` is still a sync fn; the
                // CM-async machinery bridges the gap. We must `.await` here.
                let _child_id = c.detached("child".to_string(), vec![]).await;
                Ok(b"spawned".to_vec())
            }
            "child" => Ok(b"child-done".to_vec()),
            other => Err(format!("unknown workflow: {other}")),
        }
    }

    async fn invoke_reactor(
        _c: &resonate::cm::ctx::Reactor,
        _signals: wit_bindgen::rt::async_support::StreamReader<resonate::cm::types::Signal>,
    ) {
    }
}

export!(Component);
