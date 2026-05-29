//! Guest fixture for the `ctx.rpc` terminate-and-replay test.
//!
//! Exports two workflow names:
//!   - "parent_calls_rpc": calls `c.rpc("child", &[], None).await` and returns
//!     the child's value. Host's `workflow.rpc` import is expected to
//!     terminate this invocation via `task_suspend` — so this `await` never
//!     actually resumes in the same invocation. On replay, the fence cache
//!     short-circuits.
//!   - "child": returns `b"hello".to_vec()`.
//!
//! Used by tests/workflow_dispatch.rs to verify that ctx.rpc creates a child
//! Resonate task and suspends the parent.

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["parent_calls_rpc".to_string(), "child".to_string()]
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
            "parent_calls_rpc" => {
                // The host's `workflow.rpc` import drives the terminate-and-
                // replay flow. On the first invocation it calls `task_suspend`
                // and returns Err; on replay the fence cache short-circuits
                // and we get the child's value.
                c.rpc("child".to_string(), vec![], None).await
            }
            "child" => Ok(b"hello".to_vec()),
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
