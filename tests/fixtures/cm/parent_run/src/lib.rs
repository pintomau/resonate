//! Guest fixture for the `ctx.run` sibling-fiber test.
//!
//! Exports two workflow names:
//!   - "parent_calls_run": calls `c.run("child", &[]).await` and returns the
//!     child's value.
//!   - "child": returns `b"hello".to_vec()`.
//!
//! Used by tests/workflow_dispatch.rs to verify that ctx.run does NOT create
//! a Resonate task — only a sibling fiber + fence promise.

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["parent_calls_run".to_string(), "child".to_string()]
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
            "parent_calls_run" => {
                // The host's `workflow.run` import drives the sibling fiber.
                // Return whatever the child resolved to so the host sees it.
                c.run("child".to_string(), vec![]).await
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
