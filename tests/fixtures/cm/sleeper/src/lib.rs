//! Guest fixture for the `ctx.sleep` test.
//!
//! Exports workflow name "sleeper" which calls `c.sleep(100).await` and then
//! returns `b"awake".to_vec()`. On the first invocation the host's
//! `workflow.sleep` import suspends via terminate-and-replay; on replay the
//! fence cache short-circuits and the workflow completes.

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["sleeper".to_string()]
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
            "sleeper" => {
                // The host's `workflow.sleep` import drives the terminate-and-
                // replay flow. On the first invocation the host calls
                // `task_suspend` and returns Err; on replay the fence cache
                // short-circuits and we get Ok(()).
                c.sleep(100).await?;
                Ok(b"awake".to_vec())
            }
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
