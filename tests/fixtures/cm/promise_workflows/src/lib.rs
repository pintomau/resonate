//! Guest fixture for the promise lifecycle property test.
//!
//! Exports the `create_and_settle` workflow. Creates a durable promise via
//! `ctx.promise("ext-promise", timeout_ms)` and awaits the external resolver.
//! Returns the settled bytes when the external resolver settles the fence.
//!
//! Each workflow invocation gets a UNIQUE fence ID (`{task_id}.0`) regardless
//! of the user-visible key string "ext-promise", so concurrent invocations
//! each suspend on their own fence and are independent.
//!

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["create_and_settle".to_string()]
    }
    async fn topics() -> Vec<String> {
        vec![]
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
            "create_and_settle" => {
                // ctx.promise creates a pending fence (key = "ext-promise",
                // fence-id = "{task_id}.0") and suspends the current task via
                // terminate-and-replay. On the second invocation (after external
                // settlement), the fence cache short-circuits and returns the
                // settled bytes without re-suspending.
                c.promise("ext-promise".to_string(), 60_000).await
            }
            other => Err(alloc::format!("unknown workflow: {other}")),
        }
    }

    async fn invoke_reactor(
        _c: &resonate::cm::ctx::Reactor,
        _signals: wit_bindgen::rt::async_support::StreamReader<resonate::cm::types::Signal>,
    ) {
        // promise_workflows has no reactor logic.
    }
}

extern crate alloc;

export!(Component);
