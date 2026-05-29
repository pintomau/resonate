//! Guest fixture for the `ctx.publish` and `ctx.promise` tests.
//!
//! Exports:
//!   - "publish_workflow": calls `c.publish("my-topic", &[1, 2, 3]).await` and
//!     returns `b"published".to_vec()`. The host's `workflow.publish` import
//!     creates a resolved fence (exactly-once fenced publish). Parent is NOT
//!     suspended.
//!   - "promise_workflow": calls `c.promise("my-promise", 60000).await?` and
//!     returns the value. The host's `workflow.promise` import creates a
//!     pending, unaddressed fence and suspends the parent task.
//!   - "publish_reactor": handled via invoke_reactor for testing reactor.publish
//!     (not a workflow name — the test uses invoke_reactor path but this guest
//!     also exports a workflow handler that does nothing for completeness).
//!
//! Used by tests/workflow_dispatch.rs.

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec![
            "publish_workflow".to_string(),
            "promise_workflow".to_string(),
        ]
    }
    async fn topics() -> Vec<String> {
        vec!["reactor-topic".to_string()]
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
            "publish_workflow" => {
                // The host's `workflow.publish` import creates a resolved fence
                // (fenced exactly-once emit). Parent is NOT suspended — publish
                // is a fire-and-forget side-effect, not a wait-for-result.
                c.publish("my-topic".to_string(), vec![1, 2, 3]).await?;
                Ok(b"published".to_vec())
            }
            "promise_workflow" => {
                // The host's `workflow.promise` import creates a pending,
                // unaddressed fence and suspends the parent task via
                // terminate-and-replay. The external resolver settles the fence
                // via Resonate's promise_resolve API; the engine re-dispatches;
                // replay short-circuits via the fence cache.
                c.promise("my-promise".to_string(), 60_000).await
            }
            other => Err(format!("unknown workflow: {other}")),
        }
    }

    async fn invoke_reactor(
        c: &resonate::cm::ctx::Reactor,
        _signals: wit_bindgen::rt::async_support::StreamReader<resonate::cm::types::Signal>,
    ) {
        // Reactor-side publish: best-effort fire-and-forget (no fence, no
        // Resonate task). The test verifies no fence row is created.
        // CM-async makes the guest-side call async even though the host
        // signature is `fn` — the guest must `.await`.
        c.publish("reactor-topic".to_string(), vec![4, 5, 6]).await;
    }
}

export!(Component);
