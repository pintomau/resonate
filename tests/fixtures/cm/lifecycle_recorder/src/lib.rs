//! Guest fixture for the lifecycle bridging tests.
//!
//! `resume(prior)` writes the prior payload (or empty bytes if None) to
//! `kv["recorded_resume"]` via the host KV import.
//!
//! `suspend()` reads `kv["pending_state"]` (or returns empty bytes) and
//! returns those bytes to the host, which persists them to
//! `kv["__lifecycle__"]`.
//!
//! Workflow `"echo_state"` writes its input bytes to `kv["pending_state"]`
//! and returns `b"ok"`. Tests can either drive a workflow to seed
//! `pending_state` or seed it directly via the runtime's KV API.

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["echo_state".to_string()]
    }
    async fn topics() -> Vec<String> {
        Vec::new()
    }
}

impl exports::resonate::cm::lifecycle::Guest for Component {
    async fn resume(prior_state: Option<Vec<u8>>) {
        let bytes = prior_state.unwrap_or_default();
        resonate::cm::kv::put("recorded_resume".to_string(), bytes).await;
    }
    async fn suspend() -> Vec<u8> {
        resonate::cm::kv::get("pending_state".to_string())
            .await
            .unwrap_or_default()
    }
}

impl exports::resonate::cm::state::Guest for Component {
    async fn read_state(_key: String) -> Option<Vec<u8>> {
        None
    }
}

impl exports::resonate::cm::guest::Guest for Component {
    async fn invoke_workflow(
        _name: String,
        _c: &resonate::cm::ctx::Workflow,
        input: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        resonate::cm::kv::put("pending_state".to_string(), input).await;
        Ok(b"ok".to_vec())
    }

    async fn invoke_reactor(
        _c: &resonate::cm::ctx::Reactor,
        _signals: wit_bindgen::rt::async_support::StreamReader<resonate::cm::types::Signal>,
    ) {
    }
}

export!(Component);
