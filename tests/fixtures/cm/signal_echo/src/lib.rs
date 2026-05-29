//! Guest fixture for tests/reactor_signals.rs.
//!
//! `invoke-reactor`:
//!   - topic == "echo"  → c.publish("echoed", payload).await
//!   - topic == "spawn" → c.detached("noop", payload)
//!   - else            → ignore
//!
//! `noop` workflow returns b"done".to_vec().

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["noop".to_string()]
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
        _c: &resonate::cm::ctx::Workflow,
        _input: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        match name.as_str() {
            "noop" => Ok(b"done".to_vec()),
            other => Err(format!("unknown workflow: {other}")),
        }
    }

    async fn invoke_reactor(
        c: &resonate::cm::ctx::Reactor,
        signals: wit_bindgen::rt::async_support::StreamReader<resonate::cm::types::Signal>,
    ) {
        let mut signals = signals;
        while let Some(sig) = signals.next().await {
            let topic = sig.topic.clone();
            let payload = sig.payload;
            match topic.as_str() {
                "echo" => {
                    // CM-async makes sync host imports awaitable on the
                    // guest, so the call must `.await` even though the host
                    // signature is `fn` (not `async fn`).
                    c.publish("echoed".to_string(), payload).await;
                }
                "spawn" => {
                    let _ = c.detached("noop".to_string(), payload).await;
                }
                _ => {}
            }
        }
    }
}

export!(Component);
