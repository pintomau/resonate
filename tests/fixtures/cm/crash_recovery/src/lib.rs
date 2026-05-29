//! Crash-recovery fixture per spec §9.3.
//!
//! Reactor: on topic == "trigger", detaches the multi-step workflow with
//! the signal's payload as input.
//!
//! Workflows:
//! - `crash_recovery_workflow`: ctx.run("double_it") → ctx.rpc("add_ten") → ctx.publish("done")
//! - `double_it`: input u32 LE → input * 2
//! - `add_ten`:   input u32 LE → input + 10

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec![
            "crash_recovery_workflow".into(),
            "double_it".into(),
            "add_ten".into(),
        ]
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
        input: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        // The host wire format passes `input` as serde_json::to_vec of a
        // JSON array of u8 values (e.g. `b"[7,0,0,0]"` for a 4-byte input).
        // For child workflows invoked by ctx.run / ctx.rpc, the input is
        // similarly re-serialized.
        //
        // For the top-level `crash_recovery_workflow` (entry via detached),
        // we treat the incoming bytes as that JSON array shape and pass
        // them through to child workflows via ctx.run / ctx.rpc.
        // Child workflows decode the JSON array into raw bytes for u32 LE.
        fn decode_input(b: &[u8]) -> Result<Vec<u8>, String> {
            // First try the JSON-array shape; fall back to raw bytes for
            // ctx.run/ctx.rpc passthroughs that go through fence cache
            // replay (different path).
            //
            // Manually parse `[N, N, N, N]` (or `[]`) without serde_json
            // because guest crates don't link serde_json.
            if b.first() == Some(&b'[') && b.last() == Some(&b']') {
                let inner = &b[1..b.len() - 1];
                if inner.is_empty() {
                    return Ok(Vec::new());
                }
                let mut out = Vec::new();
                for piece in inner.split(|&c| c == b',') {
                    let trimmed = trim_ascii_ws(piece);
                    let s = core::str::from_utf8(trimmed)
                        .map_err(|e| format!("decode_input: utf8: {e}"))?;
                    let n: u8 = s
                        .parse()
                        .map_err(|e| format!("decode_input: parse u8 {s:?}: {e}"))?;
                    out.push(n);
                }
                Ok(out)
            } else {
                Ok(b.to_vec())
            }
        }
        fn trim_ascii_ws(b: &[u8]) -> &[u8] {
            let mut s = 0;
            let mut e = b.len();
            while s < e && b[s].is_ascii_whitespace() {
                s += 1;
            }
            while e > s && b[e - 1].is_ascii_whitespace() {
                e -= 1;
            }
            &b[s..e]
        }

        match name.as_str() {
            "crash_recovery_workflow" => {
                let raw = decode_input(&input)?;
                let step1 = c.run("double_it".into(), raw).await?;
                let step2 = c.rpc("add_ten".into(), step1, None).await?;
                c.publish("done".into(), step2.clone()).await?;
                Ok(step2)
            }
            "double_it" => {
                let raw = decode_input(&input)?;
                let n = u32::from_le_bytes(
                    raw.as_slice()
                        .try_into()
                        .map_err(|_| format!("double_it: bad input len {}", raw.len()))?,
                );
                Ok((n * 2).to_le_bytes().to_vec())
            }
            "add_ten" => {
                let raw = decode_input(&input)?;
                let n = u32::from_le_bytes(
                    raw.as_slice()
                        .try_into()
                        .map_err(|_| format!("add_ten: bad input len {}", raw.len()))?,
                );
                Ok((n + 10).to_le_bytes().to_vec())
            }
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
            if topic == "trigger" {
                let _ = c
                    .detached("crash_recovery_workflow".into(), payload)
                    .await;
            }
        }
    }
}

export!(Component);
