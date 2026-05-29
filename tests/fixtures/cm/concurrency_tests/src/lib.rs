//! Guest fixture for the concurrent property tests.
//!
//! State model:
//! - `counter` is an ephemeral in-memory `static COUNTER` (source of truth),
//!   mirrored to `kv["counter"]` (8-byte LE u64) for durability/rehydrate.
//! - `lifecycle::resume` hydrates COUNTER from prior_state, else kv["counter"],
//!   else 0.
//!
//! Workflows:
//! - `increment`: COUNTER.fetch_add(1) in-memory + write-through to kv. Returns
//!   the new value as 8 LE bytes. (No ctx suspension point between the bump and
//!   the kv write — keeps in-memory and kv consistent across crash recovery.)
//! - `read`: read kv["counter"] and return it as 8 LE bytes (0 if absent).
//!   Left KV-based so existing property tests are unchanged.
//! - `parent_siblings`: spawn 5 ctx.run children each calling `"increment"`,
//!   await all, return `b"done"`.
//!
//! State export:
//! - `read-state("counter")` returns the live in-memory COUNTER as 8 LE bytes.
//!
//! Reactor:
//! - topic `"increment"` → c.detached("increment").
//! - topic `"sibling_increment"` → c.detached("parent_siblings").
//! - other topics → ignore.

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

use std::sync::atomic::{AtomicU64, Ordering};

/// Ephemeral in-memory source of truth. Lives for the module instance's
/// lifetime; rehydrated from KV by `resume` on (re)install.
///
/// Execution is single-threaded and cooperatively scheduled by
/// `Store::run_concurrent` — fibers only switch at `.await` points, and
/// `increment` has no await between its read and write — so the counter is
/// never accessed concurrently. `AtomicU64` is used only because a mutable
/// `static` must be `Sync` (it avoids `unsafe static mut`), NOT for
/// thread-safety; `Ordering::Relaxed` is therefore correct and sufficient.
static COUNTER: AtomicU64 = AtomicU64::new(0);

struct Component;

fn decode_counter(bytes: Option<Vec<u8>>) -> u64 {
    match bytes {
        Some(b) if b.len() == 8 => u64::from_le_bytes(b.try_into().unwrap()),
        _ => 0,
    }
}

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec![
            "increment".to_string(),
            "read".to_string(),
            "parent_siblings".to_string(),
        ]
    }
    async fn topics() -> Vec<String> {
        vec!["increment".to_string(), "sibling_increment".to_string()]
    }
}

impl exports::resonate::cm::lifecycle::Guest for Component {
    async fn resume(prior_state: Option<Vec<u8>>) {
        // Prefer prior_state (orderly suspend); fall back to the KV mirror.
        let initial = match prior_state {
            Some(b) if b.len() == 8 => u64::from_le_bytes(b.try_into().unwrap()),
            _ => decode_counter(resonate::cm::kv::get("counter".to_string()).await),
        };
        COUNTER.store(initial, Ordering::Relaxed);
    }
    async fn suspend() -> Vec<u8> {
        // KV["counter"] is the durable mirror, so suspend bytes are optional;
        // emit the current value so prior_state hydration also works.
        COUNTER.load(Ordering::Relaxed).to_le_bytes().to_vec()
    }
}

impl exports::resonate::cm::state::Guest for Component {
    async fn read_state(key: String) -> Option<Vec<u8>> {
        match key.as_str() {
            "counter" => Some(COUNTER.load(Ordering::Relaxed).to_le_bytes().to_vec()),
            _ => None,
        }
    }
}

impl exports::resonate::cm::guest::Guest for Component {
    async fn invoke_workflow(
        name: String,
        c: &resonate::cm::ctx::Workflow,
        _input: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        match name.as_str() {
            "increment" => {
                // In-memory bump (single atomic op, no await between read+bump),
                // then durable write-through. No ctx suspension in between.
                let next = COUNTER.fetch_add(1, Ordering::Relaxed) + 1;
                resonate::cm::kv::put("counter".to_string(), next.to_le_bytes().to_vec()).await;
                Ok(next.to_le_bytes().to_vec())
            }
            "read" => {
                let current = decode_counter(resonate::cm::kv::get("counter".to_string()).await);
                Ok(current.to_le_bytes().to_vec())
            }
            "parent_siblings" => {
                let r0 = c.run("increment".to_string(), vec![]).await;
                let r1 = c.run("increment".to_string(), vec![]).await;
                let r2 = c.run("increment".to_string(), vec![]).await;
                let r3 = c.run("increment".to_string(), vec![]).await;
                let r4 = c.run("increment".to_string(), vec![]).await;
                r0?;
                r1?;
                r2?;
                r3?;
                r4?;
                Ok(b"done".to_vec())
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
            match sig.topic.as_str() {
                "increment" => {
                    let _ = c.detached("increment".to_string(), vec![]).await;
                }
                "sibling_increment" => {
                    let _ = c.detached("parent_siblings".to_string(), vec![]).await;
                }
                _ => {}
            }
        }
    }
}

export!(Component);
