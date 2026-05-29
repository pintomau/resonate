//! Guest fixture for the batched heartbeat test.
//!
//! Exports two workflow names:
//!   - "long_running": calls `c.run("step", &[]).await` 10 times sequentially
//!     via sibling fibers. The parent task stays in `'acquired'` state for the
//!     entire duration (ctx.run is in-process, no task_suspend). Total runtime
//!     is ~2s on typical hardware.
//!   - "step": performs a CPU-bound busy loop (~200ms at ~5M iterations) and
//!     returns `b"step-done"`.
//!
//! The busy loop uses iteration counting rather than a system timer because
//! wasm32-wasip2 doesn't give direct wall-clock access in a sync context.
//! Tune BUSY_ITERS if the step is significantly faster/slower on the target
//! hardware (the test sleeps for 1700ms and needs >3 heartbeat intervals of
//! 500ms each = 1500ms total; the workflow must outlast that sleep).
//!
//! Used by tests/heartbeat.rs to verify that batched_heartbeat keeps the
//! in-flight task's lease alive while the workflow is executing.

wit_bindgen::generate!({
    path: "../../../../wit/world.wit",
    world: "cm",
    async: true,
});

struct Component;

impl exports::resonate::cm::meta::Guest for Component {
    async fn workflows() -> Vec<String> {
        vec!["long_running".to_string(), "step".to_string()]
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
            "long_running" => {
                // Run 15 sequential steps via sibling fibers. Each step takes
                // ~200ms of CPU time (busy loop). The parent task stays
                // `acquired` throughout — ctx.run is in-process, no
                // task_suspend. Total ~3s, well above the 3× heartbeat window
                // (1500ms lease / 3 = 500ms interval × 3 = 1500ms). The test
                // checks at 1700ms; even if steps are fast (debug mode JIT),
                // 15 × fence_call_create + fence_call_settle round-trips to
                // SQLite add latency that keeps the total above the check point.
                for _ in 0..15u32 {
                    c.run("step".to_string(), vec![]).await?;
                }
                Ok(b"long-running-done".to_vec())
            }
            "step" => {
                // CPU-bound busy loop. The seed is derived from the input
                // bytes so LLVM cannot constant-fold the loop away at
                // compile time (the optimizer doesn't know `_input` at
                // compile time, so it must emit a real loop).
                //
                // BUSY_ITERS = 80_000_000 wrapping multiplies.
                // At ~400M iterations/sec in wasmtime's JIT (M1 Mac,
                // debug-mode host, release WASM), each step takes ~200ms.
                // 15 steps → ~3s total, well above the 1700ms check point.
                const BUSY_ITERS: u64 = 80_000_000;
                // Seed from input to defeat constant folding.
                let seed = _input.first().copied().unwrap_or(1) as u64 + 1;
                let mut acc: u64 = seed;
                for i in 1..=BUSY_ITERS {
                    // Loop-carried dependency on `acc` prevents vectorisation.
                    acc = acc.wrapping_mul(i ^ seed).wrapping_add(i);
                }
                // Prevent the optimizer from eliding the loop entirely by
                // using `acc` in the return value.
                let tag = (acc % 256) as u8;
                let mut result = b"step-done:".to_vec();
                result.push(tag);
                Ok(result)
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
