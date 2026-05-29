//! Abstract dispatcher trait for the component-model-async (`wasm-cm://`) transport.
//!
//! Implemented by `resonate-cm-runtime::Runtime` (in a separate crate).
//! The shim in `transport_cm_wasm.rs` adapts `CmDispatcher` into the `CmTransport`
//! shape that `TransportDispatcher` already understands, allowing `wasm-cm://`
//! addresses to be routed without further plumbing inside `resonate/`.

use async_trait::async_trait;

/// Receives messages addressed to `wasm-cm://{module_id}` and routes
/// them to the appropriate module's `module_loop`.
///
/// Implementations live outside this crate (in `resonate-cm-runtime`); this
/// trait is the only point of coupling.
#[async_trait]
pub trait CmDispatcher: Send + Sync {
    /// Routes the message to the module identified by `address`.
    ///
    /// Implementations should return promptly (the dispatch is fire-and-forget
    /// from the transport layer's perspective); back-pressure or transient
    /// failures should be surfaced via the payload's task version (Resonate
    /// will re-dispatch on the next poll).
    async fn send(&self, address: &str, payload: &serde_json::Value);
}
