//! Registration shim for component-model-async WASM transport.
//!
//! `WasmCmTransport` adapts an `Arc<dyn CmDispatcher>` (implemented by
//! `resonate-cm-runtime::Runtime` in another crate) into the per-transport
//! `CmTransport` trait that `TransportDispatcher` consumes.
//!
//! The runtime crate registers its `Runtime` as the `CmDispatcher`; the dispatcher
//! routes every `wasm-cm://{module_id}` address back into that runtime.

use std::sync::Arc;

use async_trait::async_trait;

use crate::transport::cm::CmDispatcher;
use crate::transport::{CmTransport, WasmCmAddress};

pub struct WasmCmTransport {
    dispatcher: Arc<dyn CmDispatcher>,
}

impl WasmCmTransport {
    pub fn new(dispatcher: Arc<dyn CmDispatcher>) -> Self {
        Self { dispatcher }
    }
}

#[async_trait]
impl CmTransport for WasmCmTransport {
    async fn send(&self, addr: &WasmCmAddress, payload: &serde_json::Value) {
        // Reconstruct the canonical address string and forward to the dispatcher.
        let address = format!("wasm-cm://{}", addr.module_id);
        self.dispatcher.send(&address, payload).await;
    }
}
