//! Per-module live state types and submodule index.
//!
//! `ModuleEntry` holds the channel senders that let `CmDispatcher::send`,
//! signal forwarding, and `unload_module` communicate with a running
//! `module_loop` tokio task. `ModuleRegistry` is the `DashMap` that maps
//! module IDs to their live entries.

pub mod handler;
pub mod heartbeat;
pub mod install;
pub mod r#loop;
pub(crate) mod loop_helpers;
pub mod reactor;
pub mod signal_forwarder;
pub(crate) mod workflow_invocation;

pub use r#loop::module_loop;
pub use reactor::ReactorFiberTask;
pub use signal_forwarder::MpscStreamProducer;

/// Re-export the wit-bindgen-generated `Signal` record so callers can
/// construct it without depending on the host bindings module path.
/// Shape: `pub struct Signal { pub topic: String, pub payload: Vec<u8> }`.
pub use crate::cm::host::bindings::resonate::cm::types::Signal;

use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

pub use handler::{parse_handler_request, HandlerRequest};

/// A host-initiated request to read a module's live in-memory state via the
/// guest's `state::read-state` export. The module loop fulfils it inside its
/// `run_concurrent` body and answers over `reply`.
pub struct StateQuery {
    pub key: String,
    pub reply: oneshot::Sender<Option<Vec<u8>>>,
}

/// Per-module live state. One entry per `install_module` call.
///
/// Holds the channel senders needed to communicate with the module's
/// `module_loop` tokio task. Wrapped in `Arc` so that both the registry
/// (keyed lookup) and the dispatcher (send without holding the map lock)
/// can share ownership cheaply.
pub struct ModuleEntry {
    /// Module identifier — mirrors the key in `ModuleRegistry` for
    /// log/diagnostic use without a map lookup.
    pub module_id: String,

    /// Forward typed `Signal` records into the module's reactor stream.
    pub signal_tx: mpsc::Sender<Signal>,

    /// Inject a `StateQuery` (live in-memory state read) into the module loop.
    pub query_tx: mpsc::Sender<StateQuery>,

    /// Inject a `HandlerRequest` (workflow dispatch) into the module loop.
    pub handler_req_tx: mpsc::Sender<HandlerRequest>,

    /// Send `true` to trigger graceful unload of the module loop.
    pub unload_tx: watch::Sender<bool>,

    /// Handle to the `module_loop` tokio task. Wrapped in a `Mutex<Option>`
    /// so `unload_module` can await completion exactly once.
    pub join_handle: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

/// Registry of live module entries, keyed by module ID.
///
/// `Arc<DashMap<...>>` lets `Runtime`, `CmDispatcher`, and individual
/// `module_loop` tasks all share a reference without locking the whole map
/// for each lookup.
pub type ModuleRegistry = Arc<DashMap<String, Arc<ModuleEntry>>>;
