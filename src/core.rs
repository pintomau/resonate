//! Core engine struct — always compiled regardless of feature flags.
//!
//! Holds configuration, storage, and runtime state needed by both the
//! full HTTP server and the embedded/Android (wasm-only) path.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use crate::config::Config;
use crate::persistence::Storage;

/// The core engine — owns configuration and storage.
///
/// When the `server` feature is enabled, additional fields (auth, etc.)
/// are available and the full HTTP API is served via `server.rs`.
pub struct Server {
    pub config: Config,
    pub storage: Arc<Storage>,
    #[cfg(feature = "server")]
    pub auth: Option<crate::auth::AuthConfig>,
    pub debug_mode: AtomicBool,
}

impl Server {
    #[cfg(feature = "server")]
    pub fn new(config: Config, auth: Option<crate::auth::AuthConfig>, storage: Storage) -> Self {
        Self {
            config,
            storage: Arc::new(storage),
            auth,
            debug_mode: AtomicBool::new(false),
        }
    }

    /// Create a core-only engine (no auth). Used by the android/embedded path
    /// (called from `resonate-uniffi` and other downstream consumers).
    #[cfg(not(feature = "server"))]
    #[allow(dead_code)]
    pub fn new_core(config: Config, storage: Storage) -> Self {
        Self {
            config,
            storage: Arc::new(storage),
            debug_mode: AtomicBool::new(false),
        }
    }
}
