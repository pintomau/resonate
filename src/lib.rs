#[cfg(feature = "server")]
pub mod auth;
#[cfg(feature = "cm")]
pub mod cm;
pub mod config;
pub mod core;
#[cfg(feature = "server")]
pub mod metrics;
#[cfg(feature = "server")]
pub mod oracle;
pub mod persistence;
#[cfg(feature = "server")]
pub mod processing;
#[cfg(feature = "server")]
pub mod server;
pub mod transport;
pub mod types;
pub mod util;

// Re-export the core Server struct at crate root for convenience.
pub use crate::core::Server;
