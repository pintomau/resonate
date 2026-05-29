//! Error types for the resonate-cm-runtime crate.

use std::fmt;

use crate::cm::kv::KvError;

/// All errors surfaced by `Runtime` public APIs.
#[derive(Debug)]
pub enum RuntimeError {
    /// Component compilation failed.
    Compile(String),

    /// wasmtime instantiation or execution failed.
    Wasmtime(String),

    /// I/O or storage backend failed.
    Storage(String),

    /// The named module was not found (already unloaded, or never installed).
    ModuleNotFound(String),

    /// A module with the given id is already installed.
    ModuleAlreadyInstalled(String),

    /// A transient error — caller should retry. Used by the dispatcher when
    /// a workflow task is dispatched but the target module is not yet loaded.
    Transient(String),

    /// Internal invariant violation. Should never happen in correct code.
    Internal(String),

    /// Module bytes failed to compile to a wasmtime Component.
    WasmCompile(String),

    /// File-backed `KvStore` returned an error (open / get / put / delete /
    /// serialization).
    Kv(KvError),

    /// I/O failure (filesystem write/read for managed module dir, manifest
    /// path canonicalization, etc.).
    Io(std::io::Error),

    /// Guest's `lifecycle::resume` host call failed (wasmtime trap, guest
    /// panic, etc.). The manifest entry is left in place so a later rehydrate
    /// or explicit re-install can retry.
    LifecycleResume(String),
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Compile(msg) => write!(f, "compile error: {msg}"),
            Self::Wasmtime(msg) => write!(f, "wasmtime error: {msg}"),
            Self::Storage(msg) => write!(f, "storage error: {msg}"),
            Self::ModuleNotFound(id) => write!(f, "module not found: {id}"),
            Self::ModuleAlreadyInstalled(id) => write!(f, "module already installed: {id}"),
            Self::Transient(msg) => write!(f, "transient: {msg}"),
            Self::Internal(msg) => write!(f, "internal error: {msg}"),
            Self::WasmCompile(msg) => write!(f, "wasm compile error: {msg}"),
            Self::Kv(e) => write!(f, "kv error: {e}"),
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::LifecycleResume(msg) => write!(f, "lifecycle::resume failed: {msg}"),
        }
    }
}

impl std::error::Error for RuntimeError {}

impl From<anyhow::Error> for RuntimeError {
    fn from(value: anyhow::Error) -> Self {
        Self::Wasmtime(value.to_string())
    }
}

impl From<KvError> for RuntimeError {
    fn from(value: KvError) -> Self {
        Self::Kv(value)
    }
}

impl From<std::io::Error> for RuntimeError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}
