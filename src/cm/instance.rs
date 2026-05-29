//! wasmtime engine + component compilation helpers.

use wasmtime::component::{Component, Linker};
use wasmtime::{Config, Engine};

use crate::cm::ctx::Ctx;
use crate::cm::error::RuntimeError;

/// Build the engine with the feature set the runtime requires.
///
/// Mirrors the configuration used by `resonate-cm-async-poc` (the spike), so
/// that any guest component built for the spike also works against the new
/// runtime.
pub fn build_engine() -> Result<Engine, RuntimeError> {
    let mut config = Config::new();
    config.wasm_component_model(true);
    config.wasm_component_model_async(true);
    config.cranelift_opt_level(wasmtime::OptLevel::Speed);

    Engine::new(&config).map_err(|e| RuntimeError::Wasmtime(e.to_string()))
}

/// Compile a guest component from WASM bytes.
pub fn compile_component(engine: &Engine, bytes: &[u8]) -> Result<Component, RuntimeError> {
    Component::new(engine, bytes).map_err(|e| RuntimeError::Compile(e.to_string()))
}

/// Construct a fresh Linker pre-populated with WASI imports.
///
/// Per-interface host trait implementations (Task 7+) register themselves
/// into the Linker via the binding crate's `add_to_linker_*` functions.
pub fn build_linker(engine: &Engine) -> Result<Linker<Ctx>, RuntimeError> {
    let mut linker = Linker::<Ctx>::new(engine);
    wasmtime_wasi::p2::add_to_linker_async(&mut linker)
        .map_err(|e| RuntimeError::Wasmtime(e.to_string()))?;
    Ok(linker)
}
