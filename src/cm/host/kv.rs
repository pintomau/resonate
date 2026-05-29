//! `kv::Host` impl — trampolines through the runtime's `KvStore`, scoped to
//! this `Ctx`'s `module_id`.
//!
//! WIT marks these as sync `func`, so the bindgen-generated host trait is
//! sync; we bridge to the async `KvStore` via
//! `task::block_in_place(|| Handle::current().block_on(...))`.
//!
//! `block_in_place` is required because the sync host import may fire while
//! a `Store::run_concurrent` body is driving on the current worker thread
//! (e.g. inside `lifecycle::resume`'s `run_concurrent` wrapper, or inside
//! the `module_loop`'s `run_concurrent`). `Handle::block_on` alone panics
//! with "Cannot start a runtime from within a runtime"; `block_in_place`
//! hands the current worker back to the multi-thread scheduler for the
//! duration of the blocking call — the same pattern `SqliteStorage::transact`
//! uses internally.
//!
//! Guest example: see `tests/fixtures/lifecycle_recorder/src/lib.rs`, whose
//! `resume` / `suspend` bodies read and write KV via this trait.

use crate::cm::ctx::Ctx;
use crate::cm::host::bindings;

impl bindings::resonate::cm::kv::Host for Ctx {
    fn get(&mut self, key: String) -> wasmtime::Result<Option<Vec<u8>>> {
        let module_id = self.module_id.clone();
        let kv = self.kv.clone();
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async move { kv.get(&module_id, &key).await })
        })
        .map_err(|e| wasmtime::Error::msg(format!("kv.get: {e}")))
    }

    fn put(&mut self, key: String, value: Vec<u8>) -> wasmtime::Result<()> {
        let module_id = self.module_id.clone();
        let kv = self.kv.clone();
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async move { kv.put_user(&module_id, &key, value).await })
        })
        .map_err(|e| wasmtime::Error::msg(format!("kv.put: {e}")))
    }

    fn delete(&mut self, key: String) -> wasmtime::Result<()> {
        let module_id = self.module_id.clone();
        let kv = self.kv.clone();
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async move { kv.delete_user(&module_id, &key).await })
        })
        .map_err(|e| wasmtime::Error::msg(format!("kv.delete: {e}")))
    }
}
