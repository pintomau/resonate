//! Stub implementation of the `types` interface.
//!
//! The `types` interface only defines the `signal` record — it has no host
//! functions to implement. The `types::Host` trait is empty; this impl
//! satisfies the `Cm::add_to_linker` bound which requires all imported
//! interfaces to be registered.

use crate::cm::ctx::Ctx;
use crate::cm::host::bindings;

impl bindings::resonate::cm::types::Host for Ctx {}
