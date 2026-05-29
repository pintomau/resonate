//! Shared test helpers for the concurrent property tests.
//!
//! Gated behind `test-simulator` feature — these helpers depend on
//! `resonate_cm_runtime::test_simulator` which is only compiled under that
//! feature flag.

#![cfg(feature = "test-simulator")]
#![allow(dead_code)]
// Aggregator module: re-exports more helpers than any single test consumes,
// so a test that uses only a subset would otherwise trip `unused_imports`
// on the unused glob re-exports below (symmetric with `dead_code` above).
#![allow(unused_imports)]

pub mod assertions;
pub mod dispatch_helpers;
pub mod runtime_helpers;

pub use assertions::*;
pub use dispatch_helpers::*;
pub use runtime_helpers::*;
