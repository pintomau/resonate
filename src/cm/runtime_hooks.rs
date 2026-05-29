//! Workflow-exit hook for concurrent tests.
//!
//! Under `feature = "test-simulator"`, `RuntimeHooks` exposes:
//! - A monotonic `AtomicU64` counter of workflow invocation exits.
//! - A `Notify` so tests can `await` until the next exit.
//!
//! Without the feature, `RuntimeHooks` is a ZST and `notify_exit` is a no-op.
//! No production overhead.
//!
//! Increment semantics: one increment per workflow invocation that produces
//! an outcome (Resolved, Rejected, Suspended, Transient). A workflow that
//! suspends and later resumes is two outcomes — two increments.

#[cfg(feature = "test-simulator")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "test-simulator")]
use tokio::sync::Notify;

#[cfg(feature = "test-simulator")]
pub struct RuntimeHooks {
    workflow_exits: AtomicU64,
    workflow_exit_notify: Notify,
}

#[cfg(feature = "test-simulator")]
impl Default for RuntimeHooks {
    fn default() -> Self {
        Self {
            workflow_exits: AtomicU64::new(0),
            workflow_exit_notify: Notify::new(),
        }
    }
}

#[cfg(feature = "test-simulator")]
impl RuntimeHooks {
    pub fn new() -> Self {
        Self::default()
    }

    /// Increment happens AFTER the storage state and fiber registry update,
    /// so tests observing `wait_for_exits` see a consistent state.
    pub fn notify_exit(&self) {
        self.workflow_exits.fetch_add(1, Ordering::Release);
        self.workflow_exit_notify.notify_waiters();
    }

    pub fn workflow_exit_count(&self) -> u64 {
        self.workflow_exits.load(Ordering::Acquire)
    }

    pub async fn wait_for_exits(&self, start: u64, n: u64) {
        debug_assert!(
            n > 0,
            "wait_for_exits: n must be > 0; passing 0 silently skips synchronization"
        );
        let target = start + n;
        while self.workflow_exits.load(Ordering::Acquire) < target {
            self.workflow_exit_notify.notified().await;
        }
    }
}

#[cfg(not(feature = "test-simulator"))]
#[derive(Default)]
pub struct RuntimeHooks;

#[cfg(not(feature = "test-simulator"))]
impl RuntimeHooks {
    pub fn new() -> Self {
        Self
    }

    #[inline]
    pub fn notify_exit(&self) {}
}
