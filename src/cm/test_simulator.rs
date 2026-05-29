//! Test-only engine-loop simulator.
//!
//! Drives `outgoing_execute` messages back into `CmDispatcher::send` until
//! the engine quiesces. Replaces the real engine's `processing_messages.rs`
//! batch loop for integration tests where we want to exercise crash
//! recovery end-to-end without running the full server stack.
//!
//! Gating: `#[cfg(feature = "test-simulator")]`. Enabled via the crate's
//! own `[dev-dependencies]` self-reference. NOT compiled in default or
//! release builds.
//!
//! Concurrency model: tight-poll with aggressive `yield_now` after
//! non-empty ticks; 1ms `sleep` + 3-tick empty-streak quiesce threshold
//! after empty ticks. Avoids `tokio::time::pause()` (incompatible with
//! `block_in_place` used by Resonate's SQLite storage).

use std::sync::Arc;
use std::time::Duration;

use crate::persistence::{Storage, TaskAcquireParams};
use crate::transport::cm::CmDispatcher;

#[derive(Debug)]
pub enum SimulatorError {
    IterationBudgetExhausted { iterations: usize },
    PredicateNotReached,
    Storage(String),
}

impl std::fmt::Display for SimulatorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IterationBudgetExhausted { iterations } => {
                write!(f, "simulator: iteration budget exhausted ({iterations})")
            }
            Self::PredicateNotReached => {
                write!(
                    f,
                    "simulator: predicate not reached within iteration budget"
                )
            }
            Self::Storage(msg) => {
                write!(f, "simulator: storage error in predicate: {msg}")
            }
        }
    }
}

impl std::error::Error for SimulatorError {}

/// One simulator tick: drain `take_outgoing(batch_size)` and route every
/// execute message through `dispatcher.send`. Returns the count of execute
/// messages processed. `outgoing_unblock` messages (for listeners) are
/// silently dropped — the simulator only drives execute messages.
pub async fn engine_tick(
    storage: &Arc<Storage>,
    dispatcher: &dyn CmDispatcher,
    batch_size: i64,
) -> usize {
    let result = storage
        .transact(move |db| db.take_outgoing(batch_size))
        .await;
    let (execute_msgs, _unblock_msgs) = match result {
        Ok(m) => m,
        Err(_) => return 0,
    };
    let count = execute_msgs.len();
    for msg in execute_msgs {
        // The simulator acquires the task itself and hands the dispatcher an
        // already-enriched payload (with `/data/promise/param/data`). This
        // mirrors how integration-test helpers seed tasks via `task_create`
        // (which auto-acquires to v=1) — passing the enriched payload tells
        // `CmDispatcher::send` to skip its own acquire and use the payload
        // as-is. The real engine's outgoing payload omits the promise body,
        // so the production dispatch path runs the acquire+enrich branch.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let pid = format!("simulator-{}", now);
        let task_id_acquire = msg.id.clone();
        let pid_acquire = pid.clone();
        let acquire_result = storage
            .transact(move |db| {
                db.task_acquire(&TaskAcquireParams {
                    task_id: &task_id_acquire,
                    version: msg.version,
                    time: now,
                    ttl: 30_000,
                    pid: &pid_acquire,
                })
            })
            .await;
        let acquire_result = match acquire_result {
            Ok(r) if r.was_acquired => r,
            Ok(_) => {
                tracing::debug!(task_id = %msg.id, "simulator: task not acquired, skipping");
                continue;
            }
            Err(e) => {
                tracing::warn!(task_id = %msg.id, error = %e, "simulator: task_acquire failed");
                continue;
            }
        };
        let promise = match acquire_result.promise {
            Some(p) => p,
            None => {
                tracing::warn!(task_id = %msg.id, "simulator: no promise after acquire");
                continue;
            }
        };
        let version = acquire_result.task_version.unwrap_or(msg.version + 1);
        let payload = serde_json::json!({
            "kind": "execute",
            "head": {},
            "data": {
                "task": { "id": msg.id, "version": version },
                "promise": {
                    "id": promise.id,
                    "param": {
                        "data": promise.param.data,
                        "headers": promise.param.headers,
                    }
                }
            }
        });
        dispatcher.send(&msg.address, &payload).await;
    }
    count
}

/// Drive the engine until it quiesces (3 consecutive empty ticks) or the
/// iteration budget is exhausted. After a non-empty tick we yield 50 times
/// to give cross-task scheduling a chance; after an empty tick we sleep 1ms
/// (the smallest meaningful timer slice for SQLite's polling cadence).
pub async fn drive_until_quiescent(
    storage: &Arc<Storage>,
    dispatcher: &dyn CmDispatcher,
    max_iterations: usize,
) -> Result<(), SimulatorError> {
    let mut empty_streak = 0usize;
    for _ in 0..max_iterations {
        let count = engine_tick(storage, dispatcher, 16).await;
        if count > 0 {
            empty_streak = 0;
            for _ in 0..50 {
                tokio::task::yield_now().await;
            }
        } else {
            tokio::time::sleep(Duration::from_millis(1)).await;
            empty_streak += 1;
            if empty_streak >= 3 {
                return Ok(());
            }
        }
    }
    Err(SimulatorError::IterationBudgetExhausted {
        iterations: max_iterations,
    })
}

/// Drive engine ticks until `predicate(storage)` returns `Ok(true)` or the
/// iteration budget is exhausted.
///
/// After each tick the function yields aggressively (50 × `yield_now`) to give
/// cross-task scheduling a chance, then evaluates the predicate. On predicate
/// failure a 1 ms sleep is inserted before the next tick — matching
/// `drive_until_quiescent`'s idle discipline.
///
/// Returns `Err(SimulatorError::PredicateNotReached)` if `max_iterations`
/// exhausts without the predicate returning `Ok(true)`. Predicate errors
/// (`Err`) propagate immediately as `SimulatorError::Storage`.
pub async fn drive_until<F, Fut>(
    storage: &Arc<Storage>,
    dispatcher: &dyn CmDispatcher,
    predicate: F,
    max_iterations: usize,
) -> Result<(), SimulatorError>
where
    F: Fn(Arc<Storage>) -> Fut,
    Fut: std::future::Future<Output = Result<bool, SimulatorError>>,
{
    for _ in 0..max_iterations {
        engine_tick(storage, dispatcher, 16).await;
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        if predicate(Arc::clone(storage)).await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Err(SimulatorError::PredicateNotReached)
}
