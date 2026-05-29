//! Per-module batched heartbeat helper.
//!
//! `batched_heartbeat` issues a single `Storage::transact` call that extends
//! the lease for every task currently in the module's `in_flight` set. The
//! cadence is driven by `module_loop`'s `tokio::time::interval` (set to
//! `lease_timeout_ms / 3` — two refresh windows before lease expiry). This
//! helper has no opinion about cadence; it fires on demand from the
//! `heartbeat_tick` arm of the `tokio::select!` loop inside
//! `Store::run_concurrent`.
//!
//! Design notes:
//! - One `transact` per tick, not one per task. SQLite can handle the inner
//!   loop cheaply; this avoids per-task async overhead in the hot path.
//! - `task_heartbeat` silently no-ops for tasks that are no longer `acquired`
//!   at the given version (e.g. tasks that finished between the snapshot and
//!   the DB call), so stale entries in the snapshot are safe.
//! - The `pid` must match the per-module process id set in `module_loop`
//!   (format `"resonate-cm-{module_id}-{nanos}"`) — the SQLite implementation
//!   guards on `process_id = ?3` so heartbeats for other pids are no-ops.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::persistence::Storage;

/// Issue one batched heartbeat for all tasks in `in_flight`.
///
/// Extends each task's lease by the engine's configured `ttl` (stored in
/// `task_timeouts.ttl` at creation time — `task_heartbeat` reads it from the
/// row rather than accepting it as a parameter). The caller's heartbeat
/// cadence (driven by `module_loop`'s `tokio::time::interval`) determines how
/// often these calls fire; this helper does not manage timing.
///
/// Returns immediately without touching storage if `in_flight` is empty.
pub async fn batched_heartbeat(storage: &Arc<Storage>, pid: &str, in_flight: &[(String, i64)]) {
    if in_flight.is_empty() {
        return;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let pid = pid.to_string();
    let in_flight: Vec<(String, i64)> = in_flight.to_vec();
    let _ = storage
        .transact(move |db| {
            let refs: Vec<(&str, i64)> =
                in_flight.iter().map(|(id, v)| (id.as_str(), *v)).collect();
            db.task_heartbeat(&pid, &refs, now)
        })
        .await;
}
