//! End-to-end crash-recovery test.
//!
//! Proves that ctx.run + ctx.rpc + ctx.publish compose with the KV +
//! lifecycle + manifest + fence cache replay machinery to deliver a
//! complete durability story. Single test: install + signal + partial
//! drive + drop → rehydrate + drive-to-completion + assert.

use resonate::cm::test_simulator::{drive_until_quiescent, engine_tick};
use resonate::cm::{Runtime, RuntimeConfig};
use resonate::types::PromiseRecord;
use std::sync::Arc;
use tempfile::TempDir;

const CRASH_RECOVERY_WASM: &[u8] = include_bytes!("fixtures/cm/crash_recovery.wasm");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_recovery_end_to_end() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let config = RuntimeConfig {
        resonate_db_path: temp_dir.path().join("resonate.db").to_string_lossy().into(),
        kv_db_path: temp_dir.path().join("kv.db").to_string_lossy().into(),
        managed_module_dir: Some(temp_dir.path().join("modules")),
        ..Default::default()
    };

    // ── Pre-crash: install, fire, partial drive, crash via drop ─────────────
    {
        let rt = Arc::new(Runtime::new(config.clone()).expect("rt 1"));
        rt.install_module_from_bytes("test-mod", CRASH_RECOVERY_WASM.to_vec(), None)
            .await
            .expect("install");
        rt.send_signal("test-mod", "trigger".into(), 7u32.to_le_bytes().to_vec())
            .await
            .expect("send");
        // Give the reactor fiber a chance to receive the signal and the
        // detached helper a chance to write the task row before we start
        // draining outgoing.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // Pre-crash two-stage approach:
        //
        // Stage A: run engine_tick ONCE to dispatch the workflow root task.
        //   After this tick, the workflow root is in module_loop's channel.
        //   add_ten is NOT yet in outgoing (it will be created during guest
        //   execution, which happens asynchronously in module_loop).
        //
        // Stage B: poll storage without running more engine_ticks until:
        //   • The detached workflow task is `suspended`
        //     (ctx.rpc("add_ten") fired and suspended the workflow on fence .1)
        //   • Fence .0 (ctx.run "double_it") is `resolved`
        //   • Fence .1 (ctx.rpc "add_ten") is `pending`
        //   • Fence .2 (ctx.publish "done") does NOT exist
        //
        // This two-stage discipline ensures the engine_tick that dispatches
        // add_ten has NOT run yet when we drop(rt). The post-crash run
        // therefore has guaranteed work: it must dispatch add_ten, settle fence .1,
        // re-dispatch the root workflow, replay-short-circuit fences .0 and
        // .1, fire ctx.publish, and task_fulfill the root. If rehydrate is
        // broken, the test fails.
        //
        // Important: module_loop dispatches are asynchronous (try_send to
        // handler_req_tx). After one engine_tick we just yield+sleep to give
        // module_loop time to process the workflow. We do NOT call
        // drive_until here because that would run additional engine_ticks,
        // dispatching add_ten before we can drop.
        engine_tick(&rt.storage, rt.as_ref(), 16).await;

        // Poll-wait for the suspended state without dispatching more ticks.
        // Using a named 'poll block so we can break-with-value on success
        // (avoids the IIFE pattern that clippy warns about).
        let mid_flight_reached: bool = 'poll: {
            for _ in 0..500usize {
                // Yield aggressively to give module_loop time to process.
                for _ in 0..50 {
                    tokio::task::yield_now().await;
                }

                let storage = Arc::clone(&rt.storage);

                // 1. Find the detached workflow root promise/task.
                let promises = storage
                    .query(|db| {
                        db.promise_search(
                            None,
                            Some(r#"{"resonate:origin":"module:test-mod"}"#),
                            None,
                            64,
                        )
                    })
                    .await
                    .unwrap_or_default();

                let workflow_id = match promises
                    .iter()
                    .find(|p| p.id.starts_with("workflow-root-test-mod-"))
                {
                    Some(p) => p.id.clone(),
                    None => {
                        tracing::debug!("predicate: workflow root promise not yet visible");
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        continue;
                    }
                };

                // 2. Task must be `suspended`.
                let task = storage
                    .query({
                        let wid = workflow_id.clone();
                        move |db| db.task_get(&wid)
                    })
                    .await
                    .ok()
                    .flatten();
                let task_state = task.as_ref().map(|t| t.state.as_str()).unwrap_or("none");
                if task_state != "suspended" {
                    tracing::debug!(state = task_state, "predicate: task not suspended yet");
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    continue;
                }

                // 3. Fence .0 (ctx.run "double_it") must be `resolved`.
                let fence0 = storage
                    .query({
                        let fid = format!("{}.0", workflow_id);
                        move |db| db.promise_get(&fid)
                    })
                    .await
                    .ok()
                    .flatten();
                if fence0.as_ref().map(|p| p.state.as_str()) != Some("resolved") {
                    tracing::debug!(
                        state = ?fence0.as_ref().map(|p| p.state.as_str()),
                        "predicate: fence .0 not resolved"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    continue;
                }

                // 4. Fence .1 (ctx.rpc "add_ten") must be `pending`.
                let fence1 = storage
                    .query({
                        let fid = format!("{}.1", workflow_id);
                        move |db| db.promise_get(&fid)
                    })
                    .await
                    .ok()
                    .flatten();
                if fence1.as_ref().map(|p| p.state.as_str()) != Some("pending") {
                    tracing::debug!(
                        state = ?fence1.as_ref().map(|p| p.state.as_str()),
                        "predicate: fence .1 not pending"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    continue;
                }

                // 5. Fence .2 (ctx.publish "done") must NOT exist.
                let fence2 = storage
                    .query({
                        let fid = format!("{}.2", workflow_id);
                        move |db| db.promise_get(&fid)
                    })
                    .await
                    .ok()
                    .flatten();
                if fence2.is_some() {
                    tracing::debug!("predicate: fence .2 already exists — workflow ran too far");
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    continue;
                }

                tracing::debug!(
                    workflow_id = %workflow_id,
                    "predicate: mid-flight crash point reached — task suspended, \
                     fence .0 resolved, fence .1 pending, fence .2 absent"
                );
                break 'poll true;
            }
            false
        };

        assert!(
            mid_flight_reached,
            "pre-crash setup didn't reach the expected state — test cannot verify recovery"
        );

        // drop(rt) is "crash-equivalent" per spec §4.9 — no shutdown call.
    }

    // ── Post-crash: restart, rehydrate, drive to completion ─────────────────
    let rt = Arc::new(Runtime::new(config.clone()).expect("rt 2"));
    rt.rehydrate().await.expect("rehydrate");
    drive_until_quiescent(&rt.storage, rt.as_ref(), 500)
        .await
        .expect("drive_until_quiescent");

    // ── Assert: the detached workflow's promise has value 24 = (7*2)+10 ─────
    let storage = Arc::clone(&rt.storage);
    let promises: Vec<PromiseRecord> = storage
        .query(|db| {
            db.promise_search(
                None,
                Some(r#"{"resonate:origin":"module:test-mod"}"#),
                None,
                64,
            )
        })
        .await
        .expect("promise_search");

    // Filter for the detached workflow's settled promise. The detached
    // workflow root has id `workflow-root-{module_id}-{nanos}` per
    // host::ctx_workflow::detached_inner_sync. The lineage-root promise
    // has id `module:{module_id}` (kept settled).
    let detached = promises
        .iter()
        .filter(|p| p.id.starts_with("workflow-root-test-mod-"))
        .find(|p| p.state.as_str() == "resolved")
        .unwrap_or_else(|| {
            panic!(
                "no resolved detached promise found; got {:#?}",
                promises
                    .iter()
                    .map(|p| (&p.id, p.state.as_str(), &p.tags))
                    .collect::<Vec<_>>()
            )
        });

    // Decode: settled value_data is base64 of the raw bytes; raw bytes are
    // u32 LE.
    let b64 = detached.value.data.clone().unwrap_or_default();
    use base64::Engine as _;
    let raw = base64::engine::general_purpose::STANDARD
        .decode(b64.as_bytes())
        .expect("base64 decode");
    assert_eq!(raw.len(), 4, "expected 4-byte u32 LE payload");
    let value = u32::from_le_bytes(raw.try_into().unwrap());
    assert_eq!(value, 24, "expected (7*2)+10 = 24; got {value}");

    rt.shutdown().await.expect("shutdown");
}
