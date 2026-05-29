#[test]
fn fiber_state_allocates_positional_fence_ids() {
    use resonate::cm::fiber::FiberState;

    let state = FiberState::new("task-42".into(), 1, "task-42".into());
    assert_eq!(state.next_fence_id(), "task-42.0");
    assert_eq!(state.next_fence_id(), "task-42.1");
    assert_eq!(state.next_fence_id(), "task-42.2");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fiber_scope_isolates_nested_fences() {
    // Mirrors resonate-sdk-rs's parent/child Context isolation:
    // nested FIBER.scope produces independent counters.
    use resonate::cm::fiber::{FiberState, FIBER};

    let parent = FiberState::new("task-1".into(), 1, "task-1".into());
    FIBER
        .scope(parent, async {
            let parent_fence = FIBER.with(|f| f.next_fence_id());
            assert_eq!(parent_fence, "task-1.0");

            // Sibling fiber gets its OWN FiberState — task_id changes for fence
            // namespacing, root_task_id INHERITS (siblings have no own task).
            let child = FiberState::new(parent_fence.clone(), 1, "task-1".into());
            FIBER
                .scope(child, async {
                    let nested = FIBER.with(|f| f.next_fence_id());
                    assert_eq!(
                        nested, "task-1.0.0",
                        "nested fence is positional under parent's"
                    );
                    assert_eq!(
                        FIBER.with(|f| f.root_task_id.clone()),
                        "task-1",
                        "root_task_id inherited so ctx.rpc would suspend the right task"
                    );
                })
                .await;

            // Parent's counter survives untouched by the child scope.
            let parent_next = FIBER.with(|f| f.next_fence_id());
            assert_eq!(parent_next, "task-1.1");
        })
        .await;
}

#[tokio::test]
async fn stub_dispatcher_returns_warn_and_does_not_panic() {
    use resonate::cm::{Runtime, RuntimeConfig};
    use std::sync::Arc;

    let rt = Arc::new(Runtime::new(RuntimeConfig::default()).expect("runtime new"));
    let dispatcher: Arc<dyn resonate::transport::cm::CmDispatcher> = rt.clone();

    // Should warn-and-drop, not panic.
    dispatcher
        .send(
            "wasm-cm://non-existent",
            &serde_json::json!({"name": "test"}),
        )
        .await;
}
