//! Tests of the explicit-ID operation path: `claim_explicit_operation_id`
//! and the `*_at` methods of `DurableContext`.
//!
//! Most tests run a handler through `LocalRunner`. In those tests, a
//! trailing one-second wait that uses a counter ID suspends the first
//! invocation, so the next invocation replays every operation before it.
//! A few tests use `test_context` directly, or suspend on the operation
//! under test instead of a trailing wait.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::builders::wait_for_condition::WaitDecision;
use crate::engine::compute_wire_id_public as wire;
use crate::test_util::{CallbackReply, LocalRunner, TestOperation, TestResult};
use crate::{BoxError, Branch, DurableContext, OperationKind, OperationSubType, ReplayFilterLayer};
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt;

/// A logical ID that no counter produces.
const ID: &str = "order-1";

fn runs() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn explicit(ctx: &DurableContext, method: &'static str, id: &str) -> crate::engine::OperationId {
    ctx.claim_explicit_operation_id(method, id)
}

/// The operation recorded at the logical ID `id`.
fn at<'a, O>(result: &'a TestResult<O>, id: &str) -> &'a TestOperation {
    let wire_id = wire(id);
    let found = result.operations().iter().find(|op| op.id() == wire_id);
    assert!(found.is_some(), "no operation at {id}: {result}");
    found.expect("checked above")
}

/// A step is recorded at the hash of the supplied ID, and the replay
/// returns the record without running the body.
#[tokio::test]
async fn step_runs_under_explicit_id_and_replays() {
    let body_runs = runs();
    let counted = Arc::clone(&body_runs);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "step", ID);
                    let value = ctx
                        .step_at(id, move |_| {
                            counted.fetch_add(1, Ordering::SeqCst);
                            async { Ok(7_u32) }
                        })
                        .name("a")
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(value)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output(), Some(&7));
    assert!(result.invocation_count() >= 2, "{result}");
    assert_eq!(body_runs.load(Ordering::SeqCst), 1, "the body runs once");
    let op = at(&result, ID);
    assert_eq!(op.kind(), OperationKind::Step);
    assert_eq!(op.name(), Some("a"));
    assert_eq!(op.parent_id(), None);
    // The tail wait is the first counter operation: the explicit call did
    // not advance the counter.
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// The wait suspends the first invocation, and the replay finds it at the
/// supplied ID.
#[tokio::test]
async fn wait_runs_under_explicit_id_and_replays() {
    let after = runs();
    let counted = Arc::clone(&after);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "wait", ID);
                    ctx.wait_at(id, Duration::from_secs(1)).name("a").await?;
                    ctx.step(move |_| {
                        counted.fetch_add(1, Ordering::SeqCst);
                        async { Ok(()) }
                    })
                    .name("after")
                    .await?;
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2, "{result}");
    assert_eq!(after.load(Ordering::SeqCst), 1);
    assert_eq!(at(&result, ID).kind(), OperationKind::Wait);
    assert_eq!(at(&result, "1").name(), Some("after"));
}

/// An invoke under an explicit ID calls its target once.
#[tokio::test]
async fn invoke_runs_under_explicit_id_and_replays() {
    let target_runs = runs();
    let counted = Arc::clone(&target_runs);
    let result = LocalRunner::new()
        .register_function("target", move |n: u32| {
            counted.fetch_add(1, Ordering::SeqCst);
            async move { Ok::<_, BoxError>(n + 1) }
        })
        .run(
            |(): (), ctx: DurableContext| async move {
                let id = explicit(&ctx, "invoke", ID);
                let value = ctx
                    .invoke_at::<u32, _>(id, "target".to_owned(), 1_u32)
                    .name("a")
                    .await?;
                ctx.wait(Duration::from_secs(1)).name("tail").await?;
                Ok::<_, BoxError>(value)
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output(), Some(&2));
    assert_eq!(target_runs.load(Ordering::SeqCst), 1);
    assert_eq!(at(&result, ID).kind(), OperationKind::ChainedInvoke);
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// The check runs until the condition holds, and a replay does not run it
/// again.
#[tokio::test]
async fn wait_for_condition_runs_under_explicit_id_and_replays() {
    let checks = runs();
    let counted = Arc::clone(&checks);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "wait_for_condition", ID);
                    let value = ctx
                        .wait_for_condition_at(
                            id,
                            move |_step, state: u32| {
                                counted.fetch_add(1, Ordering::SeqCst);
                                async move { Ok(state + 1) }
                            },
                            0_u32,
                        )
                        .wait_strategy_fn(|state: u32, _attempt| {
                            if state >= 2 {
                                WaitDecision::complete()
                            } else {
                                WaitDecision::continue_with(Duration::from_secs(1))
                            }
                        })
                        .name("a")
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(value)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output(), Some(&2));
    assert_eq!(checks.load(Ordering::SeqCst), 2, "no check on replay");
    assert_eq!(at(&result, ID).kind(), OperationKind::Step);
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// A child context under an explicit ID. The child's own operations have
/// IDs under the supplied ID.
#[tokio::test]
async fn child_runs_under_explicit_id_and_replays() {
    let body_runs = runs();
    let counted = Arc::clone(&body_runs);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "run_in_child_context", ID);
                    let value = ctx
                        .run_in_child_context_at(id, move |child| async move {
                            let v = child
                                .step(move |_| {
                                    counted.fetch_add(1, Ordering::SeqCst);
                                    async { Ok(5_u32) }
                                })
                                .name("inner")
                                .await?;
                            Ok(v)
                        })
                        .name("a")
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(value)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output(), Some(&5));
    assert_eq!(body_runs.load(Ordering::SeqCst), 1, "the body runs once");
    let child = at(&result, ID);
    assert_eq!(child.kind(), OperationKind::Context);
    assert_eq!(child.sub_type(), Some("RunInChildContext"));
    let inner = at(&result, &format!("{ID}-1"));
    assert_eq!(inner.parent_id(), Some(child.id()));
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// The map container has the supplied ID, and each item has the ID a
/// native map gives its item.
#[tokio::test]
async fn map_container_takes_explicit_id_and_items_keep_counter_ids() {
    let item_runs = runs();
    let counted = Arc::clone(&item_runs);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "map", ID);
                    let values = ctx
                        .map_at(id, vec![10_u32, 20], move |_c, n, _i| {
                            counted.fetch_add(1, Ordering::SeqCst);
                            async move { Ok(n + 1) }
                        })
                        .name("a")
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(values)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output(), Some(&vec![11, 21]));
    assert_eq!(item_runs.load(Ordering::SeqCst), 2, "items run once");
    let container = at(&result, ID);
    assert_eq!(container.sub_type(), Some("Map"));
    for n in 1..=2 {
        let item = at(&result, &format!("{ID}-{n}"));
        assert_eq!(item.parent_id(), Some(container.id()));
    }
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// The parallel container has the supplied ID, and each branch has the ID
/// a native parallel gives its branch.
#[tokio::test]
async fn parallel_container_takes_explicit_id_and_branches_keep_counter_ids() {
    let branch_runs = runs();
    let counted = Arc::clone(&branch_runs);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "parallel", ID);
                    let (c0, c1) = (Arc::clone(&counted), counted);
                    let values = ctx
                        .parallel_at(
                            id,
                            vec![
                                Branch::new("b0", move |_c| async move {
                                    c0.fetch_add(1, Ordering::SeqCst);
                                    Ok(1_u32)
                                }),
                                Branch::new("b1", move |_c| async move {
                                    c1.fetch_add(1, Ordering::SeqCst);
                                    Ok(2_u32)
                                }),
                            ],
                        )
                        .name("a")
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(values)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output(), Some(&vec![1, 2]));
    assert_eq!(branch_runs.load(Ordering::SeqCst), 2, "branches run once");
    let container = at(&result, ID);
    assert_eq!(container.sub_type(), Some("Parallel"));
    for (n, name) in [(1, "b0"), (2, "b1")] {
        let branch = at(&result, &format!("{ID}-{n}"));
        assert_eq!(branch.name(), Some(name));
        assert_eq!(branch.parent_id(), Some(container.id()));
    }
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// A create-callback under an explicit ID.
#[tokio::test]
async fn create_callback_runs_under_explicit_id() {
    let result = LocalRunner::new()
        .callback(CallbackReply::success(&"ok").expect("encodes"))
        .run(
            |(): (), ctx: DurableContext| async move {
                let id = explicit(&ctx, "create_callback", ID);
                let cb = ctx.create_callback_at::<String>(id).name("a").await?;
                let value = cb.result().await?;
                ctx.wait(Duration::from_secs(1)).name("tail").await?;
                Ok::<_, BoxError>(value)
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output().map(String::as_str), Some("ok"));
    assert_eq!(at(&result, ID).kind(), OperationKind::Callback);
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// The outer container has the supplied ID, and the inner operations have
/// the two-level wait-for-callback shape.
#[tokio::test]
async fn callback_outer_container_takes_explicit_id_with_native_inner_shape() {
    let submitter_runs = runs();
    let counted = Arc::clone(&submitter_runs);
    let result = LocalRunner::new()
        .callback(CallbackReply::success(&"approved").expect("encodes"))
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "callback", ID);
                    let value = ctx
                        .callback_at::<String, _>(id, "a", move |_step, _cb_id| {
                            counted.fetch_add(1, Ordering::SeqCst);
                            async { Ok(()) }
                        })
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(value)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output().map(String::as_str), Some("approved"));
    assert_eq!(submitter_runs.load(Ordering::SeqCst), 1, "no rerun");

    let outer = at(&result, ID);
    assert_eq!(outer.kind(), OperationKind::Context);
    assert_eq!(outer.sub_type(), Some("Callback"));
    assert_eq!(outer.name(), Some("a"));
    assert_eq!(outer.parent_id(), None);

    let inner = at(&result, &format!("{ID}-1"));
    assert_eq!(inner.kind(), OperationKind::Context);
    assert_eq!(inner.sub_type(), Some("WaitForCallback"));
    assert_eq!(inner.name(), Some("a"));
    assert_eq!(inner.parent_id(), Some(outer.id()));

    let callback = at(&result, &format!("{ID}-1-1"));
    assert_eq!(callback.kind(), OperationKind::Callback);
    assert_eq!(callback.name(), None, "the inner callback has no name");
    assert_eq!(callback.parent_id(), Some(inner.id()));

    let submitter = at(&result, &format!("{ID}-1-2"));
    assert_eq!(submitter.kind(), OperationKind::Step);
    assert_eq!(submitter.parent_id(), Some(inner.id()));
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// Operations that follow an explicit-ID operation get the counter IDs
/// they get without it, whatever the explicit operation is.
#[tokio::test]
async fn explicit_ids_do_not_advance_the_counter() {
    let result = LocalRunner::new()
        .run(
            |(): (), ctx: DurableContext| async move {
                ctx.step(|_| async { Ok(()) }).name("s1").await?;
                let id = explicit(&ctx, "step", "x-1");
                ctx.step_at(id, |_| async { Ok(()) }).name("x1").await?;
                let id = explicit(&ctx, "map", "x-2");
                ctx.map_at(id, vec![1_u32], |_c, _n, _i| async { Ok(()) })
                    .name("x2")
                    .await?;
                ctx.step(|_| async { Ok(()) }).name("s2").await?;
                ctx.wait(Duration::from_secs(1)).name("tail").await?;
                Ok::<_, BoxError>(())
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(at(&result, "1").name(), Some("s1"));
    assert_eq!(at(&result, "2").name(), Some("s2"));
    assert_eq!(at(&result, "3").name(), Some("tail"));
}

/// Two explicit-ID steps finish in reverse order on the first run. The
/// handler awaits them in the other order on the replay. Both runs return
/// the same results.
#[tokio::test]
async fn reverse_completion_order_returns_the_same_results() {
    let invocation = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&invocation);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let first_run = seen.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    let slow_id = explicit(&ctx, "step", "x-slow");
                    let fast_id = explicit(&ctx, "step", "x-fast");
                    let slow = ctx
                        .step_at(slow_id, |_| async {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            Ok("slow".to_owned())
                        })
                        .name("slow")
                        .spawn();
                    let fast = ctx
                        .step_at(fast_id, |_| async { Ok("fast".to_owned()) })
                        .name("fast")
                        .spawn();
                    let (slow, fast) = if first_run {
                        let fast = fast.await?;
                        (slow.await?, fast)
                    } else {
                        let slow = slow.await?;
                        (slow, fast.await?)
                    };
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>((slow, fast))
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert!(result.invocation_count() >= 2, "{result}");
    assert_eq!(
        result.output(),
        Some(&("slow".to_owned(), "fast".to_owned()))
    );
    assert_eq!(at(&result, "x-slow").result(), Some("\"slow\""));
    assert_eq!(at(&result, "x-fast").result(), Some("\"fast\""));
}

/// A replay that claims a different name for an explicit ID fails as
/// non-deterministic: the identity check applies to explicit IDs.
#[tokio::test]
async fn replay_identity_checks_apply_to_explicit_ids() {
    let invocation = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&invocation);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let first_run = seen.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    let id = explicit(&ctx, "step", ID);
                    let name = if first_run { "a" } else { "renamed" };
                    ctx.step_at(id, |_| async { Ok(()) }).name(name).await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_failure(), "{result}");
    assert_eq!(result.error_type(), Some("NonDeterministicExecutionError"));
}

/// The explicit claim runs the context usage checks of a counter claim,
/// and the counter stays where it was.
#[test]
fn explicit_claim_checks_ownership_and_leaves_the_counter() {
    let ctx = DurableContext::test_context();
    let id = ctx.claim_explicit_operation_id("step", "x-1");
    assert_eq!(id.positional(), "x-1");
    assert_eq!(id.wire(), wire("x-1"));
    assert!(ctx.coordinator().fatal_error().is_none());
    assert_eq!(ctx.mint_id().positional(), "1", "the counter did not move");

    std::thread::scope(|scope| {
        scope
            .spawn(|| ctx.claim_explicit_operation_id("step", "x-2"))
            .join()
            .expect("the claim does not panic")
    });
    let fatal = ctx.coordinator().fatal_error().expect("fatal recorded");
    assert_eq!(fatal.error_type, "Error");
}

// Replay identity checks

/// Runs `body` on two invocations. The first invocation passes the name
/// `"a"` and suspends on the trailing wait. The replay passes `"b"`. The
/// replay must fail as non-deterministic.
macro_rules! name_mismatch_test {
    ($test:ident, |$ctx:ident, $id:ident, $name:ident| $body:expr) => {
        #[tokio::test]
        async fn $test() {
            let invocation = Arc::new(AtomicUsize::new(0));
            let seen = Arc::clone(&invocation);
            let result = LocalRunner::new()
                .register_function("target", |n: u32| async move { Ok::<_, BoxError>(n + 1) })
                .callback(CallbackReply::success(&"ok").expect("encodes"))
                .run(
                    move |(): (), $ctx: DurableContext| {
                        let first_run = seen.fetch_add(1, Ordering::SeqCst) == 0;
                        async move {
                            let $name = if first_run { "a" } else { "b" };
                            let $id = explicit(&$ctx, "op", ID);
                            $body;
                            $ctx.wait(Duration::from_secs(1)).name("tail").await?;
                            Ok::<_, BoxError>(())
                        }
                    },
                    (),
                )
                .await
                .expect("runner");
            assert!(result.is_failure(), "{result}");
            assert_eq!(result.error_type(), Some("NonDeterministicExecutionError"));
        }
    };
}

name_mismatch_test!(wait_name_mismatch_fails_replay, |ctx, id, name| {
    ctx.wait_at(id, Duration::from_secs(1)).name(name).await?;
});
name_mismatch_test!(invoke_name_mismatch_fails_replay, |ctx, id, name| {
    ctx.invoke_at::<u32, _>(id, "target".to_owned(), 1_u32)
        .name(name)
        .await?;
});
name_mismatch_test!(
    wait_for_condition_name_mismatch_fails_replay,
    |ctx, id, name| {
        ctx.wait_for_condition_at(id, |_step, state: u32| async move { Ok(state + 1) }, 0_u32)
            .wait_strategy_fn(|_state: u32, _attempt| WaitDecision::complete())
            .name(name)
            .await?;
    }
);
name_mismatch_test!(child_name_mismatch_fails_replay, |ctx, id, name| {
    ctx.run_in_child_context_at(id, |_child| async move { Ok(1_u32) })
        .name(name)
        .await?;
});
name_mismatch_test!(map_name_mismatch_fails_replay, |ctx, id, name| {
    ctx.map_at(id, vec![1_u32], |_c, n, _i| async move { Ok(n) })
        .name(name)
        .await?;
});
name_mismatch_test!(parallel_name_mismatch_fails_replay, |ctx, id, name| {
    ctx.parallel_at(id, vec![Branch::new("b0", |_c| async move { Ok(1_u32) })])
        .name(name)
        .await?;
});
name_mismatch_test!(
    create_callback_name_mismatch_fails_replay,
    |ctx, id, name| {
        let cb = ctx.create_callback_at::<String>(id).name(name).await?;
        cb.result().await?;
    }
);
name_mismatch_test!(
    wait_for_callback_name_mismatch_fails_replay,
    |ctx, id, name| {
        ctx.wait_for_callback_at::<String, _>(id, |_s, _cb| async { Ok(()) })
            .name(name)
            .await?;
    }
);
name_mismatch_test!(callback_name_mismatch_fails_replay, |ctx, id, name| {
    ctx.callback_at::<String, _>(id, name, |_s, _cb| async { Ok(()) })
        .await?;
});

/// A replay that runs a different operation type at an explicit ID fails
/// as non-deterministic.
#[tokio::test]
async fn replay_type_mismatch_fails_at_explicit_id() {
    let invocation = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&invocation);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let first_run = seen.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    let id = explicit(&ctx, "op", ID);
                    if first_run {
                        ctx.step_at(id, |_| async { Ok(()) }).name("a").await?;
                    } else {
                        ctx.wait_at(id, Duration::from_secs(1)).name("a").await?;
                    }
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_failure(), "{result}");
    assert_eq!(result.error_type(), Some("NonDeterministicExecutionError"));
}

/// A replay that runs a different subtype at an explicit ID fails as
/// non-deterministic.
#[tokio::test]
async fn replay_subtype_mismatch_fails_at_explicit_id() {
    let invocation = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&invocation);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let first_run = seen.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    let id = explicit(&ctx, "op", ID);
                    let sub_type =
                        OperationSubType::new(if first_run { "Payment" } else { "Refund" })?;
                    ctx.step_at(id, |_| async { Ok(()) })
                        .name("a")
                        .sub_type(sub_type)
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_failure(), "{result}");
    assert_eq!(result.error_type(), Some("NonDeterministicExecutionError"));
}

// Callbacks

/// A direct `wait_for_callback_at` keeps the native inner shape under the
/// explicit ID and replays.
#[tokio::test]
async fn wait_for_callback_at_runs_under_explicit_id_and_replays() {
    let submitter_runs = runs();
    let counted = Arc::clone(&submitter_runs);
    let result = LocalRunner::new()
        .callback(CallbackReply::success(&"ok").expect("encodes"))
        .run(
            move |(): (), ctx: DurableContext| {
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "wait_for_callback", ID);
                    let value = ctx
                        .wait_for_callback_at::<String, _>(id, move |_step, _cb| {
                            counted.fetch_add(1, Ordering::SeqCst);
                            async { Ok(()) }
                        })
                        .name("a")
                        .await?;
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(value)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output().map(String::as_str), Some("ok"));
    assert_eq!(submitter_runs.load(Ordering::SeqCst), 1, "no rerun");
    let outer = at(&result, ID);
    assert_eq!(outer.sub_type(), Some("WaitForCallback"));
    assert_eq!(
        at(&result, &format!("{ID}-1")).kind(),
        OperationKind::Callback
    );
    assert_eq!(at(&result, &format!("{ID}-2")).kind(), OperationKind::Step);
    assert_eq!(at(&result, "1").name(), Some("tail"));
}

/// What a callback failure looks like to the handler: the callback error
/// kind. The operation ID inside the source differs by design.
type Seen = String;

/// Runs a failing callback through `which` (0: native `wait_for_callback`,
/// 1: `wait_for_callback_at`, 2: `callback_at`) and returns what each
/// invocation saw. The trailing wait forces a replay, so the second entry
/// is the replayed failure.
async fn callback_failure(which: u8, reply: CallbackReply, submitter_fails: bool) -> Vec<Seen> {
    let seen: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let result = LocalRunner::new()
        .callback(reply)
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                async move {
                    let submit = move |_step: crate::StepContext, _cb: String| async move {
                        if submitter_fails {
                            Err::<(), BoxError>("submit failed".into())
                        } else {
                            Ok(())
                        }
                    };
                    let outcome = match which {
                        0 => ctx.wait_for_callback::<String>(submit).name("a").await,
                        1 => {
                            let id = explicit(&ctx, "wait_for_callback", ID);
                            ctx.wait_for_callback_at::<String, _>(id, submit)
                                .name("a")
                                .await
                        }
                        _ => {
                            let id = explicit(&ctx, "callback", ID);
                            ctx.callback_at::<String, _>(id, "a", submit).await
                        }
                    };
                    let Err(err) = outcome else {
                        return Err("the callback must fail".into());
                    };
                    let kind = match err.kind() {
                        crate::OperationErrorKind::Callback(callback) => {
                            format!("{:?}", callback.kind())
                        }
                        other => format!("not a callback error: {other:?}"),
                    };
                    sink.lock().expect("not poisoned").push(kind);
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    let seen = seen.lock().expect("not poisoned").clone();
    assert!(seen.len() >= 2, "live and replayed views: {seen:?}");
    seen
}

/// The explicit forms return the error of a native `wait_for_callback`,
/// live and on replay.
async fn assert_native_callback_error(reply: impl Fn() -> CallbackReply, submitter_fails: bool) {
    let native = callback_failure(0, reply(), submitter_fails).await;
    for which in [1, 2] {
        let explicit = callback_failure(which, reply(), submitter_fails).await;
        assert_eq!(explicit, native, "form {which}");
    }
    assert!(
        native.windows(2).all(|pair| pair.first() == pair.last()),
        "live equals replay: {native:?}"
    );
}

#[tokio::test]
async fn callback_external_failure_matches_native_error() {
    assert_native_callback_error(
        || CallbackReply::failure(crate::test_util::CallbackFailure::new("Declined", "no")),
        false,
    )
    .await;
}

#[tokio::test]
async fn callback_timeout_matches_native_error() {
    assert_native_callback_error(CallbackReply::timeout, false).await;
}

#[tokio::test]
async fn callback_submitter_failure_matches_native_error() {
    assert_native_callback_error(|| CallbackReply::success(&"ok").expect("encodes"), true).await;
}

#[tokio::test]
async fn callback_deserialization_failure_matches_native_error() {
    assert_native_callback_error(|| CallbackReply::success(&123_u32).expect("encodes"), false)
        .await;
}

// Replay mode

/// A shared byte buffer that the capture subscriber writes to.
type Buffer = Arc<Mutex<Vec<u8>>>;

#[derive(Clone)]
struct CaptureWriter(Buffer);

impl std::io::Write for CaptureWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Ok(mut inner) = self.0.lock() {
            inner.extend_from_slice(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureWriter {
    type Writer = CaptureWriter;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Installs a subscriber that returns the records the replay filter lets
/// through, and every record.
fn capture() -> (Buffer, Buffer, tracing::subscriber::DefaultGuard) {
    let filtered = Arc::new(Mutex::new(Vec::new()));
    let all = Arc::new(Mutex::new(Vec::new()));
    let filtered_layer = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(CaptureWriter(Arc::clone(&filtered)))
        .with_filter(ReplayFilterLayer::new());
    let all_layer = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(CaptureWriter(Arc::clone(&all)));
    let subscriber = tracing_subscriber::registry()
        .with(filtered_layer)
        .with(all_layer);
    let guard = test_tracing::install_test_subscriber(subscriber);
    (filtered, all, guard)
}

fn text(buffer: &Buffer) -> String {
    String::from_utf8_lossy(&buffer.lock().expect("not poisoned")).to_string()
}

/// A root whose only operation is an explicit-ID wait enters replay when
/// it claims that ID, not at body entry. The root's counter has no record
/// for the explicit operation, so its entry stays live on both
/// invocations. Public callers cannot create such a context: explicit IDs
/// are reachable only through SDK-internal containers.
#[tokio::test]
async fn explicit_only_root_enters_replay_at_the_first_explicit_claim() {
    let (filtered, all, _guard) = capture();
    let entries = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&entries);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                async move {
                    sink.lock().expect("not poisoned").push(ctx.is_replaying());
                    tracing::info!("marker-before-explicit");
                    let id = explicit(&ctx, "wait", ID);
                    ctx.wait_at(id, Duration::from_secs(1)).name("a").await?;
                    sink.lock().expect("not poisoned").push(ctx.is_replaying());
                    tracing::info!("marker-after-explicit");
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2, "{result}");
    // Entry is live on both invocations. The explicit claim finds its own
    // record on the second invocation and turns replay on.
    assert_eq!(*entries.lock().expect("not poisoned"), [false, false, true]);
    let output = text(&filtered);
    assert_eq!(output.matches("marker-before-explicit").count(), 2);
    // Only the resumed invocation reaches this line, and replay hides it.
    assert_eq!(output.matches("marker-after-explicit").count(), 0);
    let everything = text(&all);
    assert_eq!(everything.matches("execution_started").count(), 2);
    assert_eq!(everything.matches("execution_resumed").count(), 0);
}

/// A virtual child writes its inner records directly under the enclosing
/// context. A handler that uses only native operations must keep the
/// counter-only replay behavior: the entry flag stays live on resume, the
/// entry log repeats, and both invocations report a start.
#[tokio::test]
async fn virtual_child_keeps_native_replay_behavior() {
    let (filtered, all, _guard) = capture();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&observed);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                async move {
                    let mut flags = vec![("entry", ctx.is_replaying())];
                    tracing::info!("marker-virtual-entry");
                    ctx.run_in_child_context(|child| async move {
                        child
                            .step(|_| async { Ok(1_u32) })
                            .name("virtual-inner")
                            .await?;
                        Ok::<_, BoxError>(())
                    })
                    .name("virtual")
                    .virtual_context()
                    .await?;
                    flags.push(("after-virtual", ctx.is_replaying()));
                    tracing::info!("marker-after-virtual");
                    ctx.wait(Duration::from_secs(1)).name("tail").await?;
                    sink.lock().expect("not poisoned").push(flags);
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2, "{result}");
    assert_eq!(
        *observed.lock().expect("not poisoned"),
        [vec![("entry", false), ("after-virtual", true)]]
    );
    let output = text(&filtered);
    assert_eq!(output.matches("marker-virtual-entry").count(), 2);
    assert_eq!(output.matches("marker-after-virtual").count(), 1);
    let everything = text(&all);
    assert_eq!(everything.matches("execution_started").count(), 2);
    assert_eq!(everything.matches("execution_resumed").count(), 0);
}

/// A virtual child whose own wait suspends the first invocation also keeps
/// the counter-only replay mode on the resume, without a later counter
/// operation that would hide the descendant records.
#[tokio::test]
async fn virtual_child_without_tail_wait_keeps_native_replay_mode() {
    let (_filtered, _all, _guard) = capture();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&observed);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                async move {
                    let mut flags = vec![("entry", ctx.is_replaying())];
                    ctx.run_in_child_context(|child| async move {
                        child
                            .wait(Duration::from_secs(1))
                            .name("inner-wait")
                            .await?;
                        Ok::<_, BoxError>(())
                    })
                    .name("virtual")
                    .virtual_context()
                    .await?;
                    flags.push(("after-virtual", ctx.is_replaying()));
                    sink.lock().expect("not poisoned").push(flags);
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2, "{result}");
    assert_eq!(
        *observed.lock().expect("not poisoned"),
        [vec![("entry", false), ("after-virtual", false)]]
    );
}

/// An explicit-ID wait sits between a checkpointed counter step and a
/// counter step that is new on the resumed invocation. The counter's
/// replay state is unaffected by the explicit record: it ends after the
/// checkpointed step. The explicit claim then turns replay on from its own
/// record, and the next counter claim returns to the counter rule.
#[tokio::test]
async fn explicit_operation_between_replayed_and_new_normal_operations() {
    let (filtered, _all, _guard) = capture();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&observed);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                async move {
                    let mut flags = vec![ctx.is_replaying()];
                    tracing::info!("marker-1-before-first-step");
                    ctx.step(|_| async { Ok(()) }).name("first").await?;
                    flags.push(ctx.is_replaying());
                    tracing::info!("marker-2-after-first-step");
                    let id = explicit(&ctx, "wait", ID);
                    ctx.wait_at(id, Duration::from_secs(1)).name("a").await?;
                    flags.push(ctx.is_replaying());
                    tracing::info!("marker-3-after-explicit");
                    ctx.step(|_| async { Ok(()) }).name("second").await?;
                    flags.push(ctx.is_replaying());
                    sink.lock().expect("not poisoned").push(flags);
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2, "{result}");
    let observed = observed.lock().expect("not poisoned").clone();
    // Only the second invocation reaches the end of the handler. Its flags
    // are: true at entry, false after the first step because the next
    // counter ID has no record, true after the explicit claim found its
    // own record, then false after the next counter claim.
    assert_eq!(observed, [vec![true, false, true, false]]);
    let output = text(&filtered);
    assert_eq!(output.matches("marker-1-before-first-step").count(), 1);
    assert_eq!(output.matches("marker-2-after-first-step").count(), 2);
    // Only the resumed invocation reaches this line, and replay hides it.
    assert_eq!(output.matches("marker-3-after-explicit").count(), 0);
    assert_eq!(at(&result, "2").name(), Some("second"));
}

// Explicit-only containers

#[derive(Clone, Default)]
struct ReplayHooks {
    events: Arc<Mutex<Vec<String>>>,
    invocations: Arc<AtomicUsize>,
}

struct ReplayInstance {
    invocation: usize,
    events: Arc<Mutex<Vec<String>>>,
}

fn record_container(
    events: &Arc<Mutex<Vec<String>>>,
    invocation: usize,
    hook: &str,
    info: &crate::plugin::OperationInfo,
) {
    if info.name() == Some("explicit-container") {
        events.lock().expect("not poisoned").push(format!(
            "inv={invocation} hook={hook} replay={} status={:?}",
            info.is_replay(),
            info.status(),
        ));
    }
}

impl crate::plugin::PluginFactory for ReplayHooks {
    fn create_plugin(
        &self,
        _info: &crate::plugin::InvocationInfo,
    ) -> Result<Option<Box<dyn crate::plugin::Plugin>>, BoxError> {
        let invocation = self.invocations.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(Some(Box::new(ReplayInstance {
            invocation,
            events: Arc::clone(&self.events),
        })))
    }
}

impl crate::plugin::Plugin for ReplayInstance {
    fn on_operation_start(&self, info: &crate::plugin::OperationInfo) -> crate::plugin::HookWork {
        record_container(&self.events, self.invocation, "start", info);
        Ok(None)
    }

    fn on_operation_end(&self, info: &crate::plugin::OperationInfo) -> crate::plugin::HookWork {
        record_container(&self.events, self.invocation, "end", info);
        Ok(None)
    }

    fn on_user_function_start(
        &self,
        info: &crate::plugin::OperationInfo,
    ) -> crate::plugin::HookWork {
        record_container(&self.events, self.invocation, "fn-start", info);
        Ok(None)
    }

    fn on_user_function_end(
        &self,
        info: &crate::plugin::OperationInfo,
        _outcome: Result<(), &crate::WireError>,
    ) -> crate::plugin::HookWork {
        record_container(&self.events, self.invocation, "fn-end", info);
        Ok(None)
    }
}

/// A container whose body holds only explicit-ID operations enters replay
/// at body entry when its own record already existed. The entry log is
/// hidden on the resumed invocation, and the user-function hooks report
/// replay.
#[tokio::test]
async fn explicit_only_container_replays_at_body_entry() {
    let (filtered, _all, _guard) = capture();
    let hooks = ReplayHooks::default();
    let events = Arc::clone(&hooks.events);
    let entries = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&entries);
    let inner_runs = runs();
    let counted = Arc::clone(&inner_runs);
    let options = crate::Options::builder()
        .plugin(hooks)
        .build()
        .expect("valid");
    let result = LocalRunner::new()
        .options(options)
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                let counted = Arc::clone(&counted);
                async move {
                    let id = explicit(&ctx, "run_in_child_context", ID);
                    ctx.run_in_child_context_at(id, move |child| {
                        let sink = Arc::clone(&sink);
                        let counted = Arc::clone(&counted);
                        async move {
                            sink.lock()
                                .expect("not poisoned")
                                .push(child.is_replaying());
                            tracing::info!("explicit-container-entry");
                            let step_id = explicit(&child, "step", "inner");
                            child
                                .step_at(step_id, move |_| {
                                    counted.fetch_add(1, Ordering::SeqCst);
                                    async { Ok(7_u32) }
                                })
                                .name("inner")
                                .await?;
                            let wait_id = explicit(&child, "wait", "inner-wait");
                            child
                                .wait_at(wait_id, Duration::from_secs(1))
                                .name("inner-wait")
                                .await?;
                            Ok::<_, BoxError>(())
                        }
                    })
                    .name("explicit-container")
                    .replay_from_own_record()
                    .await?;
                    Ok::<_, BoxError>(())
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2, "{result}");
    assert_eq!(*entries.lock().expect("not poisoned"), [false, true]);
    assert_eq!(inner_runs.load(Ordering::SeqCst), 1, "the body runs once");
    let output = text(&filtered);
    assert_eq!(output.matches("explicit-container-entry").count(), 1);
    let events = events.lock().expect("not poisoned").clone();
    let expected = [
        "inv=1 hook=start replay=false",
        "inv=1 hook=fn-start replay=false",
        "inv=2 hook=start replay=true",
        "inv=2 hook=fn-start replay=true",
        "inv=2 hook=fn-end replay=true",
        "inv=2 hook=end replay=false",
    ];
    assert_eq!(events.len(), expected.len(), "{events:#?}");
    for (event, prefix) in events.iter().zip(expected) {
        assert!(
            event.starts_with(prefix),
            "expected {prefix:?}, got {event:?}"
        );
    }
}

/// An explicit ID that is also a counter path is claimed by that ID. It
/// replays from its own record and leaves the counter for later counter
/// claims.
#[tokio::test]
async fn explicit_id_equal_to_counter_path_replays_from_its_own_record() {
    let (filtered, _all, _guard) = capture();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&observed);
    let body_runs = runs();
    let counted = Arc::clone(&body_runs);
    let result = LocalRunner::new()
        .run(
            move |(): (), ctx: DurableContext| {
                let sink = Arc::clone(&sink);
                let counted = Arc::clone(&counted);
                async move {
                    let mut flags = vec![ctx.is_replaying()];
                    let id = explicit(&ctx, "wait", "1-1");
                    tracing::info!("counter-path-before-wait");
                    ctx.wait_at(id, Duration::from_secs(1)).name("a").await?;
                    flags.push(ctx.is_replaying());
                    let value = ctx
                        .step(move |_| {
                            counted.fetch_add(1, Ordering::SeqCst);
                            async { Ok(7_u32) }
                        })
                        .name("counter")
                        .await?;
                    flags.push(ctx.is_replaying());
                    sink.lock().expect("not poisoned").push(flags);
                    Ok::<_, BoxError>(value)
                }
            },
            (),
        )
        .await
        .expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.invocation_count(), 2, "{result}");
    assert_eq!(result.output(), Some(&7));
    assert_eq!(body_runs.load(Ordering::SeqCst), 1);
    // The root entry follows the counter, which has no record yet. The
    // explicit claim finds its own record, and the counter claim then
    // returns to the counter rule.
    assert_eq!(
        *observed.lock().expect("not poisoned"),
        [vec![false, true, false]]
    );
    assert_eq!(at(&result, "1-1").kind(), OperationKind::Wait);
    assert_eq!(at(&result, "1").name(), Some("counter"));
    let output = text(&filtered);
    assert_eq!(output.matches("counter-path-before-wait").count(), 1);
}

#[derive(Clone, Default)]
struct CallbackReplayHooks {
    events: Arc<Mutex<Vec<String>>>,
    invocations: Arc<AtomicUsize>,
}

struct CallbackReplayInstance {
    invocation: usize,
    events: Arc<Mutex<Vec<String>>>,
}

impl crate::plugin::PluginFactory for CallbackReplayHooks {
    fn create_plugin(
        &self,
        _info: &crate::plugin::InvocationInfo,
    ) -> Result<Option<Box<dyn crate::plugin::Plugin>>, BoxError> {
        let invocation = self.invocations.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(Some(Box::new(CallbackReplayInstance {
            invocation,
            events: Arc::clone(&self.events),
        })))
    }
}

impl crate::plugin::Plugin for CallbackReplayInstance {
    fn on_operation_start(&self, info: &crate::plugin::OperationInfo) -> crate::plugin::HookWork {
        self.events.lock().expect("not poisoned").push(format!(
            "inv={} hook=start sub={:?} replay={} status={:?}",
            self.invocation,
            info.sub_type(),
            info.is_replay(),
            info.status(),
        ));
        Ok(None)
    }

    fn on_operation_end(&self, info: &crate::plugin::OperationInfo) -> crate::plugin::HookWork {
        self.events.lock().expect("not poisoned").push(format!(
            "inv={} hook=end sub={:?} replay={} status={:?}",
            self.invocation,
            info.sub_type(),
            info.is_replay(),
            info.status(),
        ));
        Ok(None)
    }

    fn on_user_function_start(
        &self,
        info: &crate::plugin::OperationInfo,
    ) -> crate::plugin::HookWork {
        self.events.lock().expect("not poisoned").push(format!(
            "inv={} hook=fn-start sub={:?} replay={} status={:?}",
            self.invocation,
            info.sub_type(),
            info.is_replay(),
            info.status(),
        ));
        Ok(None)
    }

    fn on_user_function_end(
        &self,
        info: &crate::plugin::OperationInfo,
        _outcome: Result<(), &crate::WireError>,
    ) -> crate::plugin::HookWork {
        self.events.lock().expect("not poisoned").push(format!(
            "inv={} hook=fn-end sub={:?} replay={} status={:?}",
            self.invocation,
            info.sub_type(),
            info.is_replay(),
            info.status(),
        ));
        Ok(None)
    }
}

#[tokio::test]
async fn callback_container_replays_at_body_entry() {
    use crate::test_util::WaitingStatus;

    let hooks = CallbackReplayHooks::default();
    let events = Arc::clone(&hooks.events);
    let options = crate::Options::builder()
        .plugin(hooks)
        .build()
        .expect("valid");
    let run = LocalRunner::new().options(options).run(
        |(): (), ctx: DurableContext| async move {
            let id = explicit(&ctx, "callback", "cb-1");
            let value = ctx
                .callback_at::<String, _>(id, "cb", |_step, _cb_id| async { Ok(()) })
                .await?;
            Ok::<_, BoxError>(value)
        },
        (),
    );
    let outer = run.operation_by_name_and_index("cb", 0);
    outer
        .wait_for_data(WaitingStatus::Started)
        .await
        .expect("started");
    run.pause().await.expect("paused");
    run.resume().await.expect("resumed");
    let inner = run.operation_by_name_and_index("cb", 1);
    inner
        .wait_for_data(WaitingStatus::Submitted)
        .await
        .expect("submitted");
    inner
        .send_callback(CallbackReply::success(&"ok").expect("encodes"))
        .await
        .expect("sent");
    let result = run.await.expect("runner");
    assert!(result.is_success(), "{result}");
    assert_eq!(result.output().map(String::as_str), Some("ok"));
    let events = events.lock().expect("not poisoned").clone();
    assert!(
        events.iter().any(
            |event| event.starts_with("inv=2 hook=fn-start sub=Some(\"Callback\") replay=true")
        ),
        "{events:#?}"
    );
}
