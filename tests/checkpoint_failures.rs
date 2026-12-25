//! Checkpoint write failures unwind the handler, never surface to it
//! (issue #43).
//!
//! Drives handlers through [`LocalRunner`] with injected checkpoint
//! failures and asserts the three acceptance tests the issue names:
//! - a step whose result the service permanently rejects fails the
//!   execution after ONE body execution, not at the execution timeout;
//! - a handler that wraps a step in a catch cannot observe a checkpoint
//!   API failure;
//! - a step whose result fails serialization runs its body exactly once
//!   across an invocation boundary, and replay yields the recorded `FAIL`.
//!
//! Plus the retryable half of the contract: an exhausted transient
//! checkpoint failure fails the INVOCATION (no further writes), the
//! service re-invokes, and the execution converges on the re-run.

#![cfg(feature = "test-util")]
#![expect(clippy::expect_used, clippy::indexing_slicing)] // reason: test assertions

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use aws_durable_execution_sdk as durable;
use durable::OperationStatus;
use durable::test_util::LocalRunner;

/// The wire `ErrorType` of the execution's `FAILED` record after a
/// non-retryable checkpoint failure, as JS records it. The SDK writes no
/// further update for any operation after the failure.
const CHECKPOINT_EXECUTION_FAILED: &str = "CheckpointUnrecoverableExecutionError";

/// How long a step body runs in the split-layout tests. Tokio time is
/// paused there, so it advances only once the runtime is idle: after the
/// step's START request was answered. So the START goes in a request of
/// its own, and the outcome in the next one.
const SLOW_BODY: Duration = Duration::from_millis(1);

/// Issue #43 acceptance test 1: a step whose result the service
/// permanently rejects fails the execution after one body execution, not
/// at the execution timeout.
///
/// The step's START and SUCCEED travel in one request, and
/// `fail_checkpoints_after(0, 1)` permanently rejects it (the
/// oversized-result shape). The old behavior looped: body runs, write
/// rejected, invocation errors, re-invoke, body re-runs: until the
/// execution timeout, side effects firing once per lap. Now the SDK fails
/// the execution in the same invocation and sends nothing more, so the
/// step has no record.
#[tokio::test]
async fn permanently_rejected_result_fails_execution_after_one_body_run() {
    let body_runs = Arc::new(AtomicU32::new(0));
    let body_runs_h = Arc::clone(&body_runs);

    let result = LocalRunner::new()
        .fail_checkpoints_after(0, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let body_runs = Arc::clone(&body_runs_h);
                async move {
                    let out = ctx
                        .step(move |_| {
                            let body_runs = Arc::clone(&body_runs);
                            async move {
                                body_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("rejected-by-service".to_owned())
                            }
                        })
                        .name("permanently-rejected")
                        .await?;
                    Ok::<_, durable::BoxError>(out)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        1,
        "the body must execute exactly once — a permanent rejection must \
         not re-run it once per invocation lap"
    );
    assert_eq!(
        result.invocation_count(),
        1,
        "the execution must die in the invocation that saw the rejection, \
         not spin until the execution timeout"
    );
    assert!(result.is_failure(), "the execution must fail");
    assert_eq!(
        result.error_type(),
        Some(CHECKPOINT_EXECUTION_FAILED),
        "the FAILED envelope carries the unrecoverable-execution type"
    );

    // No terminal FAIL, and no record: the rejected request carried the
    // step's START with its SUCCEED.
    assert!(
        result
            .operations()
            .iter()
            .all(|op| op.name() != Some("permanently-rejected")),
        "{:?}",
        result.operations()
    );
}

/// Issue #43 acceptance test 2: a handler that wraps a step in a catch
/// cannot observe a checkpoint API failure.
///
/// The request carrying the step's START and SUCCEED is permanently
/// rejected. Pre-#43 the failure
/// surfaced as a catchable `OperationError`, letting the handler branch on
/// a decision no checkpoint records (replay divergence). Now the handler
/// future is dropped at the await point, neither the catch branch nor any
/// code after the step runs, and the execution fails.
#[tokio::test]
async fn catch_cannot_observe_checkpoint_api_failure() {
    let caught = Arc::new(AtomicU32::new(0));
    let caught_h = Arc::clone(&caught);
    let after_step = Arc::new(AtomicU32::new(0));
    let after_step_h = Arc::clone(&after_step);

    let result = LocalRunner::new()
        .fail_checkpoints_after(0, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let caught = Arc::clone(&caught_h);
                let after_step = Arc::clone(&after_step_h);
                async move {
                    // A catch-all around the step: the checkpoint failure
                    // must not be observable here.
                    let step_result = ctx
                        .step(|_| async { Ok("value".to_owned()) })
                        .name("caught-step")
                        .await;
                    if let Ok(v) = step_result {
                        after_step.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, durable::BoxError>(v)
                    } else {
                        caught.fetch_add(1, Ordering::SeqCst);
                        Ok("recovered-from-checkpoint-failure".to_owned())
                    }
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert_eq!(
        caught.load(Ordering::SeqCst),
        0,
        "the catch branch must never observe a checkpoint API failure"
    );
    assert_eq!(
        after_step.load(Ordering::SeqCst),
        0,
        "no code after the step may run — the handler is dropped at the \
         await point"
    );
    assert!(
        result.is_failure(),
        "the execution fails; the handler's 'recovered' value must not win"
    );
    assert_eq!(result.error_type(), Some(CHECKPOINT_EXECUTION_FAILED));
}

/// A serdes whose serialize side always fails: the local, deterministic
/// failure shape (as opposed to a service-side rejection).
#[derive(Debug)]
struct AlwaysFailSerialize;

impl durable::Serdes<String> for AlwaysFailSerialize {
    // reason: exercises the async-fn impl form user code writes
    #[expect(clippy::unused_async_trait_impl)]
    async fn serialize(
        &self,
        _value: String,
        _context: durable::serdes::SerdesContext,
    ) -> Result<String, durable::BoxError> {
        Err("this result cannot be serialized".into())
    }

    // reason: exercises the async-fn impl form user code writes
    #[expect(clippy::unused_async_trait_impl)]
    async fn deserialize(
        &self,
        wire: String,
        _context: durable::serdes::SerdesContext,
    ) -> Result<String, durable::BoxError> {
        Ok(wire)
    }
}

/// Issue #43 acceptance test 3: a step whose result fails serialization
/// runs its body exactly once across an invocation boundary, and replay
/// yields the recorded `FAIL`.
///
/// A serialization failure is local and deterministic, so it stays
/// catchable, but the SDK persists the `FAIL` checkpoint BEFORE yielding
/// it. The handler catches it, then suspends on a wait; the next
/// invocation replays the step from the recorded `FAIL` instead of
/// re-running the body.
#[tokio::test]
async fn serialization_failure_persists_fail_and_replays_without_rerun() {
    let body_runs = Arc::new(AtomicU32::new(0));
    let body_runs_h = Arc::clone(&body_runs);
    let caught = Arc::new(AtomicU32::new(0));
    let caught_h = Arc::clone(&caught);

    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let body_runs = Arc::clone(&body_runs_h);
                let caught = Arc::clone(&caught_h);
                async move {
                    let step_result = ctx
                        .step(move |_| {
                            let body_runs = Arc::clone(&body_runs);
                            async move {
                                body_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("unserializable".to_owned())
                            }
                        })
                        .name("bad-serdes")
                        .serdes(AlwaysFailSerialize)
                        .await;

                    // Catchable: a serialization failure is a user-facing
                    // error. Count how many times the handler observes it
                    // (once live, once from replay).
                    let err = step_result.expect_err("serialization must fail");
                    caught.fetch_add(1, Ordering::SeqCst);
                    let live_message = err.to_string();

                    // Cross an invocation boundary: the wait suspends and
                    // the runner re-invokes; the step must replay its
                    // recorded FAIL without re-running the body.
                    ctx.wait(Duration::from_secs(1)).name("boundary").await?;

                    Ok::<_, durable::BoxError>(live_message)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(
        result.invocation_count() >= 2,
        "the wait must force a second invocation; got {}",
        result.invocation_count()
    );
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        1,
        "the body runs exactly once across the invocation boundary — \
         replay yields the recorded FAIL instead of re-running it"
    );
    assert_eq!(
        caught.load(Ordering::SeqCst),
        u32::try_from(result.invocation_count()).expect("small count"),
        "every invocation observes the failure: live once, then from the \
         recorded FAIL"
    );
    assert!(
        result.is_success(),
        "the handler recovered from the caught failure; the execution \
         succeeds: {:?} / {:?}",
        result.error_type(),
        result.error_message()
    );

    // The FAIL was persisted BEFORE the error was yielded.
    let step_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("bad-serdes"))
        .expect("the step's operation record exists");
    assert!(
        step_op.failed(),
        "the serialization failure is recorded as a terminal FAIL; got {}",
        step_op.status()
    );
    assert!(
        step_op
            .error_message()
            .is_some_and(|m| m.contains("cannot be serialized")),
        "the recorded FAIL carries the serialization error: {:?}",
        step_op.error_message()
    );
}

/// The retryable half of the #43 contract: a checkpoint failure that
/// exhausts the client's internal retries fails the INVOCATION with no
/// further writes. The service re-invokes (the interruption recovery
/// path), replay finds no record of the step, whose START travelled with
/// its SUCCEED in the failed request, the body re-runs under
/// the documented `AtLeastOnce` contract, and the execution
/// converges when the channel recovers.
#[tokio::test]
async fn retryable_exhaustion_fails_invocation_and_reinvocation_converges() {
    let body_runs = Arc::new(AtomicU32::new(0));
    let body_runs_h = Arc::clone(&body_runs);

    let result = LocalRunner::new()
        .fail_checkpoints_after_retryable(0, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let body_runs = Arc::clone(&body_runs_h);
                async move {
                    let out = ctx
                        .step(move |_| {
                            let body_runs = Arc::clone(&body_runs);
                            async move {
                                body_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("eventually-recorded".to_owned())
                            }
                        })
                        .name("transient-channel")
                        .await?;
                    Ok::<_, durable::BoxError>(out)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(
        result.is_success(),
        "the execution converges once the channel recovers: {:?} / {:?}",
        result.error_type(),
        result.error_message()
    );
    assert_eq!(result.output(), Some(&"eventually-recorded".to_owned()));
    assert_eq!(
        result.invocation_count(),
        2,
        "the exhausted transient failure costs exactly one invocation"
    );
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        2,
        "the interrupted attempt re-runs the body (AtLeastOnce): \
         nothing of the failed request was recorded"
    );
    let step_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("transient-channel"))
        .expect("the step's operation record exists");
    assert!(
        step_op.succeeded(),
        "the re-run's SUCCEED write goes through; got {}",
        step_op.status()
    );
}

/// A serdes whose serialize side always fails, generic over the value type
/// (the local, deterministic failure shape for any operation).
#[derive(Debug)]
struct FailSerialize;

impl<T: Send + 'static> durable::Serdes<T> for FailSerialize {
    // reason: exercises the async-fn impl form user code writes
    #[expect(clippy::unused_async_trait_impl)]
    async fn serialize(
        &self,
        _value: T,
        _context: durable::serdes::SerdesContext,
    ) -> Result<String, durable::BoxError> {
        Err("this result cannot be serialized".into())
    }

    // reason: exercises the async-fn impl form user code writes
    #[expect(clippy::unused_async_trait_impl)]
    async fn deserialize(
        &self,
        _wire: String,
        _context: durable::serdes::SerdesContext,
    ) -> Result<T, durable::BoxError> {
        Err("unreachable: nothing was ever serialized".into())
    }
}

/// A `u32` serdes that round-trips the initial state 0 and fails to
/// serialize any other value, so a `wait_for_condition` first check runs
/// and the state it returns fails to serialize.
struct FailSerializeAfterInitial;

impl durable::Serdes<u32> for FailSerializeAfterInitial {
    // reason: exercises the async-fn impl form user code writes
    #[expect(clippy::unused_async_trait_impl)]
    async fn serialize(
        &self,
        value: u32,
        _context: durable::serdes::SerdesContext,
    ) -> Result<String, durable::BoxError> {
        if value == 0 {
            Ok("0".to_owned())
        } else {
            Err("this result cannot be serialized".into())
        }
    }

    // reason: exercises the async-fn impl form user code writes
    #[expect(clippy::unused_async_trait_impl)]
    async fn deserialize(
        &self,
        wire: String,
        _context: durable::serdes::SerdesContext,
    ) -> Result<u32, durable::BoxError> {
        Ok(wire.parse()?)
    }
}

/// The wire error type a local serialization failure records on its
/// terminal `FAIL`: the replay discriminator that keeps the failure's
/// classification stable across invocations.
const SERIALIZATION_FAILED: &str = "SerializationError";

/// The kind a step error reports, as a comparable label (the enum's
/// `Debug` rendering: its variants are `#[non_exhaustive]`, so they
/// cannot be pattern-matched outside the crate).
fn step_kind_label(err: &durable::OperationError) -> String {
    match err.kind() {
        durable::OperationErrorKind::Step(step_err) => format!("{:?}", step_err.kind()),
        other => format!("non-step: {other}"),
    }
}

/// Review finding 1: the live path yields
/// `StepErrorKind::SerializationFailed` after persisting the FAIL, and
/// replay must reconstruct the SAME kind from the recorded
/// `SerializationError` type: a handler that branches on the kind takes
/// the same path live and replayed.
#[tokio::test]
async fn step_serialization_failure_kind_is_replay_equivalent() {
    let kinds = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let kinds_h = Arc::clone(&kinds);

    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let kinds = Arc::clone(&kinds_h);
                async move {
                    let step_result = ctx
                        .step(|_| async { Ok("unserializable".to_owned()) })
                        .name("bad-serdes")
                        .serdes(FailSerialize)
                        .await;
                    let err = step_result.expect_err("serialization must fail");
                    kinds
                        .lock()
                        .expect("test mutex")
                        .push(step_kind_label(&err));

                    // Cross an invocation boundary so the second entry is
                    // reconstructed from the recorded FAIL.
                    ctx.wait(Duration::from_secs(1)).name("boundary").await?;
                    Ok::<_, durable::BoxError>("recovered".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{:?}", result.error_message());
    let kinds = kinds.lock().expect("test mutex");
    assert!(
        kinds.len() >= 2,
        "need one live and at least one replayed observation, got {kinds:?}"
    );
    assert!(
        kinds.iter().all(|k| k == "SerializationFailed"),
        "live and replayed kinds must both be SerializationFailed: {kinds:?}"
    );

    // The recorded FAIL carries the serialization discriminator.
    let step_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("bad-serdes"))
        .expect("the step's operation record exists");
    assert_eq!(step_op.error_type(), Some(SERIALIZATION_FAILED));
}

/// An ordinary terminal step failure classifies as
/// `StepErrorKind::ExecutionFailed` on the live path, and replay must
/// reconstruct the SAME kind from the recorded FAIL: a handler that
/// branches on the kind creates the same operations live and replayed.
#[tokio::test]
async fn step_execution_failed_kind_is_replay_equivalent() {
    let kinds = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let kinds_h = Arc::clone(&kinds);

    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let kinds = Arc::clone(&kinds_h);
                async move {
                    let step_result = ctx
                        .step(|_| async { Err::<String, durable::BoxError>("boom".into()) })
                        .name("always-fails")
                        .retry_strategy(|_err, attempt| {
                            if attempt >= 2 {
                                durable::RetryDecision::Stop
                            } else {
                                durable::RetryDecision::retry(Duration::from_secs(1))
                            }
                        })
                        .await;
                    let err = step_result.expect_err("the step must fail terminally");
                    // The Debug rendering names the variant, so equality
                    // across invocations asserts kind equivalence.
                    kinds
                        .lock()
                        .expect("test mutex")
                        .push(step_kind_label(&err));

                    // Cross an invocation boundary so the next observation
                    // is reconstructed from the recorded FAIL.
                    ctx.wait(Duration::from_secs(1)).name("boundary").await?;
                    Ok::<_, durable::BoxError>("recovered".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{:?}", result.error_message());
    let kinds = kinds.lock().expect("test mutex");
    assert!(
        kinds.len() >= 2,
        "need one live and at least one replayed observation, got {kinds:?}"
    );
    assert!(
        kinds.iter().all(|k| k.contains("ExecutionFailed")),
        "the live and every replayed kind must be ExecutionFailed: {kinds:?}"
    );
}

/// Review finding 2 (child context): a child whose result fails
/// serialization persists a terminal FAIL BEFORE yielding, so the closure
/// runs exactly once across an invocation boundary and replay yields the
/// recorded failure with the same kind.
#[tokio::test]
async fn child_serialization_failure_persists_fail_and_replays_without_rerun() {
    let closure_runs = Arc::new(AtomicU32::new(0));
    let closure_runs_h = Arc::clone(&closure_runs);
    let kinds = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let kinds_h = Arc::clone(&kinds);

    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let closure_runs = Arc::clone(&closure_runs_h);
                let kinds = Arc::clone(&kinds_h);
                async move {
                    let child_result = ctx
                        .run_in_child_context(move |_child| {
                            let closure_runs = Arc::clone(&closure_runs);
                            async move {
                                closure_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("unserializable".to_owned())
                            }
                        })
                        .name("bad-child")
                        .serdes(FailSerialize)
                        .await;
                    let err = child_result.expect_err("serialization must fail");
                    let label = match err.kind() {
                        durable::OperationErrorKind::ChildContext(child_err) => {
                            format!("{:?}", child_err.kind())
                        }
                        other => format!("non-child: {other}"),
                    };
                    kinds.lock().expect("test mutex").push(label);

                    ctx.wait(Duration::from_secs(1)).name("boundary").await?;
                    Ok::<_, durable::BoxError>("recovered".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{:?}", result.error_message());
    assert_eq!(
        closure_runs.load(Ordering::SeqCst),
        1,
        "the child closure runs exactly once — replay yields the recorded FAIL"
    );
    let kinds = kinds.lock().expect("test mutex");
    assert!(kinds.len() >= 2, "live + replayed observations: {kinds:?}");
    assert!(
        kinds.windows(2).all(|w| w[0] == w[1]),
        "live and replayed child error kinds must match: {kinds:?}"
    );

    let child_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("bad-child"))
        .expect("the child's operation record exists");
    assert!(child_op.failed(), "got {}", child_op.status());
    assert_eq!(child_op.error_type(), Some(SERIALIZATION_FAILED));
}

/// Review finding 2 (map, normal nesting): an item whose result fails
/// serialization persists a terminal FAIL for its child record and
/// settles as a failed `BatchItem`, the same shape a replay of that
/// record produces, so the item closure runs exactly once and live and
/// replayed batches agree.
#[tokio::test]
async fn map_item_serialization_failure_records_fail_and_replays_as_failed_item() {
    let closure_runs = Arc::new(AtomicU32::new(0));
    let closure_runs_h = Arc::clone(&closure_runs);
    let observed = Arc::new(std::sync::Mutex::new(Vec::<(String, Option<String>)>::new()));
    let observed_h = Arc::clone(&observed);

    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let closure_runs = Arc::clone(&closure_runs_h);
                let observed = Arc::clone(&observed_h);
                async move {
                    let batch = ctx
                        .map(vec![1_u32], move |_child, _item, _idx| {
                            let closure_runs = Arc::clone(&closure_runs);
                            async move {
                                closure_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("unserializable".to_owned())
                            }
                        })
                        .name("bad-batch")
                        .serdes(FailSerialize)
                        .await_batch()
                        .await?;
                    let item = batch.items.first().expect("one item settled");
                    observed
                        .lock()
                        .expect("test mutex")
                        .push((format!("{:?}", item.status), item.error_type.clone()));

                    ctx.wait(Duration::from_secs(1)).name("boundary").await?;
                    Ok::<_, durable::BoxError>("recovered".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{:?}", result.error_message());
    assert_eq!(
        closure_runs.load(Ordering::SeqCst),
        1,
        "the item closure runs exactly once — replay reconstructs the \
         failed item from the recorded FAIL"
    );
    let observed = observed.lock().expect("test mutex");
    assert!(
        observed.len() >= 2,
        "live + replayed observations: {observed:?}"
    );
    assert!(
        observed
            .iter()
            .all(|(status, error_type)| status == "Failed"
                && error_type.as_deref() == Some(SERIALIZATION_FAILED)),
        "every observation is the same recorded serialization failure: {observed:?}"
    );
}

/// Review finding 2 (map, FLAT nesting): a flat item has no per-child
/// record, so its serialization failure settles as a failed `BatchItem`
/// recorded inside the parent batch's summary: replay reconstructs the
/// same failed item from the parent record without re-running the closure.
#[tokio::test]
async fn flat_item_serialization_failure_is_recorded_in_batch_summary() {
    use durable::builders::map_parallel::NestingMode;

    let closure_runs = Arc::new(AtomicU32::new(0));
    let closure_runs_h = Arc::clone(&closure_runs);
    let observed = Arc::new(std::sync::Mutex::new(Vec::<(String, Option<String>)>::new()));
    let observed_h = Arc::clone(&observed);

    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let closure_runs = Arc::clone(&closure_runs_h);
                let observed = Arc::clone(&observed_h);
                async move {
                    let batch = ctx
                        .map(vec![1_u32], move |_child, _item, _idx| {
                            let closure_runs = Arc::clone(&closure_runs);
                            async move {
                                closure_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("unserializable".to_owned())
                            }
                        })
                        .name("flat-batch")
                        .nesting(NestingMode::Flat)
                        .serdes(FailSerialize)
                        .await_batch()
                        .await?;
                    let item = batch.items.first().expect("one item settled");
                    observed
                        .lock()
                        .expect("test mutex")
                        .push((format!("{:?}", item.status), item.error_type.clone()));

                    ctx.wait(Duration::from_secs(1)).name("boundary").await?;
                    Ok::<_, durable::BoxError>("recovered".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{:?}", result.error_message());
    assert_eq!(
        closure_runs.load(Ordering::SeqCst),
        1,
        "the flat item closure runs exactly once — the failure is recorded \
         in the parent summary and replays from it"
    );
    let observed = observed.lock().expect("test mutex");
    assert!(
        observed.len() >= 2,
        "live + replayed observations: {observed:?}"
    );
    assert!(
        observed
            .iter()
            .all(|(status, error_type)| status == "Failed"
                && error_type.as_deref() == Some(SERIALIZATION_FAILED)),
        "every observation is the same recorded serialization failure: {observed:?}"
    );
}

/// Review finding 2 (`wait_for_condition`): a state serialization failure
/// persists a terminal FAIL before yielding `SerializationFailed`, so the
/// check runs exactly once across an invocation boundary and replay
/// reconstructs the same kind.
#[tokio::test]
async fn wfc_state_serialization_failure_persists_fail_and_replays_without_rerun() {
    let check_runs = Arc::new(AtomicU32::new(0));
    let check_runs_h = Arc::clone(&check_runs);
    let kinds = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let kinds_h = Arc::clone(&kinds);

    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let check_runs = Arc::clone(&check_runs_h);
                let kinds = Arc::clone(&kinds_h);
                async move {
                    let wfc_result = ctx
                        .wait_for_condition(
                            move |_ctx, state: u32| {
                                let check_runs = Arc::clone(&check_runs);
                                async move {
                                    check_runs.fetch_add(1, Ordering::SeqCst);
                                    Ok(state + 1)
                                }
                            },
                            0_u32,
                        )
                        .wait_strategy_fn(|_state, _attempt| {
                            durable::builders::wait_for_condition::WaitDecision::complete()
                        })
                        .name("bad-wfc")
                        .serdes(FailSerializeAfterInitial)
                        .await;
                    let err = wfc_result.expect_err("state serialization must fail");
                    let label = match err.kind() {
                        durable::OperationErrorKind::WaitForCondition(wfc_err) => {
                            format!("{:?}", wfc_err.kind())
                        }
                        other => format!("non-wfc: {other}"),
                    };
                    kinds.lock().expect("test mutex").push(label);

                    ctx.wait(Duration::from_secs(1)).name("boundary").await?;
                    Ok::<_, durable::BoxError>("recovered".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(result.is_success(), "{:?}", result.error_message());
    assert_eq!(
        check_runs.load(Ordering::SeqCst),
        1,
        "the check runs exactly once — replay yields the recorded FAIL"
    );
    let kinds = kinds.lock().expect("test mutex");
    assert!(kinds.len() >= 2, "live + replayed observations: {kinds:?}");
    assert!(
        kinds.iter().all(|k| k == "SerializationFailed"),
        "live and replayed kinds must both be SerializationFailed: {kinds:?}"
    );

    let wfc_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("bad-wfc"))
        .expect("the wfc operation record exists");
    assert!(wfc_op.failed(), "got {}", wfc_op.status());
    assert_eq!(wfc_op.error_type(), Some(SERIALIZATION_FAILED));
}

/// Review finding 3, non-retryable half: a buffered outcome write whose
/// contributor was dropped, the shape of a lost `race`/`select_ok` branch
/// or any dropped `DurableFuture`, is rejected non-retryably. The SDK
/// fails the execution instead of reporting completion, and writes no
/// further update, so the operation's record stays at its accepted
/// `START`.
#[tokio::test]
async fn nonretryable_flush_failure_of_dropped_contributor_fails_execution() {
    let body_runs = Arc::new(AtomicU32::new(0));
    let body_runs_h = Arc::clone(&body_runs);

    let result = LocalRunner::new()
        .fail_checkpoints_after(1, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let body_runs = Arc::clone(&body_runs_h);
                async move {
                    let runs_at_entry = body_runs.load(Ordering::SeqCst);
                    let body_runs_step = Arc::clone(&body_runs);
                    // Start the step eagerly, exactly as a `race` starts its
                    // branches; the returned DurableFuture is dropped below
                    // without being awaited, exactly as a `race` drops its
                    // losers.
                    let orphan = ctx
                        .step(move |_| {
                            let body_runs = Arc::clone(&body_runs_step);
                            async move {
                                body_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("orphaned-outcome".to_owned())
                            }
                        })
                        .name("orphan")
                        .spawn();

                    // Wait for the body to have run, then give its SUCCEED
                    // write time to join the coalescing buffer before the
                    // contributor is dropped.
                    while body_runs.load(Ordering::SeqCst) == runs_at_entry {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    drop(orphan);

                    Ok::<_, durable::BoxError>("handler-done".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert_eq!(body_runs.load(Ordering::SeqCst), 1, "one body execution");
    assert_eq!(
        result.invocation_count(),
        1,
        "a permanent rejection must not re-invoke"
    );
    assert!(
        result.is_failure(),
        "the execution must fail — the handler's completion must not win \
         while the orphaned operation's record claims less than executed"
    );
    assert_eq!(result.error_type(), Some(CHECKPOINT_EXECUTION_FAILED));

    // No terminal FAIL: the orphan's record stays at its accepted START.
    let orphan_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("orphan"))
        .expect("the orphaned step's operation record exists");
    assert_eq!(orphan_op.status(), OperationStatus::Started);
}

/// Review finding 3, retryable half: a buffered outcome write whose
/// contributor was dropped fails retryably. The invocation fails with no
/// further writes, even though the handler completed, and the
/// re-invocation converges under the documented `AtLeastOnce`
/// interruption contract.
#[tokio::test]
async fn retryable_flush_failure_fails_invocation_and_reinvocation_converges() {
    let body_runs = Arc::new(AtomicU32::new(0));
    let body_runs_h = Arc::clone(&body_runs);

    let result = LocalRunner::new()
        .fail_checkpoints_after_retryable(1, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let body_runs = Arc::clone(&body_runs_h);
                async move {
                    let runs_at_entry = body_runs.load(Ordering::SeqCst);
                    let body_runs_step = Arc::clone(&body_runs);
                    let orphan = ctx
                        .step(move |_| {
                            let body_runs = Arc::clone(&body_runs_step);
                            async move {
                                body_runs.fetch_add(1, Ordering::SeqCst);
                                Ok("orphaned-outcome".to_owned())
                            }
                        })
                        .name("orphan")
                        .spawn();

                    while body_runs.load(Ordering::SeqCst) == runs_at_entry {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    drop(orphan);

                    Ok::<_, durable::BoxError>("handler-done".to_owned())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(
        result.is_success(),
        "the execution converges once the channel recovers: {:?} / {:?}",
        result.error_type(),
        result.error_message()
    );
    assert_eq!(result.output(), Some(&"handler-done".to_owned()));
    assert_eq!(
        result.invocation_count(),
        2,
        "the exhausted transient failure costs exactly one invocation — \
         reporting SUCCEEDED would have claimed a record the service never \
         received"
    );
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        2,
        "the orphaned operation re-runs on the re-invocation \
         (AtLeastOnce): nothing further was written for it"
    );
}

/// Runs one step under `runner`.
async fn run_one_step(runner: LocalRunner) -> durable::test_util::TestResult<String> {
    runner
        .run(
            |_event: serde_json::Value, ctx: durable::DurableContext| async move {
                let out = ctx
                    .step(|_| async { Ok("recorded".to_owned()) })
                    .name("only")
                    .await?;
                Ok::<_, durable::BoxError>(out)
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner")
}

/// Each checkpoint fault setter replaces the whole fault an earlier one
/// set: its skip, its count and whether it is retryable.
#[tokio::test]
async fn fault_setters_replace_the_whole_fault() {
    // `fail_next_checkpoints(1)` rejects the first call non-retryably,
    // whatever skip and retryability an earlier setter chose.
    let next = run_one_step(
        LocalRunner::new()
            .fail_checkpoints_after_retryable(1, 1)
            .fail_next_checkpoints(1),
    )
    .await;
    assert!(next.is_failure(), "{next}");
    assert_eq!(next.invocation_count(), 1);
    assert_eq!(next.error_type(), Some(CHECKPOINT_EXECUTION_FAILED));

    // A later retryable fault replaces the earlier one completely.
    let replaced = run_one_step(
        LocalRunner::new()
            .fail_next_checkpoints(1)
            .fail_checkpoints_after_retryable(1, 1),
    )
    .await;
    let alone = run_one_step(LocalRunner::new().fail_checkpoints_after_retryable(1, 1)).await;
    assert_eq!(replaced.status(), alone.status());
    assert_eq!(replaced.output(), alone.output());
    assert_eq!(replaced.invocation_count(), alone.invocation_count());
    assert!(alone.is_success(), "{alone}");
}

/// A `wait_for_condition` check that is running when the invocation ends
/// runs again in the next invocation with the initial state, because the
/// service clears the recorded state when it applies the check's `START`.
/// `LocalRunner` does the same. The re-run check keeps its attempt number.
#[tokio::test]
async fn wait_for_condition_check_interrupted_after_start_restarts_from_initial_state() {
    use durable::builders::wait_for_condition::WaitDecision;
    use std::sync::Mutex;

    let seen = Arc::new(Mutex::new(Vec::<(u32, u32)>::new()));
    let seen_h = Arc::clone(&seen);
    let result = LocalRunner::new()
        // Checkpoints: check 1 START, check 1 RETRY, check 2 START, then
        // check 2's RETRY fails, so the invocation ends inside check 2.
        .fail_checkpoints_after_retryable(3, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let seen = Arc::clone(&seen_h);
                async move {
                    let out = ctx
                        .wait_for_condition(
                            move |step, state: u32| {
                                let seen = Arc::clone(&seen);
                                async move {
                                    seen.lock()
                                        .expect("test mutex")
                                        .push((state, step.attempt()));
                                    Ok(state + 1)
                                }
                            },
                            0_u32,
                        )
                        .wait_strategy_fn(|state: u32, _attempt| {
                            if state >= 3 {
                                WaitDecision::complete()
                            } else {
                                WaitDecision::continue_with(Duration::from_secs(1))
                            }
                        })
                        .name("counter")
                        .await?;
                    Ok::<_, durable::BoxError>(out)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("the run finishes");
    assert!(result.is_success(), "{:?}", result.error_message());
    assert_eq!(result.output(), Some(&3));
    // The re-run check 2 receives the initial state 0 and keeps attempt 2.
    assert_eq!(
        *seen.lock().expect("test mutex"),
        vec![(0, 1), (1, 2), (0, 2), (1, 3), (2, 4)]
    );
}

/// Issue #43 acceptance test 1: a step whose result the service
/// permanently rejects fails the execution after one body execution, not
/// at the execution timeout.
///
/// `fail_checkpoints_after(1, 1)` lets the step's START write through and
/// permanently rejects its SUCCEED write (the oversized-result shape). The
/// old behavior looped: body runs, write rejected, invocation errors,
/// re-invoke finds `Started`, body re-runs: until the execution timeout,
/// side effects firing once per lap. Now the SDK fails the execution in the
/// same invocation and sends nothing more, so the step's record stays at
/// its accepted `START`.
///
/// The split layout: the body outlasts its START round trip, so the
/// START is accepted on its own and the outcome's request is the one
/// rejected.
#[tokio::test(start_paused = true)]
async fn permanently_rejected_result_fails_execution_after_one_body_run_after_accepted_start() {
    let body_runs = Arc::new(AtomicU32::new(0));
    let body_runs_h = Arc::clone(&body_runs);

    let result = LocalRunner::new()
        .fail_checkpoints_after(1, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let body_runs = Arc::clone(&body_runs_h);
                async move {
                    let out = ctx
                        .step(move |_| {
                            let body_runs = Arc::clone(&body_runs);
                            async move {
                                body_runs.fetch_add(1, Ordering::SeqCst);
                                tokio::time::sleep(SLOW_BODY).await;
                                Ok("rejected-by-service".to_owned())
                            }
                        })
                        .name("permanently-rejected")
                        .await?;
                    Ok::<_, durable::BoxError>(out)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        1,
        "the body must execute exactly once — a permanent rejection must \
         not re-run it once per invocation lap"
    );
    assert_eq!(
        result.invocation_count(),
        1,
        "the execution must die in the invocation that saw the rejection, \
         not spin until the execution timeout"
    );
    assert!(result.is_failure(), "the execution must fail");
    assert_eq!(
        result.error_type(),
        Some(CHECKPOINT_EXECUTION_FAILED),
        "the FAILED envelope carries the unrecoverable-execution type"
    );

    // No terminal FAIL: the step's record stays at its last accepted
    // update, the START, with no error.
    let step_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("permanently-rejected"))
        .expect("the step's operation record exists");
    assert_eq!(step_op.status(), OperationStatus::Started);
    assert_eq!(step_op.error_type(), None);
}

/// Issue #43 acceptance test 2: a handler that wraps a step in a catch
/// cannot observe a checkpoint API failure.
///
/// The step's SUCCEED write is permanently rejected. Pre-#43 the failure
/// surfaced as a catchable `OperationError`, letting the handler branch on
/// a decision no checkpoint records (replay divergence). Now the handler
/// future is dropped at the await point, neither the catch branch nor any
/// code after the step runs, and the execution fails.
///
/// The split layout: the body outlasts its START round trip, so the
/// START is accepted on its own and the outcome's request is the one
/// rejected.
#[tokio::test(start_paused = true)]
async fn catch_cannot_observe_checkpoint_api_failure_after_accepted_start() {
    let caught = Arc::new(AtomicU32::new(0));
    let caught_h = Arc::clone(&caught);
    let after_step = Arc::new(AtomicU32::new(0));
    let after_step_h = Arc::clone(&after_step);

    let result = LocalRunner::new()
        .fail_checkpoints_after(1, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let caught = Arc::clone(&caught_h);
                let after_step = Arc::clone(&after_step_h);
                async move {
                    // A catch-all around the step: the checkpoint failure
                    // must not be observable here.
                    let step_result = ctx
                        .step(|_| async {
                            tokio::time::sleep(SLOW_BODY).await;
                            Ok("value".to_owned())
                        })
                        .name("caught-step")
                        .await;
                    if let Ok(v) = step_result {
                        after_step.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, durable::BoxError>(v)
                    } else {
                        caught.fetch_add(1, Ordering::SeqCst);
                        Ok("recovered-from-checkpoint-failure".to_owned())
                    }
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert_eq!(
        caught.load(Ordering::SeqCst),
        0,
        "the catch branch must never observe a checkpoint API failure"
    );
    assert_eq!(
        after_step.load(Ordering::SeqCst),
        0,
        "no code after the step may run — the handler is dropped at the \
         await point"
    );
    assert!(
        result.is_failure(),
        "the execution fails; the handler's 'recovered' value must not win"
    );
    assert_eq!(result.error_type(), Some(CHECKPOINT_EXECUTION_FAILED));
}

/// The retryable half of the #43 contract: a checkpoint failure that
/// exhausts the client's internal retries fails the INVOCATION with no
/// further writes. The service re-invokes (the interruption recovery
/// path), replay finds the step still `Started`, the body re-runs under
/// the documented `AtLeastOnce` contract, and the execution
/// converges when the channel recovers.
///
/// The split layout: the body outlasts its START round trip, so the
/// START is accepted on its own and the outcome's request is the one
/// rejected.
#[tokio::test(start_paused = true)]
async fn retryable_exhaustion_fails_invocation_and_reinvocation_converges_after_accepted_start() {
    let body_runs = Arc::new(AtomicU32::new(0));
    let body_runs_h = Arc::clone(&body_runs);

    let result = LocalRunner::new()
        .fail_checkpoints_after_retryable(1, 1)
        .run(
            move |_event: serde_json::Value, ctx: durable::DurableContext| {
                let body_runs = Arc::clone(&body_runs_h);
                async move {
                    let out = ctx
                        .step(move |_| {
                            let body_runs = Arc::clone(&body_runs);
                            async move {
                                body_runs.fetch_add(1, Ordering::SeqCst);
                                tokio::time::sleep(SLOW_BODY).await;
                                Ok("eventually-recorded".to_owned())
                            }
                        })
                        .name("transient-channel")
                        .await?;
                    Ok::<_, durable::BoxError>(out)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner");

    assert!(
        result.is_success(),
        "the execution converges once the channel recovers: {:?} / {:?}",
        result.error_type(),
        result.error_message()
    );
    assert_eq!(result.output(), Some(&"eventually-recorded".to_owned()));
    assert_eq!(
        result.invocation_count(),
        2,
        "the exhausted transient failure costs exactly one invocation"
    );
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        2,
        "the interrupted attempt re-runs the body (AtLeastOnce): \
         the record stayed Started because nothing further was written"
    );
    let step_op = result
        .operations()
        .iter()
        .find(|op| op.name() == Some("transient-channel"))
        .expect("the step's operation record exists");
    assert!(
        step_op.succeeded(),
        "the re-run's SUCCEED write goes through; got {}",
        step_op.status()
    );
}
