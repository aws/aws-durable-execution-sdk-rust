//! Handler-level `default_retry_strategy` through whole invocations.
//!
//! Every test drives a wrapped handler through [`LocalRunner`]. The
//! default decides for steps that set no retry strategy, in the root,
//! child contexts, `map` items, `parallel` branches, and the submitter
//! step of `wait_for_callback`. A step's own strategy wins, and an
//! unconfigured handler keeps the SDK default.

#![cfg(feature = "test-util")]
#![expect(clippy::expect_used)] // reason: test assertions

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use aws_durable_execution_sdk as durable;
use durable::builders::RetryStrategyConfig;
use durable::test_util::{CallbackReply, LocalRunner};
use durable::{BoxError, Branch, DurableContext, RetryDecision};

/// Retries are opt-in: a step that sets no strategy fails at once.
fn no_retry_options() -> durable::Options {
    durable::Options::builder()
        .default_retry_strategy(|_err, _attempt| RetryDecision::Stop)
        .build()
        .expect("valid options")
}

/// Runs a step that fails its first attempt and records how often its body
/// ran. Returns `true` when the step returned an error.
async fn failing_step(ctx: &DurableContext, name: &'static str, runs: Arc<AtomicU32>) -> bool {
    ctx.step(move |_| {
        let runs = Arc::clone(&runs);
        async move {
            runs.fetch_add(1, Ordering::SeqCst);
            Err::<(), BoxError>("boom".into())
        }
    })
    .name(name)
    .await
    .is_err()
}

#[tokio::test]
async fn default_applies_to_a_root_step() {
    let runs = Arc::new(AtomicU32::new(0));
    let body_runs = Arc::clone(&runs);
    let result = LocalRunner::new()
        .options(no_retry_options())
        .run(
            move |_event: serde_json::Value, ctx: DurableContext| {
                let runs = Arc::clone(&body_runs);
                async move {
                    assert!(failing_step(&ctx, "root-step", runs).await);
                    Ok::<_, BoxError>(())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner completes");

    assert!(result.is_success(), "{result:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let step = result.operation("root-step").expect("the root step");
    assert!(step.failed(), "{step:?}");
}

#[tokio::test]
async fn default_retry_strategy_config_applies_to_an_unconfigured_step() {
    let runs = Arc::new(AtomicU32::new(0));
    let body_runs = Arc::clone(&runs);
    let options = durable::Options::builder()
        .default_retry_strategy_config(RetryStrategyConfig::builder().max_attempts(1).build())
        .build()
        .expect("valid options");
    let result = LocalRunner::new()
        .options(options)
        .run(
            move |_event: serde_json::Value, ctx: DurableContext| {
                let runs = Arc::clone(&body_runs);
                async move {
                    assert!(failing_step(&ctx, "config-step", runs).await);
                    Ok::<_, BoxError>(())
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner completes");

    assert!(result.is_success(), "{result:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let step = result.operation("config-step").expect("the step");
    assert!(step.failed(), "{step:?}");
}

#[tokio::test]
async fn default_applies_to_child_map_and_parallel_steps() {
    let child_runs = Arc::new(AtomicU32::new(0));
    let map_runs = Arc::new(AtomicU32::new(0));
    let parallel_runs = Arc::new(AtomicU32::new(0));
    let result = LocalRunner::new()
        .options(no_retry_options())
        .run(
            {
                let child_runs = Arc::clone(&child_runs);
                let map_runs = Arc::clone(&map_runs);
                let parallel_runs = Arc::clone(&parallel_runs);
                move |_event: serde_json::Value, ctx: DurableContext| {
                    let child_runs = Arc::clone(&child_runs);
                    let map_runs = Arc::clone(&map_runs);
                    let parallel_runs = Arc::clone(&parallel_runs);
                    async move {
                        let child_failed = ctx
                            .run_in_child_context({
                                let child_runs = Arc::clone(&child_runs);
                                move |child| async move {
                                    Ok::<_, BoxError>(
                                        failing_step(&child, "child-step", child_runs).await,
                                    )
                                }
                            })
                            .await?;

                        let map_results = ctx
                            .map(vec![1_u32], {
                                let map_runs = Arc::clone(&map_runs);
                                move |child, _item, _idx| {
                                    let map_runs = Arc::clone(&map_runs);
                                    async move {
                                        Ok::<_, BoxError>(
                                            failing_step(&child, "map-step", map_runs).await,
                                        )
                                    }
                                }
                            })
                            .name("map")
                            .await?;

                        let branches: Vec<Branch<bool>> = vec![Branch::new("branch", {
                            let parallel_runs = Arc::clone(&parallel_runs);
                            move |child| {
                                let parallel_runs = Arc::clone(&parallel_runs);
                                async move {
                                    Ok::<_, BoxError>(
                                        failing_step(&child, "parallel-step", parallel_runs).await,
                                    )
                                }
                            }
                        })];
                        let parallel_results = ctx.parallel(branches).name("parallel").await?;

                        Ok::<_, BoxError>((child_failed, map_results, parallel_results))
                    }
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner completes");

    assert!(result.is_success(), "{result:?}");
    let (child_failed, map_results, parallel_results) =
        result.output().expect("the handler output");
    assert!(child_failed);
    assert_eq!(map_results, &[true]);
    assert_eq!(parallel_results, &[true]);
    assert_eq!(child_runs.load(Ordering::SeqCst), 1);
    assert_eq!(map_runs.load(Ordering::SeqCst), 1);
    assert_eq!(parallel_runs.load(Ordering::SeqCst), 1);
    for name in ["child-step", "map-step", "parallel-step"] {
        let step = result.operation(name).expect("the step record");
        assert!(step.failed(), "{name}: {step:?}");
    }
}

#[tokio::test]
async fn a_steps_own_strategy_wins_over_the_default() {
    let runs = Arc::new(AtomicU32::new(0));
    let body_runs = Arc::clone(&runs);
    let result = LocalRunner::new()
        .options(no_retry_options())
        .run(
            move |_event: serde_json::Value, ctx: DurableContext| {
                let runs = Arc::clone(&body_runs);
                async move {
                    let value = ctx
                        .step(move |step_ctx| {
                            let runs = Arc::clone(&runs);
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                if step_ctx.attempt() == 1 {
                                    Err::<u32, BoxError>("again".into())
                                } else {
                                    Ok(step_ctx.attempt())
                                }
                            }
                        })
                        .name("own-strategy")
                        .retry_strategy(|_err, attempt| {
                            if attempt >= 2 {
                                RetryDecision::Stop
                            } else {
                                RetryDecision::retry(Duration::from_secs(1))
                            }
                        })
                        .await?;
                    Ok::<_, BoxError>(value)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner completes");

    assert!(result.is_success(), "{result:?}");
    assert_eq!(result.output(), Some(&2));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn no_default_keeps_the_sdk_retry_default() {
    let runs = Arc::new(AtomicU32::new(0));
    let body_runs = Arc::clone(&runs);
    let result = LocalRunner::new()
        .run(
            move |_event: serde_json::Value, ctx: DurableContext| {
                let runs = Arc::clone(&body_runs);
                async move {
                    let value = ctx
                        .step(move |step_ctx| {
                            let runs = Arc::clone(&runs);
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                if step_ctx.attempt() == 1 {
                                    Err::<u32, BoxError>("again".into())
                                } else {
                                    Ok(step_ctx.attempt())
                                }
                            }
                        })
                        .name("sdk-default")
                        .await?;
                    Ok::<_, BoxError>(value)
                }
            },
            serde_json::Value::Null,
        )
        .await
        .expect("runner completes");

    assert!(result.is_success(), "{result:?}");
    assert_eq!(result.output(), Some(&2));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn default_applies_to_a_callback_submitter_step() {
    let runs = Arc::new(AtomicU32::new(0));
    let submitter_runs = Arc::clone(&runs);
    let result = LocalRunner::new()
        .options(no_retry_options())
        .callback_for("approval", CallbackReply::success(&"yes").expect("reply"))
        .run(
            move |(): (), ctx: DurableContext| {
                let runs = Arc::clone(&submitter_runs);
                async move {
                    let outcome = ctx
                        .wait_for_callback::<String>(move |step_ctx, _callback_id| {
                            let runs = Arc::clone(&runs);
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                if step_ctx.attempt() == 1 {
                                    Err::<(), BoxError>("submitter failed".into())
                                } else {
                                    Ok(())
                                }
                            }
                        })
                        .name("approval")
                        .await;
                    Ok::<_, BoxError>(outcome.is_err())
                }
            },
            (),
        )
        .await
        .expect("runner completes");

    assert!(result.is_success(), "{result:?}");
    assert_eq!(result.output(), Some(&true));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn submitter_retry_wins_over_the_default() {
    let runs = Arc::new(AtomicU32::new(0));
    let submitter_runs = Arc::clone(&runs);
    let result = LocalRunner::new()
        .options(no_retry_options())
        .callback_for("approval", CallbackReply::success(&"yes").expect("reply"))
        .run(
            move |(): (), ctx: DurableContext| {
                let runs = Arc::clone(&submitter_runs);
                async move {
                    let answer = ctx
                        .wait_for_callback::<String>(move |step_ctx, _callback_id| {
                            let runs = Arc::clone(&runs);
                            async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                if step_ctx.attempt() == 1 {
                                    Err::<(), BoxError>("submitter failed".into())
                                } else {
                                    Ok(())
                                }
                            }
                        })
                        .name("approval")
                        .submitter_retry(|_err, attempt| {
                            if attempt >= 2 {
                                RetryDecision::Stop
                            } else {
                                RetryDecision::retry(Duration::from_secs(1))
                            }
                        })
                        .await?;
                    Ok::<_, BoxError>(answer)
                }
            },
            (),
        )
        .await
        .expect("runner completes");

    assert!(result.is_success(), "{result:?}");
    assert_eq!(result.output().map(String::as_str), Some("yes"));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}
