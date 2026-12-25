//! The step operation: [`StepBuilder`], returned by
//! [`DurableContext::step`](crate::DurableContext::step).
//!
//! The [step operation guide](https://docs.aws.amazon.com/durable-execution/sdk-reference/operations/step/)
//! describes this operation independently of any language SDK.

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;

use crate::OperationSubType;
use crate::RetryStrategy;
use crate::Serdes;
use crate::context::DurableContext;
use crate::engine::OperationId;
use crate::error::OperationError;
use crate::future::DurableFuture;
use crate::serdes::JsonSerdes;
use crate::{BoxError, context::StepContext};

/// Builder for a durable step operation.
///
/// Created by [`DurableContext::step`]. Chain optional configuration
/// methods, then `.await` or `.spawn()`.
///
/// The builder is generic over the step closure `F` and its future `Fut`;
/// both are inferred at the call site and never written by users. It also
/// carries the serdes implementation `S` (defaulting to [`JsonSerdes`]);
/// [`serdes`](Self::serdes) swaps that parameter. Whatever `S` is, the
/// finalized future is [`DurableFuture<O>`], so futures configured with
/// different serdes implementations coexist in one combinator input
/// collection.
///
/// # Examples
///
/// ```no_run
/// use aws_durable_execution_sdk as durable;
/// use aws_durable_execution_sdk::RetryDecision;
/// use std::time::Duration;
///
/// async fn handler(
///     _event: serde_json::Value,
///     ctx: durable::DurableContext,
/// ) -> Result<i32, durable::BoxError> {
///     let result = ctx.step(|_| async { Ok(42) })
///         .name("compute")
///         .retry_strategy(|_err, attempt| {
///             if attempt >= 3 {
///                 RetryDecision::Stop
///             } else {
///                 RetryDecision::retry(Duration::from_secs(1))
///             }
///         })
///         .await?;
///     Ok(result)
/// }
/// ```
#[must_use = "builders do nothing unless awaited or spawned"]
#[non_exhaustive]
pub struct StepBuilder<O, F, Fut, S = JsonSerdes> {
    ctx: DurableContext,
    op_id: OperationId,
    name: Option<String>,
    retry_strategy: Option<RetryStrategy>,
    serdes: S,
    semantics: crate::step::StepSemantics,
    sub_type: Option<OperationSubType>,
    on_pause: Option<crate::OnPauseHook>,
    closure: F,
    _marker: PhantomData<fn() -> (O, Fut)>,
}

impl<O, F, Fut, S> std::fmt::Debug for StepBuilder<O, F, Fut, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StepBuilder")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<O, F, Fut> StepBuilder<O, F, Fut>
where
    O: Send + 'static,
    F: FnOnce(StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
{
    /// Creates a new step builder (internal). Taking the closure here keeps
    /// the field non-optional: a builder without a body is unrepresentable.
    pub(crate) fn new_internal(ctx: DurableContext, op_id: OperationId, closure: F) -> Self {
        let semantics = ctx.default_step_semantics();
        Self {
            ctx,
            op_id,
            name: None,
            retry_strategy: None,
            serdes: JsonSerdes,
            semantics,
            sub_type: None,
            on_pause: None,
            closure,
            _marker: PhantomData,
        }
    }
}

impl<O, F, Fut, S> StepBuilder<O, F, Fut, S>
where
    O: Send + 'static,
    F: FnOnce(StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
{
    /// Sets a human-readable name for this step.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Sets the retry strategy for this step.
    ///
    /// On each failure the strategy receives the
    /// [`StepError`](crate::StepError) and the attempt number that just
    /// failed (attempt numbers start at 1), and returns a
    /// [`RetryDecision`](crate::RetryDecision).
    ///
    /// Without this call the step uses the execution's
    /// [`default_retry_strategy`](crate::OptionsBuilder::default_retry_strategy),
    /// or [`RetryStrategyConfig::default_preset`](crate::builders::RetryStrategyConfig::default_preset)
    /// when that is not set.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use aws_durable_execution_sdk as durable;
    /// use aws_durable_execution_sdk::RetryDecision;
    /// use std::time::Duration;
    ///
    /// async fn handler(
    ///     _event: serde_json::Value,
    ///     ctx: durable::DurableContext,
    /// ) -> Result<i32, durable::BoxError> {
    ///     let result = ctx.step(|_| async { Ok(42) })
    ///         .retry_strategy(|_err, attempt| {
    ///             if attempt >= 3 {
    ///                 RetryDecision::Stop
    ///             } else {
    ///                 RetryDecision::retry(Duration::from_millis(
    ///                     100 * u64::from(2_u32.pow(attempt - 1)),
    ///                 ))
    ///             }
    ///         })
    ///         .await?;
    ///     Ok(result)
    /// }
    /// ```
    pub fn retry_strategy<R>(mut self, strategy: R) -> Self
    where
        R: Fn(&crate::StepError, u32) -> crate::RetryDecision + Send + Sync + 'static,
    {
        self.retry_strategy = Some(Box::new(strategy));
        self
    }

    /// Sets the retry strategy for this step from a
    /// [`RetryStrategyConfig`](crate::builders::RetryStrategyConfig).
    ///
    /// Use this for the common case, shaping retry delays (attempt count,
    /// initial delay, cap, backoff rate, jitter) and limiting the retries
    /// to some errors with
    /// [`retry_if`](crate::builders::RetryStrategyConfigBuilder::retry_if),
    /// without hand-writing a closure. The closure setter
    /// [`retry_strategy`](Self::retry_strategy) remains for retry rules the config
    /// cannot express, such as a delay that depends on the error.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use aws_durable_execution_sdk as durable;
    /// use aws_durable_execution_sdk::builders::RetryStrategyConfig;
    /// use std::time::Duration;
    ///
    /// async fn handler(
    ///     _event: serde_json::Value,
    ///     ctx: durable::DurableContext,
    /// ) -> Result<i32, durable::BoxError> {
    ///     let result = ctx.step(|_| async { Ok(42) })
    ///         .retry_strategy_config(
    ///             RetryStrategyConfig::builder()
    ///                 .max_attempts(3)
    ///                 .initial_delay(Duration::from_secs(1))
    ///                 .build(),
    ///         )
    ///         .await?;
    ///     Ok(result)
    /// }
    /// ```
    pub fn retry_strategy_config(mut self, config: crate::builders::RetryStrategyConfig) -> Self {
        self.retry_strategy = Some(config.into_retry_strategy());
        self
    }

    /// Sets a custom serializer/deserializer for this step's result.
    ///
    /// Replaces the builder's serdes type parameter with `S2`, which must
    /// implement [`Serdes<O>`](crate::Serdes) for this step's output type:
    /// attaching a serdes for a different type fails at compile time. To
    /// share one instance across operations, wrap it in an
    /// [`Arc`](std::sync::Arc) and clone the `Arc` handle into each builder.
    pub fn serdes<S2>(self, serdes: S2) -> StepBuilder<O, F, Fut, S2>
    where
        S2: Serdes<O>,
    {
        StepBuilder {
            ctx: self.ctx,
            op_id: self.op_id,
            name: self.name,
            retry_strategy: self.retry_strategy,
            serdes,
            semantics: self.semantics,
            sub_type: self.sub_type,
            on_pause: self.on_pause,
            closure: self.closure,
            _marker: PhantomData,
        }
    }

    /// Sets the execution semantics for this step.
    ///
    /// Controls how the SDK handles a replay where the previous attempt was
    /// interrupted (checkpoint status `Started` with no recorded outcome).
    ///
    /// - [`StepSemantics::AtLeastOnce`](crate::StepSemantics::AtLeastOnce) (default): re-execute the
    ///   step body on replay. The body starts without waiting for the
    ///   `START` checkpoint, and the outcome is queued behind `START`, so
    ///   the two can share a request (see
    ///   [`StepSemantics::AtLeastOnce`](crate::StepSemantics::AtLeastOnce)).
    ///   The step waits for both to be acknowledged; if `START` fails, the
    ///   outcome is not recorded and the invocation fails.
    /// - [`StepSemantics::AtMostOnce`](crate::StepSemantics::AtMostOnce): treat the interruption as a
    ///   failure and consult the retry strategy without re-executing. The
    ///   body starts only after `START` is acknowledged.
    /// - [`StepSemantics::AtLeastOnceAsync`](crate::StepSemantics::AtLeastOnceAsync) (experimental): as
    ///   `AtLeastOnce`, but the step returns without waiting for the `START`
    ///   or `SUCCEED` checkpoint.
    ///
    /// Without this call the step uses the execution's
    /// [`default_step_semantics`](crate::OptionsBuilder::default_step_semantics),
    /// which is `AtLeastOnce` unless set.
    ///
    /// This is a client-side configuration only: it does not affect the
    /// wire protocol.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use aws_durable_execution_sdk as durable;
    /// use aws_durable_execution_sdk::StepSemantics;
    ///
    /// async fn handler(
    ///     _event: serde_json::Value,
    ///     ctx: durable::DurableContext,
    /// ) -> Result<String, durable::BoxError> {
    ///     let result = ctx.step(|_| async { Ok("done".to_owned()) })
    ///         .name("charge-card")
    ///         .semantics(StepSemantics::AtMostOnce)
    ///         .await?;
    ///     Ok(result)
    /// }
    /// ```
    pub fn semantics(mut self, semantics: crate::step::StepSemantics) -> Self {
        self.semantics = semantics;
        self
    }

    /// Records `sub_type` instead of the default subtype.
    ///
    /// The subtype labels this step in its checkpoint, in place of `Step`.
    /// So the steps of an operation composed from several durable
    /// operations can be told apart. Execution history and plugins read
    /// it. Without this call the step records [`OperationSubType::STEP`].
    /// A second call replaces the first.
    ///
    /// Replay compares the recorded subtype with this one, as it compares
    /// the name. So changing the subtype of an existing step breaks the
    /// executions in flight: their replay fails with
    /// `NonDeterministicExecutionError`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use aws_durable_execution_sdk as durable;
    /// use aws_durable_execution_sdk::OperationSubType;
    ///
    /// async fn handler(
    ///     _event: serde_json::Value,
    ///     ctx: durable::DurableContext,
    /// ) -> Result<String, durable::BoxError> {
    ///     let receipt = ctx
    ///         .step(|_| async { Ok("receipt-1".to_owned()) })
    ///         .name("charge")
    ///         .sub_type(OperationSubType::new("Payment")?)
    ///         .await?;
    ///     Ok(receipt)
    /// }
    /// ```
    pub fn sub_type(mut self, sub_type: OperationSubType) -> Self {
        self.sub_type = Some(sub_type);
        self
    }

    /// Sets a hook that runs after this step paused the execution.
    /// Experimental: this method may change or be removed in a future
    /// release.
    ///
    /// A step pauses the execution when its retry decision has
    /// [`pause`](crate::RetryDecision::Retry::pause) set. After the pause,
    /// the invocation ends, so no later operation and no code after the
    /// step runs until the execution is resumed. The hook is the place to
    /// act on the pause, for example to send the execution ARN to an
    /// Amazon SQS queue that a consumer reads to call the Lambda
    /// `ResumeDurableExecution` API later.
    ///
    /// - The hook runs only after the `PauseDurableExecution` call
    ///   succeeded, and before the invocation ends. The step awaits it, and
    ///   the invocation does not suspend for lack of other work while it
    ///   runs.
    /// - Steps in other `map` or `parallel` branches keep running after the
    ///   pause. The service answers the next checkpoint of the invocation
    ///   without a checkpoint token, and the invocation then ends at once.
    ///   When that happens while the hook runs, the hook stops before it
    ///   finishes.
    /// - The hook does not run when the decision does not ask to pause,
    ///   when the decision is [`Stop`](crate::RetryDecision::Stop), when the
    ///   pause call fails, or when the transport cannot pause.
    /// - When the hook returns `Err`, the SDK logs a warning and the
    ///   execution stays paused. The error does not fail the step or the
    ///   execution. A panic in the hook ends the invocation, as a panic in
    ///   the step body does, and the execution stays paused.
    /// - The SDK does not checkpoint the hook, and the hook does not run on
    ///   replay. It runs at most once per pause. If the invocation crashes,
    ///   times out or ends as above while the hook runs, the hook's work can
    ///   be lost. Use the Amazon `EventBridge`
    ///   `Durable Execution Status Change` event with status `PAUSED` as a
    ///   backup signal.
    /// - The hook's time counts toward the function timeout.
    /// - The execution role needs permission for what the hook calls, for
    ///   example `sqs:SendMessage`.
    /// - Do not call durable operations in the hook.
    ///
    /// A second call replaces the first.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use aws_durable_execution_sdk as durable;
    /// use aws_durable_execution_sdk::builders::RetryStrategyConfig;
    /// use std::time::Duration;
    ///
    /// async fn handler(
    ///     _event: serde_json::Value,
    ///     ctx: durable::DurableContext,
    /// ) -> Result<String, durable::BoxError> {
    ///     let result = ctx
    ///         .step(|_| async { Ok("done".to_owned()) })
    ///         .name("call-partner")
    ///         .retry_strategy_config(
    ///             RetryStrategyConfig::builder()
    ///                 .max_attempts(20)
    ///                 .initial_delay(Duration::from_secs(60))
    ///                 .pause_every(5)
    ///                 .build(),
    ///         )
    ///         .on_pause(|info| async move {
    ///             // Send `info.durable_execution_arn()` to a queue here.
    ///             tracing::info!(arn = info.durable_execution_arn(), "paused");
    ///             Ok(())
    ///         })
    ///         .await?;
    ///     Ok(result)
    /// }
    /// ```
    pub fn on_pause<H, HFut>(mut self, hook: H) -> Self
    where
        H: Fn(crate::StepPauseInfo) -> HFut + Send + Sync + 'static,
        HFut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.on_pause = Some(Box::new(move |info| Box::pin(hook(info))));
        self
    }
}

impl<O, F, Fut, S> StepBuilder<O, F, Fut, S>
where
    O: Send + 'static,
    F: FnOnce(StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
    S: Serdes<O>,
{
    /// Converts this builder into a [`DurableFuture`] without starting it.
    ///
    /// [`DurableFuture`] is the one input type the combinators
    /// ([`DurableContext::try_join_all`], [`DurableContext::join_all`],
    /// [`DurableContext::select_ok`], and [`DurableContext::race`]) accept,
    /// so `.future()` is how operations of different kinds join or race
    /// together. It does not start the operation: whatever awaits the
    /// returned future drives it, and a combinator drops the losers.
    ///
    /// A combinator begins its `.future()` inputs' start phases, in input
    /// order, before its own start step. So this operation's `START` is
    /// queued before the combinator's, and a start hook it fires when it
    /// queues `START` runs before the combinator's; a start hook that waits
    /// for the `START` response keeps that timing. A replay of the
    /// combinator's final record starts no `.future()` input.
    ///
    /// A handle that [`.spawn()`](Self::spawn) returned already runs on its
    /// own task. A combinator that receives it never starts it again, and
    /// it keeps running independently: when the combinator resolves first,
    /// it does not cancel the handle, and the handle's result is dropped.
    pub fn future(self) -> DurableFuture<O> {
        <Self as IntoFuture>::into_future(self)
    }

    /// Eagerly spawns the step on a tokio task.
    ///
    /// Dropping the returned future loses only the result: the operation
    /// runs until it settles. The SDK stops it earlier only when the scope
    /// it was started in closes, such as a child context whose body
    /// returned, or when the invocation ends. The SDK also stops the
    /// `.future()` inputs a combinator started. A stopped task stops at its
    /// next `.await`, and its record can stay `STARTED`. The SDK cannot stop
    /// code between two `.await`s, `spawn_blocking` work, tasks or threads
    /// the handler starts itself, or a request already sent to another
    /// service.
    ///
    /// `.spawn()` runs the operation's start step on the caller's task
    /// before it returns, as JS starts the operation inside the call. When
    /// the operation's current state requires a `START` (it has no record,
    /// or its record begins a new attempt), that `START` is admitted to the
    /// write order before `.spawn()` returns, so it reaches the service
    /// before every update the caller sends afterwards, on any runtime
    /// flavor. The task-ownership check runs on the caller too: a
    /// `.spawn()` from a task or thread that does not own the context
    /// fails the execution with a context usage error, returns a handle
    /// that resolves to the task-ownership error, queues no `START` and
    /// runs no body. A start hook that JS fires when it queues the `START`, and the
    /// replay start hook of a record that resumes work, fire before
    /// `.spawn()` returns. The rest of the operation, including
    /// `on_attempt_start` and the body, runs on the spawned task. The
    /// exceptions are `invoke`, `wait_for_condition` and the combinators,
    /// whose `.spawn()` starts the whole operation on the spawned task.
    ///
    /// # Errors
    ///
    /// When the invocation coordinator was created without a Tokio runtime,
    /// the returned future resolves to an error and the operation records
    /// nothing.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use aws_durable_execution_sdk as durable;
    ///
    /// async fn handler(
    ///     _event: serde_json::Value,
    ///     ctx: durable::DurableContext,
    /// ) -> Result<(), durable::BoxError> {
    ///     let handle = ctx.step(|_| async { Ok(1) }).name("bg").spawn();
    ///     // handle is already running
    ///     let result = handle.await?;
    ///     Ok(())
    /// }
    /// ```
    pub fn spawn(self) -> DurableFuture<O> {
        spawn_terminal!(self, started)
    }

    /// The step's future, with its start step run now on the caller's
    /// task (see [`crate::start`]).
    fn started_future(self) -> DurableFuture<O> {
        let execution = self.execution();
        match execution {
            Ok(execution) => DurableFuture::for_started_operation(
                &execution.ctx.clone(),
                execution.execute_started(),
            ),
            Err(future) => *future,
        }
    }

    /// The step's execution, or the error future of a failed identity
    /// preflight.
    fn execution(self) -> Result<crate::step::StepExecution<O, F, S>, Box<DurableFuture<O>>> {
        if let Err(err) = self.ctx.preflight_replay_identity(
            &self.op_id,
            "Step",
            Some(
                self.sub_type
                    .as_ref()
                    .map_or(crate::step::STEP_SUB_TYPE, OperationSubType::as_str),
            ),
            self.name.as_deref(),
        ) {
            return Err(Box::new(DurableFuture::from_async(async move { Err(err) })));
        }
        Ok(crate::step::StepExecution {
            ctx: self.ctx,
            op_id: self.op_id,
            name: self.name,
            retry_strategy: self.retry_strategy,
            serdes: self.serdes,
            semantics: self.semantics,
            sub_type: self.sub_type.unwrap_or(OperationSubType::STEP),
            plugin_name: None,
            on_pause: self.on_pause,
            closure: self.closure,
            _marker: PhantomData,
        })
    }
}

impl<O, F, Fut, S> IntoFuture for StepBuilder<O, F, Fut, S>
where
    O: Send + 'static,
    F: FnOnce(StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
    S: Serdes<O>,
{
    type Output = Result<O, OperationError>;
    type IntoFuture = DurableFuture<O>;

    fn into_future(self) -> Self::IntoFuture {
        match self.execution() {
            Ok(execution) => DurableFuture::for_start_step(&execution.ctx.clone(), move || {
                execution.execute_started()
            }),
            Err(future) => *future,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// A second `sub_type` call replaces the first, and `serdes` keeps
    /// the subtype.
    #[test]
    fn sub_type_setter_replaces_and_survives_serdes() {
        let ctx = DurableContext::test_context();
        let builder = ctx
            .step(|_| async { Ok("a".to_owned()) })
            .sub_type(OperationSubType::new("First").unwrap())
            .sub_type(OperationSubType::new("Second").unwrap())
            .serdes(crate::PassthroughSerdes);
        assert_eq!(
            builder.sub_type.as_ref().map(OperationSubType::as_str),
            Some("Second")
        );
    }

    /// The closure setters accept a bare (unboxed) closure and box it
    /// internally: a plain `|err, attempt| ...` compiles and the installed
    /// strategy returns that closure's decisions.
    #[test]
    fn retry_strategy_setter_accepts_bare_closure() {
        let ctx = DurableContext::test_context();

        let builder = ctx
            .step(|_| async { Ok(1_i32) })
            .retry_strategy(|_err, attempt| {
                if attempt >= 2 {
                    crate::RetryDecision::Stop
                } else {
                    crate::RetryDecision::retry(Duration::from_secs(7))
                }
            });

        let strategy = builder
            .retry_strategy
            .as_ref()
            .expect("retry_strategy must install a strategy");
        let err = crate::StepError::new(crate::StepErrorKind::ExecutionFailed, Some("boom".into()));

        assert_eq!(
            strategy(&err, 1),
            crate::RetryDecision::retry(Duration::from_secs(7))
        );
        assert_eq!(strategy(&err, 2), crate::RetryDecision::Stop);
    }
}
