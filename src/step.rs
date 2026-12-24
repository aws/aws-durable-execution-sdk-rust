//! Step operation execution engine.
//!
//! Implements the live path (run closure, serialize, checkpoint), replay path
//! (return frozen result), and retry strategy (backend-owned retry timer).
//!
//! Retry delays use the backend's timer rather than an in-process sleep:
//! a RETRY action with `NextAttemptDelaySeconds` is checkpointed, then the
//! step waits for its record to leave `PENDING`. When the record turns
//! `READY` while other work runs, the next attempt runs in the same
//! invocation; otherwise the invocation suspends.

use std::future::Future;
use std::time::Duration;

use aws_sdk_lambda::types::{OperationAction, OperationType, OperationUpdate};

use crate::builders::{Backoff, JitterStrategy, RetryStrategyConfig};
use crate::context::{DurableContext, StepContext, SubmittedWrite};
use crate::engine::{CheckpointStatus, OperationId};
use crate::error::{
    OperationError, OperationErrorKind, STEP_INTERRUPTED_MESSAGE, StepError, StepErrorKind,
};
use crate::plugin::UserBody;
use crate::serdes::SerdesContext;
use crate::start::StartStep;
use crate::tracing_layer;
use crate::{BoxError, OperationSubType, RetryDecision, RetryStrategy, Serdes};

/// The default retry strategy of a step, a `with_retry` block and a
/// `wait_for_callback` submitter: 6 total attempts, 5s initial delay, 60s
/// max delay, 2x backoff rate, FULL jitter.
///
/// The constants live in [`RetryStrategyConfig::default_preset`], the JS
/// `default` preset; this is one call so they are defined in exactly one
/// place.
pub(crate) fn default_retry_strategy() -> RetryStrategy {
    RetryStrategyConfig::default_preset().into_retry_strategy()
}

impl RetryStrategyConfig {
    /// Computes the retry decision for `err` at a 1-based failed attempt
    /// number.
    ///
    /// The checks run in the JS order: the attempt cap first (the error
    /// filter is not called once `attempt` reaches `max_attempts`), then
    /// the error filter set with
    /// [`retry_if`](crate::builders::RetryStrategyConfigBuilder::retry_if),
    /// then the delay schedule.
    ///
    /// The base delay follows the [`Backoff`]:
    /// `initial_delay * rate^(attempt - 1)` for an exponential backoff, and
    /// `initial_delay + increment * (attempt - 1)` for a linear one. Both are
    /// capped at `max_delay`, jittered per the configured
    /// [`JitterStrategy`], and rounded to the nearest whole second with a
    /// one-second minimum for every jitter mode (see [`quantize_delay`]).
    /// Stops once `attempt` reaches `max_attempts`. A retry pauses when
    /// `pause_every` is set and `attempt` is a multiple of it.
    pub(crate) fn decide(&self, err: &StepError, attempt: u32) -> RetryDecision {
        if attempt >= self.max_attempts() {
            return RetryDecision::Stop;
        }
        if let Some(predicate) = self.retry_predicate()
            && !predicate(err)
        {
            return RetryDecision::Stop;
        }

        // attempt is 1-based: first failure is attempt=1.
        let initial = self.initial_delay().as_secs_f64();
        let base = match self.backoff() {
            // Exponential backoff: initial * rate^(attempt-1).
            Backoff::Exponential { rate } => {
                let exponent = (i32::try_from(attempt).unwrap_or(1)) - 1;
                initial * rate.powi(exponent)
            }
            // Linear backoff: initial + increment * (attempt-1).
            Backoff::Linear { increment } => {
                initial + increment.as_secs_f64() * f64::from(attempt.saturating_sub(1))
            }
        }
        .min(self.max_delay().as_secs_f64());

        let jittered = match self.jitter() {
            JitterStrategy::None => base,
            // Half jitter: base/2 plus random in [0, base/2] => [base/2, base].
            JitterStrategy::Half => base / 2.0 + rand_full_jitter(base / 2.0),
            // Full jitter: random in [0, base].
            JitterStrategy::Full => rand_full_jitter(base),
        };

        // `checked_rem` makes `pause_every(0)` never pause instead of
        // panicking.
        let pause = self
            .pause_every()
            .is_some_and(|n| attempt.checked_rem(n) == Some(0));
        RetryDecision::retry(quantize_delay(jittered)).with_pause(pause)
    }

    /// Converts this configuration into the boxed retry-strategy closure
    /// the step engine consumes. The error reaches only the error filter;
    /// the delay depends only on the attempt number.
    pub(crate) fn into_retry_strategy(self) -> RetryStrategy {
        Box::new(move |err: &StepError, attempt: u32| self.decide(err, attempt))
    }
}

/// Full jitter: returns a value in `[0, max_secs]`.
///
/// Uses time + thread-id + counter hashing for determinism-safe randomness
/// (no rand crate dependency).
pub(crate) fn rand_full_jitter(max_secs: f64) -> f64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::time::SystemTime;

    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    let mut hasher = DefaultHasher::new();
    SystemTime::now().hash(&mut hasher);
    std::thread::current().id().hash(&mut hasher);
    // Mix in a counter to avoid same result on rapid calls.
    COUNTER
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        .hash(&mut hasher);
    let bits = hasher.finish();
    // Map u64 to [0.0, 1.0)
    #[expect(clippy::cast_precision_loss)] // reason: approximation is fine for jitter
    let fraction = (bits as f64) / (u64::MAX as f64);
    fraction * max_secs
}

/// Rounds a delay in seconds to the nearest whole second, minimum 1.
/// A non-finite input returns 1 second.
///
/// Both strategy paths ([`RetryStrategyConfig`] and the wait strategy of
/// `wait_for_condition`) quantize a computed delay with this function, for
/// every jitter mode. A delay a caller gives directly (a custom closure or
/// `ctx.wait`) rounds up instead, so it never ends early.
pub(crate) fn quantize_delay(secs: f64) -> Duration {
    Duration::try_from_secs_f64(secs.round().max(1.0)).unwrap_or(Duration::from_secs(1))
}

/// Execution semantics for a step, controlling behavior on interrupted replay.
///
/// When a step is interrupted mid-execution (e.g., a Lambda timeout or crash),
/// the checkpoint log records a `Started` status without an outcome. On the
/// next invocation, the SDK must decide whether to re-execute the step body.
///
/// This is a **client-side only** configuration: it is not sent on the wire.
/// The checkpoint `Start` action is identical regardless of semantics; the
/// difference is purely in the replay decision when `Started` status is
/// encountered.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::StepSemantics;
///
/// // Default: re-execute on replay if interrupted.
/// let default = StepSemantics::AtLeastOnce;
///
/// // Idempotency-sensitive: treat interrupted as failed, consult retry strategy.
/// let at_most_once = StepSemantics::AtMostOnce;
/// # drop(default);
/// # drop(at_most_once);
/// ```
///
/// The deprecated `AtLeastOncePerRetry` and `AtMostOncePerRetry` names
/// behave as `AtLeastOnce` and `AtMostOnce`, and compare equal to them
/// with `==`. A `match` that lists only the new names does not match the
/// deprecated ones. The reverse also holds: [`StepSemantics::default`] is
/// now `AtLeastOnce`, and its `Debug` output is `AtLeastOnce`, so a `match`
/// arm written for `AtLeastOncePerRetry` does not match the default.
#[derive(Debug, Clone, Copy, Eq, Default)]
#[non_exhaustive]
pub enum StepSemantics {
    /// Re-execute the step body on replay if the previous attempt was
    /// interrupted (status `Started` with no outcome).
    ///
    /// This is the default behavior and matches the semantics of most
    /// idempotent operations. The step may execute more than once per retry
    /// attempt if the process is interrupted between `Start` checkpoint and
    /// the outcome checkpoint.
    ///
    /// The body starts without waiting for the `START` checkpoint, and
    /// the outcome (`SUCCEED`, `RETRY` or `FAIL`) is queued behind `START`
    /// without waiting for it either, as in the JavaScript SDK. The step
    /// returns once both are acknowledged. The retry strategy and the
    /// serializer can run before `START` is acknowledged.
    ///
    /// The two share a request only when `START` was not sent yet when the
    /// outcome is queued: when the body never yields, when `START` waits
    /// behind a request already in flight (as for map and parallel items),
    /// or while a nonzero
    /// [`checkpoint_delay`](crate::OptionsBuilder::checkpoint_delay) holds
    /// it. A body with a yielding `.await` sends `START` on its own first.
    ///
    /// A request's updates are applied atomically, and the SDK sends
    /// checkpoints in order, so the outcome is never recorded without
    /// `START`; if `START` fails, the invocation fails. A step future that
    /// is dropped while it waits for `START` still has its queued outcome
    /// written.
    #[default]
    AtLeastOnce,

    /// Do **not** re-execute the step body if the previous attempt was
    /// interrupted. Instead, treat the interruption as a failure and
    /// consult the retry strategy to decide whether to schedule a new
    /// attempt or fail permanently.
    ///
    /// The retry strategy sees [`StepErrorKind::Interrupted`], and the
    /// RETRY or FAIL record carries the error type `StepInterruptedError`.
    /// When the strategy stops, the step returns that kind, live and on
    /// replay.
    ///
    /// Use this for non-idempotent operations (e.g., charging a credit
    /// card) where re-execution could produce duplicate side effects.
    AtMostOnce,

    /// Like [`AtLeastOnce`](Self::AtLeastOnce), but the
    /// step returns its result without waiting for the `SUCCEED`
    /// checkpoint. So the step has lower latency.
    ///
    /// Experimental: this value may change or be removed in a future
    /// release.
    ///
    /// The code after the step can run before the result is saved. Every
    /// invocation writes its pending checkpoints before it reports its
    /// outcome, and the SDK sends checkpoints in order. So the result is
    /// saved before any later checkpoint the service accepts, and before
    /// the invocation ends. A failed `SUCCEED` write fails the invocation,
    /// and the step runs again on replay, as under
    /// `AtLeastOnce`.
    ///
    /// On that replay the step can return a different value. The code
    /// after the step then runs again with the new value, and its earlier
    /// side effects used the old one. So do not use this mode for a step
    /// whose result becomes an idempotency key or a client token for a
    /// later step.
    ///
    /// The step does not wait for its `START` response either. It queues
    /// `SUCCEED` behind `START`. A failed `START` stops every later
    /// checkpoint, so the result is never saved without `START`, and the
    /// failure fails the invocation as a failed `SUCCEED` does.
    ///
    /// The plugin hooks `on_attempt_end` and `on_operation_end` fire when
    /// the service accepted the `SUCCEED`, as under `AtLeastOnce`, so they
    /// can fire after the code that follows the step. A failed `SUCCEED`
    /// fires neither.
    ///
    /// Only the success checkpoint is not awaited. A failed attempt waits
    /// for its `RETRY` or `FAIL` checkpoint, as under
    /// `AtLeastOnce`.
    AtLeastOnceAsync,

    /// The old name of [`AtLeastOnce`](Self::AtLeastOnce).
    #[deprecated(since = "1.1.0", note = "use StepSemantics::AtLeastOnce")]
    AtLeastOncePerRetry,

    /// The old name of [`AtMostOnce`](Self::AtMostOnce).
    #[deprecated(since = "1.1.0", note = "use StepSemantics::AtMostOnce")]
    AtMostOncePerRetry,
}

impl StepSemantics {
    /// The value with the deprecated names replaced by the new ones.
    #[expect(deprecated, reason = "maps the deprecated names to the new ones")]
    const fn normalized(self) -> Self {
        match self {
            Self::AtLeastOncePerRetry => Self::AtLeastOnce,
            Self::AtMostOncePerRetry => Self::AtMostOnce,
            other => other,
        }
    }

    /// Whether the step body runs again on replay when its previous attempt
    /// was interrupted.
    fn reruns_interrupted(self) -> bool {
        self != Self::AtMostOnce
    }
}

impl PartialEq for StepSemantics {
    /// A deprecated name equals its new name.
    fn eq(&self, other: &Self) -> bool {
        std::mem::discriminant(&self.normalized()) == std::mem::discriminant(&other.normalized())
    }
}

/// What the `on_pause` hook of a step receives after the SDK paused the
/// execution. Experimental: this type may change or be removed in a
/// future release.
///
/// See [`StepBuilder::on_pause`](crate::builders::StepBuilder::on_pause)
/// for when the hook runs.
#[derive(Debug)]
#[non_exhaustive]
pub struct StepPauseInfo {
    durable_execution_arn: String,
    step_name: Option<String>,
    step_id: String,
    attempt: u32,
    error: StepError,
}

impl StepPauseInfo {
    /// The ARN of the paused durable execution. Pass it to the Lambda
    /// `ResumeDurableExecution` API to resume the execution.
    pub fn durable_execution_arn(&self) -> &str {
        &self.durable_execution_arn
    }

    /// The name of the step, or `None` for an unnamed step. The submitter
    /// step of a `wait_for_callback` named `n` reports `n-submitter`, as
    /// the plugin hooks do.
    pub fn step_name(&self) -> Option<&str> {
        self.step_name.as_deref()
    }

    /// The operation ID of the step, as the execution history shows it.
    pub fn step_id(&self) -> &str {
        &self.step_id
    }

    /// The 1-based number of the failed attempt that paused the execution.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// The error that failed the attempt, as the retry strategy saw it.
    /// The body's error is reachable through its
    /// [`source`](std::error::Error::source).
    pub fn error(&self) -> &StepError {
        &self.error
    }
}

/// Runs the `on_pause` hook of a step after its pause was accepted. An
/// `Err` from the hook is logged as a warning and changes nothing else:
/// the step stays paused.
async fn run_on_pause(hook: &crate::OnPauseHook, info: StepPauseInfo) {
    let step_id = info.step_id.clone();
    let label = info.step_name.clone().unwrap_or_else(|| step_id.clone());
    let attempt = info.attempt;
    if let Err(err) = hook(info).await {
        tracing::warn!(
            operation_id = %step_id,
            "The on_pause hook of step \"{label}\" failed after attempt {attempt}: {err}. \
             The execution stays paused."
        );
    }
}

/// Wire sub-type for step operations.
pub(crate) const STEP_SUB_TYPE: &str = "Step";

/// Internal state for step execution passed from the builder.
///
/// Generic over the user's closure `F` (and, through `F`'s output, its
/// future): the closure is stored and run **without type erasure**. The one
/// erasure point for a step is `.future()` / `into_future` on the builder,
/// which boxes the whole execution future once inside
/// [`DurableFuture`](crate::DurableFuture).
pub(crate) struct StepExecution<O, F, S> {
    pub(crate) ctx: DurableContext,
    pub(crate) op_id: OperationId,
    pub(crate) name: Option<String>,
    pub(crate) retry_strategy: Option<RetryStrategy>,
    pub(crate) serdes: S,
    pub(crate) semantics: StepSemantics,
    /// The resolved subtype: the builder's `sub_type`, or `Step`.
    pub(crate) sub_type: OperationSubType,
    /// The name the plugin hooks report instead of `name`: the submitter
    /// step of a named `wait_for_callback` reports `<name>-submitter`.
    /// `None` reports `name`.
    pub(crate) plugin_name: Option<String>,
    /// The `on_pause` hook, run after an accepted pause. Experimental.
    pub(crate) on_pause: Option<crate::OnPauseHook>,
    pub(crate) closure: F,
    pub(crate) _marker: std::marker::PhantomData<fn() -> O>,
}

impl<O, F, Fut, S> StepExecution<O, F, S>
where
    O: Send + 'static,
    F: FnOnce(StepContext) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<O, BoxError>> + Send + 'static,
    S: Serdes<O>,
{
    /// Executes the step operation: one loop over its record.
    ///
    /// Thin generic wrapper: the ONLY code monomorphized per step call
    /// site. The replay/checkpoint state machine lives in the non-generic
    /// [`StepCore`] (generic over the result type `O` only); this wrapper
    /// polls the user's concrete future between its halves, one attempt
    /// per cycle, and waits for the retry timer between cycles.
    ///
    /// Each attempt calls a fresh clone of the closure. The original stays
    /// here for the next attempt, so its captures never move into an
    /// attempt.
    pub(crate) async fn execute(self) -> Result<O, OperationError> {
        let (core, closure) = self.split();
        Self::run(core, closure, None).await
    }

    /// Runs the step's start step now, on the caller's task, and returns
    /// the future of the rest of the step (see [`crate::start`]).
    /// `.spawn()` uses it, so the `START` is queued before it returns.
    pub(crate) fn execute_started(
        self,
    ) -> impl Future<Output = Result<O, OperationError>> + Send + 'static {
        let (core, closure) = self.split();
        let first = core.start();
        Self::run(core, closure, Some(first))
    }

    /// Splits the execution into its non-generic core and the closure.
    fn split(self) -> (StepCore<O, S>, F) {
        let Self {
            ctx,
            op_id,
            name,
            retry_strategy,
            serdes,
            semantics,
            sub_type,
            plugin_name,
            on_pause,
            closure,
            _marker,
        } = self;
        let core = StepCore {
            ctx,
            op_id,
            name,
            retry_strategy,
            serdes,
            semantics,
            sub_type,
            plugin_name,
            on_pause,
            _marker: std::marker::PhantomData,
        };
        (core, closure)
    }

    /// The step loop. `first` is the result of the first cycle's start
    /// step when it already ran; `None` runs it in the first cycle.
    async fn run(
        core: StepCore<O, S>,
        mut closure: F,
        mut first: Option<Result<StartStep, OperationError>>,
    ) -> Result<O, OperationError> {
        // True once the step has waited for its record in this invocation.
        // A terminal record found after that wait changed during this
        // invocation, so it is a continuation, not a replay.
        let mut resumed = false;
        loop {
            match core.before(resumed, first.take()).await? {
                StepPrelude::Done(result) => return result,
                StepPrelude::Wait => {}
                StepPrelude::Run {
                    attempt,
                    span,
                    start,
                    info,
                } => {
                    // The step body runs as a `Step` body: an operation
                    // claimed inside it fails the execution with a context
                    // usage error. It holds an activity permit from its call
                    // until it returns, so the invocation does not suspend
                    // while it runs.
                    let body = UserBody::Step(core.op_id.positional().to_owned());
                    let step_ctx = StepContext::new(attempt);
                    // `F` is `Send` but maybe not `Sync`, so the attempt
                    // borrows it mutably: `&mut F` is `Send`. The borrow
                    // ends when this attempt's await returns.
                    let closure = &mut closure;
                    // The attempt is a user function: its hooks and wrap
                    // run through the runner; the permit stays here. The
                    // clone runs the captures' `Clone` implementations,
                    // which are user code, so the runner calls it inside
                    // the wraps, the active body and the step's span.
                    let ran = core
                        .ctx
                        .hold_activity(crate::plugin::run_user_function(
                            core.ctx.shared_plugins(),
                            info,
                            body,
                            span,
                            move || {
                                let attempt_closure = (*closure).clone();
                                attempt_closure(step_ctx)
                            },
                            |error: &BoxError| {
                                crate::error::wire_error_for(&**error, STEP_FALLBACK_ERROR_TYPE)
                            },
                        ))
                        .await;
                    // The failure keeps the runner's wire: the error's
                    // `Display` runs once, in the runner. `settle` awaits
                    // the `START` write before it writes the outcome,
                    // except for the `SUCCEED` of an `AtLeastOnceAsync`
                    // step.
                    match core.settle(attempt, start, ran).await? {
                        StepSettled::Done(value) => return Ok(value),
                        StepSettled::Retry => {}
                        StepSettled::Paused => {
                            // The service accepted the pause, but it can
                            // still report the step READY until it has
                            // processed the pause. So the step ignores
                            // READY and waits only for a terminal status.
                            // The wait stays registered: once no other SDK
                            // work runs, the invocation suspends PENDING,
                            // and the next attempt runs after the resume.
                            core.ctx
                                .wait_for_record(core.op_id.wire(), CheckpointStatus::is_terminal)
                                .await;
                            resumed = true;
                            continue;
                        }
                    }
                }
            }
            // The record is PENDING until its retry timer fires. Wait until
            // a checkpoint response carries READY or a terminal status, as
            // the Go SDK does, then handle the record as a new invocation
            // would: READY runs the next attempt, a terminal status returns
            // its outcome. The service never answers a RETRY with STARTED,
            // so a STARTED record (a response that did not carry the
            // RETRY's result) keeps waiting rather than starting another
            // attempt at once. When no other SDK work runs, the invocation
            // suspends here instead.
            core.ctx
                .wait_for_record(core.op_id.wire(), |status| {
                    *status == CheckpointStatus::Ready || status.is_terminal()
                })
                .await;
            resumed = true;
        }
    }
}

/// The non-generic half of a step: task-ownership check, replay
/// resolution, attempt derivation, the START checkpoint, and outcome
/// checkpointing. Generic only over the result type `O`, no user closure
/// reaches this state machine, so its substantial replay/checkpoint logic
/// compiles once per result type instead of once per step call site.
struct StepCore<O, S> {
    ctx: DurableContext,
    op_id: OperationId,
    name: Option<String>,
    retry_strategy: Option<RetryStrategy>,
    serdes: S,
    semantics: StepSemantics,
    sub_type: OperationSubType,
    /// The name the plugin hooks report instead of `name`, if any.
    plugin_name: Option<String>,
    /// The `on_pause` hook, run after an accepted pause.
    on_pause: Option<crate::OnPauseHook>,
    _marker: std::marker::PhantomData<fn() -> O>,
}

/// What [`StepCore::before`] decided for one cycle of the step loop.
enum StepPrelude<O> {
    /// Resolved without running the body: a recorded terminal outcome, or
    /// an `AtMostOnce` interruption the retry strategy stopped.
    Done(Result<O, OperationError>),
    /// The record is `PENDING`, or a `RETRY` was just recorded for an
    /// interrupted `AtMostOnce` attempt: wait for the retry timer.
    Wait,
    /// The body must run at `attempt`, inside `span`.
    Run {
        /// 1-based attempt number for this live execution.
        attempt: u32,
        /// The operation span the body runs under.
        span: tracing::Span,
        /// The in-flight `START` write of an at-least-once attempt, awaited
        /// after the body returns and before the outcome is written, except
        /// before the `SUCCEED` of an `AtLeastOnceAsync` step. `None`
        /// when START was awaited before the body, or was already recorded.
        /// A body that panics drops it, and the write continues.
        start: Option<SubmittedWrite>,
        /// The attempt's info, as `on_attempt_start` saw it.
        info: std::sync::Arc<crate::plugin::OperationInfo>,
    },
}

/// How [`StepCore::settle`] ended one attempt.
enum StepSettled<O> {
    /// The step succeeded with this value.
    Done(O),
    /// A `RETRY` was checkpointed: the next cycle waits for its timer.
    Retry,
    /// A `RETRY` was checkpointed and the service accepted the pause: the
    /// step waits only for a terminal status, so it runs no further
    /// attempt in this invocation.
    Paused,
}

impl<O, S> StepCore<O, S>
where
    O: Send + 'static,
    S: Serdes<O>,
{
    /// Emits `operation_replayed` for a recorded terminal outcome, unless
    /// the record changed during this invocation (`resumed`).
    fn emit_replayed(&self, resumed: bool, attempt: u32) {
        if !resumed {
            self.ctx.emit_operation_replayed(
                self.op_id.wire(),
                self.name.as_deref(),
                "Step",
                Some(self.sub_type.as_str()),
                attempt,
            );
        }
    }

    /// The START update of this step.
    fn start_update(&self) -> OperationUpdate {
        build_start_update(
            self.op_id.wire(),
            self.name.as_deref(),
            self.sub_type.as_str(),
            self.ctx.parent_wire_id(),
        )
    }

    /// Runs everything that precedes the user closure in one cycle: replay
    /// resolution, or the live-path preamble ending at the START
    /// checkpoint.
    ///
    /// `resumed` is true when the step waited for its record in this
    /// invocation. A terminal record then changed during this invocation,
    /// so it returns its outcome without an `operation_replayed` event.
    ///
    /// `first` is the result of this cycle's start step when the caller
    /// already ran it (see [`StepExecution::execute_started`]).
    async fn before(
        &self,
        resumed: bool,
        first: Option<Result<StartStep, OperationError>>,
    ) -> Result<StepPrelude<O>, OperationError> {
        // 1. The start step: admission, task ownership, the replay identity
        // check, and the START of a live attempt (see `crate::start`).
        let started = match first {
            Some(started) => started,
            None => self.start(),
        }?;

        let wire_id = self.op_id.wire();

        // 2. A record that queues no START: replay its outcome, wait for
        // its retry timer, or re-enter its interrupted attempt.
        self.after_start(resumed, started, wire_id).await
    }

    /// The start step of one cycle (see [`crate::start`]).
    fn start(&self) -> Result<StartStep, OperationError> {
        crate::start::start_step(
            &self.ctx,
            &crate::start::StartSpec {
                op_id: &self.op_id,
                operation_type: "Step",
                sub_type: self.sub_type.as_str(),
                name: self.name.as_deref(),
                order: if self.semantics.reruns_interrupted() {
                    crate::start::StartOrder::QueueThenHook
                } else {
                    crate::start::StartOrder::AwaitResponse
                },
            },
            |view| self.cycle(view),
            || self.start_update(),
            |plugins, is_replay| self.operation_started(plugins, is_replay),
        )
    }

    /// The rest of one cycle after its start step `started`.
    async fn after_start(
        &self,
        resumed: bool,
        started: StartStep,
        wire_id: &str,
    ) -> Result<StepPrelude<O>, OperationError> {
        let start = match started {
            StartStep::Refused => return std::future::pending().await,
            StartStep::Queued(write) => Some(write),
            // AtLeastOnce (default): skip re-checkpointing START but
            // re-execute the body. The start step fired the replay start
            // hook.
            StartStep::Recorded(view)
                if view.status == CheckpointStatus::Started
                    && self.semantics.reruns_interrupted() =>
            {
                None
            }
            StartStep::Recorded(view) => return self.recorded(resumed, &view).await,
        };

        // 3. Live execution path.
        // Derive the current attempt from checkpoint log: if there's a
        // recorded operation with step details, attempt = recorded + 1.
        let attempt = self.ctx.get_attempt(&self.op_id).saturating_add(1);

        // An at-least-once attempt runs its body while START is in flight
        // and awaits it before the outcome write (see `StepPrelude::Run`).
        // An at-most-once body must not run without a recorded START, so
        // that attempt awaits START here, then fires its start hooks.
        let start = match start {
            None => None,
            Some(start) if self.semantics.reruns_interrupted() => Some(start),
            Some(start) => {
                if let Err(err) = start.await {
                    return self.ctx.checkpoint_failure_unrecoverable(err).await;
                }
                if let Some(plugins) = self.ctx.plugins() {
                    self.operation_started(plugins, attempt > 1);
                }
                None
            }
        };

        // The body runs inside a tracing span carrying the structured-log
        // field contract.
        let is_replay = false; // Live execution is never replay.
        let span = tracing_layer::operation_span(
            self.ctx.execution_arn(),
            &self.ctx.lambda_context().request_id,
            self.ctx.lambda_context().tenant_id.as_deref(),
            wire_id,
            self.name.as_deref(),
            attempt,
            is_replay,
        );

        let info = self.attempt_started(attempt);

        Ok(StepPrelude::Run {
            attempt,
            span,
            start,
            info,
        })
    }

    /// Handles a record for which this cycle neither queues a `START` nor
    /// re-enters an at-least-once attempt: it replays a terminal outcome,
    /// waits for a retry timer, or fails an interrupted at-most-once
    /// attempt.
    async fn recorded(
        &self,
        resumed: bool,
        view: &crate::engine::CheckpointStatusView,
    ) -> Result<StepPrelude<O>, OperationError> {
        let positional_id = self.op_id.positional();
        let wire_id = self.op_id.wire();
        match view.status {
            CheckpointStatus::Succeeded => {
                // Decode the recorded payload FIRST: `operation_replayed`
                // promises a recorded terminal outcome was returned, so a
                // corrupt payload or failing serdes surfaces as an error
                // without the event.
                let serdes_ctx = SerdesContext::new(wire_id, self.ctx.execution_arn());
                let payload = self.ctx.checkpoint_result_payload(positional_id);
                let value = replay_success(
                    &self.ctx,
                    self.name.as_deref(),
                    &self.serdes,
                    payload,
                    serdes_ctx,
                )
                .await?;
                self.emit_replayed(resumed, view.attempt);
                Ok(StepPrelude::Done(Ok(value)))
            }
            CheckpointStatus::Failed => {
                self.emit_replayed(resumed, view.attempt);
                let wire = self
                    .ctx
                    .checkpoint_wire_error(positional_id)
                    .unwrap_or_default();
                Ok(StepPrelude::Done(Err(replay_failure(wire, wire_id))))
            }
            CheckpointStatus::Started => {
                // AtMostOnce: the previous attempt was interrupted
                // before recording an outcome. Do NOT re-execute; treat as
                // a step-interrupted failure and consult the retry
                // strategy to decide FAIL or RETRY.
                let attempt = self.ctx.get_attempt(&self.op_id).saturating_add(1);
                handle_failure(
                    &self.ctx,
                    None,
                    wire_id,
                    self.name.as_deref(),
                    self.sub_type.as_str(),
                    self.plugin_name.as_deref(),
                    self.retry_strategy.as_ref(),
                    None,
                    interrupted_failure(),
                    attempt,
                )
                .await?;
                // An interrupted attempt never pauses, so the step waits
                // for the retry timer as usual.
                Ok(StepPrelude::Wait)
            }
            CheckpointStatus::Unknown(ref raw) => {
                // Unreachable in production: `checkpoint_view_validated`
                // already failed the execution (issue #45). Kept as a typed
                // arm so a future bypass cannot fall through to live
                // execution and re-run a possibly-terminal step.
                Err(self.ctx.unrecognized_status_error(wire_id, raw))
            }
            // PENDING: the retry timer hasn't fired yet, so wait for it.
            // `cycle` starts a new attempt for the other statuses of this
            // arm, so only PENDING reaches it.
            CheckpointStatus::Pending
            | CheckpointStatus::Ready
            | CheckpointStatus::Cancelled
            | CheckpointStatus::TimedOut
            | CheckpointStatus::Stopped => Ok(StepPrelude::Wait),
        }
    }

    /// What the start step does with this step's record (see
    /// [`step_cycle`]).
    fn cycle(&self, view: &crate::engine::CheckpointStatusView) -> crate::start::Cycle {
        step_cycle(self.semantics, view)
    }

    /// Fires `on_operation_start` of this step with the status `Started`.
    fn operation_started(&self, plugins: &crate::plugin::InvocationPlugins, is_replay: bool) {
        let info = step_info(
            &self.ctx,
            self.op_id.wire(),
            self.sub_type.as_str(),
            self.name.as_deref(),
            self.plugin_name.as_deref(),
        )
        .with_status(crate::OperationStatus::Started)
        .with_replay(is_replay);
        crate::plugin::operation_started(plugins, &info);
    }

    /// Fires `on_attempt_start` of the live attempt `attempt`, after
    /// `on_operation_start` fired: in the start step for an at-least-once
    /// attempt, or after the START response for an at-most-once one.
    ///
    /// It returns the attempt's info, which the runner passes to the
    /// user-function hooks and wraps. Without plugins nothing reads it.
    fn attempt_started(&self, attempt: u32) -> std::sync::Arc<crate::plugin::OperationInfo> {
        let info = step_info(
            &self.ctx,
            self.op_id.wire(),
            self.sub_type.as_str(),
            self.name.as_deref(),
            self.plugin_name.as_deref(),
        );
        match self.ctx.plugins() {
            Some(plugins) => crate::plugin::attempt_start_only(plugins, info, attempt),
            None => std::sync::Arc::new(info),
        }
    }

    /// Settles one attempt: checkpoints success or consults the retry
    /// strategy on failure.
    ///
    /// `start` is the attempt's `START` write when it is still in flight
    /// (see [`StepPrelude::Run`]). A default step's outcome write does not
    /// wait for it: [`handle_success`] and [`handle_failure`] queue
    /// `SUCCEED`, `RETRY` or `FAIL` behind it and then await both. An async
    /// step awaits it before its `RETRY` or `FAIL`, and queues only its
    /// `SUCCEED` behind it.
    async fn settle(
        &self,
        attempt: u32,
        start: Option<SubmittedWrite>,
        ran: crate::plugin::Ran<O>,
    ) -> Result<StepSettled<O>, OperationError> {
        let wire_id = self.op_id.wire();
        match ran.into_parts() {
            Ok(value) => handle_success(
                &self.ctx,
                SuccessSpec {
                    wire_id,
                    name: self.name.as_deref(),
                    sub_type: self.sub_type.as_str(),
                    plugin_name: self.plugin_name.as_deref(),
                    attempt,
                    asynchronous: self.semantics == StepSemantics::AtLeastOnceAsync,
                },
                &self.serdes,
                value,
                start,
            )
            .await
            .map(StepSettled::Done),
            Err((err, wire)) => {
                // An async step keeps its START wait before RETRY or FAIL:
                // only a default step's outcome is queued behind START.
                let mut start = start;
                if self.semantics == StepSemantics::AtLeastOnceAsync {
                    await_start_write(&self.ctx, &mut start).await?;
                }
                handle_failure(
                    &self.ctx,
                    start,
                    wire_id,
                    self.name.as_deref(),
                    self.sub_type.as_str(),
                    self.plugin_name.as_deref(),
                    self.retry_strategy.as_ref(),
                    self.on_pause.as_ref(),
                    (StepError::execution_failed(err), wire),
                    attempt,
                )
                .await
                .map(|retry| match retry {
                    RetryRecorded::Paused => StepSettled::Paused,
                    RetryRecorded::NotPaused => StepSettled::Retry,
                })
            }
        }
    }
}

// Free functions for post-closure operations

/// What the start step does with a step's record under `semantics`: a
/// `READY`, `CANCELLED`, `TIMED_OUT` or `STOPPED` record begins a new
/// attempt, which is a replay from the second attempt on. A `STARTED`
/// record under `AtLeastOnce` re-enters its attempt, and every
/// other record queues no `START`.
pub(crate) fn step_cycle(
    semantics: StepSemantics,
    view: &crate::engine::CheckpointStatusView,
) -> crate::start::Cycle {
    use crate::start::Cycle;
    match view.status {
        CheckpointStatus::Ready
        | CheckpointStatus::Cancelled
        | CheckpointStatus::TimedOut
        | CheckpointStatus::Stopped => Cycle::Start {
            is_replay: view.attempt > 0,
        },
        CheckpointStatus::Started if semantics.reruns_interrupted() => Cycle::Resume,
        _ => Cycle::Record,
    }
}

/// The plugin info of the step `wire_id`, created in `ctx`. A
/// `plugin_name` replaces the name the info reports.
fn step_info(
    ctx: &DurableContext,
    wire_id: &str,
    sub_type: &str,
    name: Option<&str>,
    plugin_name: Option<&str>,
) -> crate::plugin::OperationInfo {
    let info = crate::plugin::OperationInfo::for_operation(
        ctx,
        wire_id,
        crate::OperationKind::Step,
        sub_type,
        name,
    );
    match plugin_name {
        Some(plugin_name) => info.with_name(Some(plugin_name.to_owned())),
        None => info,
    }
}

/// What [`handle_success`] needs to know about the step and its attempt.
struct SuccessSpec<'a> {
    wire_id: &'a str,
    name: Option<&'a str>,
    sub_type: &'a str,
    /// The name the plugin hooks report instead of `name`, if any.
    plugin_name: Option<&'a str>,
    /// 1-based attempt number.
    attempt: u32,
    /// Whether the step is `AtLeastOnceAsync`: it queues `SUCCEED` behind
    /// an in-flight `START` and awaits neither write.
    asynchronous: bool,
}

/// Awaits `start`, the `START` write of an at-least-once attempt, when it
/// is still in flight. A failed write fails the invocation.
async fn await_start_write(
    ctx: &DurableContext,
    start: &mut Option<SubmittedWrite>,
) -> Result<(), OperationError> {
    if let Some(write) = start.take()
        && let Err(err) = write.await
    {
        return ctx.checkpoint_failure_unrecoverable(err).await;
    }
    Ok(())
}

/// Writes `update`, the outcome of an attempt whose `START` write `start`
/// may still be in flight, and returns the outcome write's result.
///
/// The outcome is submitted before `START` is awaited, so it joins the
/// buffer behind `START`, and a fast attempt's `START` and outcome can
/// share a request, as in the JavaScript SDK. The SDK sends checkpoints in order and a failed
/// write stops every later one, so the outcome is never recorded without
/// `START`. A failed `START` still fails the invocation here, before the
/// outcome's result is read.
async fn write_outcome_after_start(
    ctx: &DurableContext,
    start: &mut Option<SubmittedWrite>,
    update: OperationUpdate,
) -> Result<
    Result<crate::client::CheckpointOutput, crate::client::ExecutionClientError>,
    OperationError,
> {
    let outcome = ctx.submit_checkpoint_updates(vec![update]);
    await_start_write(ctx, start).await?;
    Ok(outcome.await)
}

/// Handles a successful step execution: serialize, checkpoint, return.
///
/// `start` is the attempt's `START` write when it is still in flight. The
/// value serializes while it is in flight. An awaited step queues
/// `SUCCEED` behind it, then awaits both, and awaits it before a marked
/// serialization failure ends the invocation. An async step (see
/// [`StepSemantics::AtLeastOnceAsync`]) awaits neither `START` nor
/// `SUCCEED`: it queues `SUCCEED` behind `START`, and awaits `START`
/// before the `FAIL` of a serialization failure. The SDK sends
/// checkpoints in order, and a failed write stops every later one (the
/// write-failure latch), so `SUCCEED` is never recorded without `START`.
///
/// The value round-trips through the configured wire format: ownership
/// transfers to `serialize`, and the returned value is what `deserialize`
/// produced from the stored wire string (round-trip parity).
async fn handle_success<O, S: Serdes<O>>(
    ctx: &DurableContext,
    spec: SuccessSpec<'_>,
    serdes: &S,
    value: O,
    mut start: Option<SubmittedWrite>,
) -> Result<O, OperationError> {
    let SuccessSpec {
        wire_id,
        name,
        sub_type,
        plugin_name,
        attempt,
        asynchronous,
    } = spec;
    let serdes_ctx = SerdesContext::new(wire_id, ctx.execution_arn());

    // Serialize the result (ownership transfers to the serdes).
    //
    // A serialization failure is a LOCAL, deterministic, user-facing
    // failure, so it stays catchable, but the terminal FAIL is persisted
    // FIRST (issue #43). With the failure recorded, replay yields the
    // recorded FAIL instead of re-running the body: the body executes
    // exactly once, and a handler that catches the error branches on a
    // decision replay reproduces.
    //
    // The value serializes while `START` is in flight. A marked serdes
    // error ends the invocation, so an awaited step first awaits `START`:
    // a failed `START` must decide the outcome of the invocation, not the
    // retryable serdes fault.
    let serialized = match serialize_value(ctx, serdes, value, serdes_ctx.clone()).await {
        Ok(serialized) => serialized,
        Err(err) => {
            // An async step keeps its START wait before the FAIL. An
            // awaited step waits only before a marked error ends the
            // invocation.
            if asynchronous || crate::serdes::is_retryable_serdes_error(&*err) {
                await_start_write(ctx, &mut start).await?;
            }
            let op_err = step_serialization_error(
                ctx.route_serdes_error("serialize", wire_id, name, err)
                    .await,
            );
            // The fixed serialization wire type is the replay
            // discriminator: `replay_failure` matches it to reconstruct
            // `StepErrorKind::SerializationFailed`, so a handler that
            // branches on the kind takes the same path live and replayed.
            let wire = crate::error::serialization_failure_wire(&op_err);
            let update = build_fail_update(wire_id, name, sub_type, ctx.parent_wire_id(), &wire);
            if let Err(client_err) = write_outcome_after_start(ctx, &mut start, update).await? {
                return ctx.checkpoint_failure_unrecoverable(client_err).await;
            }
            return Err(op_err
                .with_operation(wire_id, CheckpointStatus::Failed.wire_str())
                .with_wire(wire));
        }
    };

    // Checkpoint SUCCEED with payload.
    let update = build_succeed_update(wire_id, name, sub_type, ctx.parent_wire_id(), &serialized);
    // An async step does not await `START` or `SUCCEED`: each write keeps
    // its place in the write order and goes on, so `SUCCEED` is sent after
    // `START`. A failed write fails the invocation, and
    // every invocation end waits for pending writes before it reports.
    //
    // Its end hooks travel with the update and run once the service
    // accepted it, as for an awaited step, after the step returned. The
    // response queues them with its change set, so they run before any
    // write answered by the same response or a later one returns: before
    // the end hook of the operation that encloses the step. They run
    // inside the plugin frames and the `tracing` span current here, the
    // ones an awaited step's end hooks run in. A failed write, or one that
    // is never sent, fires none.
    let plugins = ctx.shared_plugins().filter(|_| asynchronous);
    let write = match &plugins {
        Some(plugins) => {
            let task_cx = crate::task::TaskContext::current();
            let plugins = std::sync::Arc::clone(plugins);
            let hook_ctx = ctx.clone();
            let wire_id = wire_id.to_owned();
            let sub_type = sub_type.to_owned();
            let name = name.map(str::to_owned);
            let plugin_name = plugin_name.map(str::to_owned);
            let result = serialized.clone();
            ctx.submit_checkpoint_update_then(update, move || {
                task_cx.enter(|| {
                    succeeded_hooks(
                        &plugins,
                        &hook_ctx,
                        &wire_id,
                        &sub_type,
                        name.as_deref(),
                        plugin_name.as_deref(),
                        &result,
                        attempt,
                    );
                });
            })
        }
        None => ctx.submit_checkpoint_updates(vec![update]),
    };
    // An awaited step submitted `SUCCEED` behind its `START` before it
    // waits for `START`, so both can go out in one request (see
    // [`write_outcome_after_start`]). A failed `START` still fails the
    // invocation here, and `SUCCEED` is never recorded without it.
    if !asynchronous {
        await_start_write(ctx, &mut start).await?;
    }
    // A write that admission rejected is awaited, so the step stops there
    // as an awaited step does: the scope it runs in was abandoned, or the
    // invocation recorded a fatal error.
    if !asynchronous || write.is_rejected() {
        if let Err(err) = write.await {
            return ctx.checkpoint_failure_unrecoverable(err).await;
        }
        if !asynchronous && let Some(plugins) = ctx.plugins() {
            succeeded_hooks(
                plugins,
                ctx,
                wire_id,
                sub_type,
                name,
                plugin_name,
                &serialized,
                attempt,
            );
        }
    } else if let Some(plugins) = plugins {
        // A task polls the write, so the hooks run before
        // `on_invocation_end` even when no later write delivers them.
        plugins.after_write(async move {
            drop(write.await);
        });
    }

    // Return deserialized from the serialized form (round-trip parity).
    deserialize_result(ctx, name, serdes, serialized, serdes_ctx).await
}

/// Fires the end hooks of a step attempt whose `SUCCEED` the service
/// recorded: `on_attempt_end`, then `on_operation_end`, with the result
/// `serialized`.
#[expect(clippy::too_many_arguments)] // reason: the end hooks need the step's identity and result
fn succeeded_hooks(
    plugins: &crate::plugin::InvocationPlugins,
    ctx: &DurableContext,
    wire_id: &str,
    sub_type: &str,
    name: Option<&str>,
    plugin_name: Option<&str>,
    serialized: &str,
    attempt: u32,
) {
    crate::plugin::attempt_ended(
        plugins,
        step_info(ctx, wire_id, sub_type, name, plugin_name)
            .with_status(crate::OperationStatus::Succeeded)
            .with_result(Some(serialized.to_owned())),
        crate::plugin::AttemptEnd {
            attempt,
            outcome: crate::plugin::AttemptOutcome::Succeeded,
            error: None,
            ends_operation: true,
        },
    );
}

/// Handles a failed step: consult retry strategy, checkpoint accordingly.
///
/// `step_err` is `StepError::execution_failed` of the body's error when
/// the body failed, and `StepError::interrupted()` when an
/// `AtMostOnce` attempt started but recorded no outcome. The retry
/// strategy sees `step_err`, and the step returns it when the strategy
/// stops.
///
/// Returns `Ok` once a `RETRY` is recorded: the caller then waits for the
/// retry timer, or, after an accepted pause, for a terminal status only.
/// Returns the step error once a `FAIL` is recorded.
#[expect(clippy::too_many_arguments)] // reason: the subtype joins the inputs every outcome update needs
async fn handle_failure(
    ctx: &DurableContext,
    mut start: Option<SubmittedWrite>,
    wire_id: &str,
    name: Option<&str>,
    sub_type: &str,
    plugin_name: Option<&str>,
    retry_strategy: Option<&RetryStrategy>,
    on_pause: Option<&crate::OnPauseHook>,
    (step_err, wire): (StepError, crate::error::WireError),
    attempt: u32,
) -> Result<RetryRecorded, OperationError> {
    // `wire` is the failure record derived once for the error: by the runner
    // for a live attempt, by `interrupted_failure` for an interrupted one.
    // The RETRY or FAIL record and the attempt-end hooks all use it.
    // A plugin sees no hook for an interrupted attempt, as JS: no hook saw
    // that attempt start in this invocation.
    let plugins = ctx
        .plugins()
        .filter(|_| !matches!(step_err.kind(), StepErrorKind::Interrupted));
    // Fires the attempt-end hooks once the outcome write returned `Ok`.
    let attempt_ended = |status: crate::OperationStatus, ends_operation: bool| {
        if let Some(plugins) = plugins {
            crate::plugin::attempt_ended(
                plugins,
                step_info(ctx, wire_id, sub_type, name, plugin_name)
                    .with_status(status)
                    .with_error(Some(wire.clone())),
                crate::plugin::AttemptEnd {
                    attempt,
                    outcome: crate::plugin::AttemptOutcome::Failed,
                    error: Some(wire.clone()),
                    ends_operation,
                },
            );
        }
    };

    // Consult the retry strategy. The strategy sees the live escaping
    // error through the step error's `source()`. The step's own strategy
    // wins, then the handler's default, then the SDK default.
    let decision = if let Some(strategy) = retry_strategy {
        strategy(&step_err, attempt)
    } else if let Some(strategy) = ctx.default_retry_strategy() {
        strategy(&step_err, attempt)
    } else {
        default_retry_strategy()(&step_err, attempt)
    };

    match decision {
        RetryDecision::Retry { delay, pause } => {
            // Checkpoint RETRY with delay. Round fractional delays UP so the
            // retry never fires earlier than requested (1.9s -> 2s), enforce
            // a 1-second minimum, and clamp to i32::MAX.
            let whole_secs = delay
                .as_secs()
                .saturating_add(u64::from(delay.subsec_nanos() > 0));
            let delay_secs = i32::try_from(whole_secs.max(1)).unwrap_or(i32::MAX);
            let update = build_retry_update(
                wire_id,
                name,
                sub_type,
                ctx.parent_wire_id(),
                &wire,
                delay_secs,
            );
            // The RETRY is saved before the pause is requested. A RETRY
            // that the service answers without a token, or that is dropped
            // for a finished ancestor, never resolves, so no pause is
            // requested.
            if let Err(client_err) = write_outcome_after_start(ctx, &mut start, update).await? {
                return ctx.checkpoint_failure_unrecoverable(client_err).await;
            }
            attempt_ended(crate::OperationStatus::Pending, false);
            // Only a body that failed in this invocation pauses. After an
            // accepted pause, the caller waits for a terminal status only:
            // the invocation suspends once no other SDK work runs, and the
            // service holds the next invocation until the execution is
            // resumed. A failed or unsupported pause waits for the retry as
            // usual.
            if !pause || matches!(step_err.kind(), StepErrorKind::Interrupted) {
                return Ok(RetryRecorded::NotPaused);
            }
            // One activity permit covers the pause call and the `on_pause`
            // hook, so the invocation does not suspend for lack of work
            // between them or while the hook runs. Another branch's
            // checkpoint after the pause is answered without a token, and
            // that answer ends the invocation even while the hook runs.
            let paused = ctx
                .hold_activity(async {
                    if !request_pause(ctx, wire_id, name, attempt).await {
                        return false;
                    }
                    if let Some(hook) = on_pause {
                        let info = StepPauseInfo {
                            durable_execution_arn: ctx.execution_arn().to_owned(),
                            step_name: plugin_name.or(name).map(str::to_owned),
                            step_id: wire_id.to_owned(),
                            attempt,
                            error: step_err,
                        };
                        run_on_pause(hook, info).await;
                    }
                    true
                })
                .await;
            Ok(if paused {
                RetryRecorded::Paused
            } else {
                RetryRecorded::NotPaused
            })
        }
        RetryDecision::Stop => {
            // Checkpoint FAIL (permanent).
            let update = build_fail_update(wire_id, name, sub_type, ctx.parent_wire_id(), &wire);
            if let Err(client_err) = write_outcome_after_start(ctx, &mut start, update).await? {
                return ctx.checkpoint_failure_unrecoverable(client_err).await;
            }
            attempt_ended(crate::OperationStatus::Failed, true);

            // The step returns the error the strategy saw, as the JS SDK
            // does: the kind stays the one the strategy saw, and the
            // escaping error stays reachable through `source()`.
            Err(
                OperationError::from_kind(OperationErrorKind::Step(step_err))
                    .with_operation(wire_id, CheckpointStatus::Failed.wire_str())
                    .with_wire(wire),
            )
        }
    }
}

/// How [`handle_failure`] ended once it recorded a `RETRY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryRecorded {
    /// The service accepted the pause request.
    Paused,
    /// No pause was requested, the transport cannot pause, or the pause
    /// call failed.
    NotPaused,
}

/// The `ClientToken` of the pause after the failed `attempt` of the step
/// `wire_id`: the SHA-256 of `pause:<execution ARN>:<wire ID>:<attempt>`,
/// as 64 lowercase hex characters. It is the same when the attempt runs
/// again, and differs across executions and attempts.
fn pause_client_token(execution_arn: &str, wire_id: &str, attempt: u32) -> String {
    crate::engine::compute_wire_id_public(&format!("pause:{execution_arn}:{wire_id}:{attempt}"))
}

/// The message of the warning a failed pause call logs.
fn pause_failure_warning(
    label: &str,
    attempt: u32,
    err: &crate::client::ExecutionClientError,
) -> String {
    let cause = if crate::client::is_pause_conflict(err) {
        "The execution has closed (for example, stopped) or is already paused."
    } else {
        "One possible cause is that the execution role does not allow \
         lambda:PauseDurableExecution."
    };
    format!(
        "Could not pause the execution after step \"{label}\" failed attempt {attempt}: {err}. \
         The step retries as usual. {cause}"
    )
}

/// Asks the service to pause the execution after the failed `attempt` of
/// the step `wire_id`, and returns whether the service accepted it. A
/// transport without pause support or a failed call returns `false` and
/// leaves the normal retry in place; a failed call logs a warning.
///
/// The reason names the step, or its wire ID when it has no name. The
/// service accepts a step name of at most 256 characters in the `RETRY`
/// saved before this call, so the reason stays under the 1024-character
/// limit.
async fn request_pause(
    ctx: &DurableContext,
    wire_id: &str,
    name: Option<&str>,
    attempt: u32,
) -> bool {
    let label = name.unwrap_or(wire_id);
    let token = pause_client_token(ctx.execution_arn(), wire_id, attempt);
    let reason = format!("Step \"{label}\" failed attempt {attempt}");
    match ctx.pause_execution(&token, &reason).await {
        Some(Ok(())) => true,
        Some(Err(err)) => {
            tracing::warn!(
                operation_id = %wire_id,
                "{}",
                pause_failure_warning(label, attempt, &err)
            );
            false
        }
        None => false,
    }
}

/// The error and wire of an interrupted attempt. No body ran, so this
/// path derives its own wire, with the type the JS SDK records.
fn interrupted_failure() -> (StepError, crate::error::WireError) {
    let message: BoxError = STEP_INTERRUPTED_MESSAGE.into();
    let wire = crate::error::wire_error_for(&*message, STEP_INTERRUPTED_ERROR_TYPE);
    (StepError::interrupted(), wire)
}

// Update builders

fn build_start_update(
    wire_id: &str,
    name: Option<&str>,
    sub_type: &str,
    parent_wire_id: Option<&str>,
) -> OperationUpdate {
    let mut builder = OperationUpdate::builder()
        .id(wire_id)
        .r#type(OperationType::Step)
        .sub_type(sub_type)
        .action(OperationAction::Start);

    if let Some(n) = name {
        builder = builder.name(n);
    }

    if let Some(parent) = parent_wire_id {
        builder = builder.parent_id(parent);
    }

    // build() is infallible here: all required fields (id, type, action) set.
    #[expect(clippy::expect_used)] // reason: all required fields are set above
    builder
        .build()
        .expect("all required OperationUpdate fields set")
}

fn build_succeed_update(
    wire_id: &str,
    name: Option<&str>,
    sub_type: &str,
    parent_wire_id: Option<&str>,
    payload: &str,
) -> OperationUpdate {
    let mut builder = OperationUpdate::builder()
        .id(wire_id)
        .r#type(OperationType::Step)
        .sub_type(sub_type)
        .action(OperationAction::Succeed)
        .payload(payload);

    if let Some(n) = name {
        builder = builder.name(n);
    }

    if let Some(parent) = parent_wire_id {
        builder = builder.parent_id(parent);
    }

    #[expect(clippy::expect_used)] // reason: all required fields are set above
    builder
        .build()
        .expect("all required OperationUpdate fields set")
}

fn build_retry_update(
    wire_id: &str,
    name: Option<&str>,
    sub_type: &str,
    parent_wire_id: Option<&str>,
    error: &crate::error::WireError,
    delay_secs: i32,
) -> OperationUpdate {
    let mut builder = OperationUpdate::builder()
        .id(wire_id)
        .r#type(OperationType::Step)
        .sub_type(sub_type)
        .action(OperationAction::Retry)
        .error(error.to_error_object())
        .step_options(
            aws_sdk_lambda::types::StepOptions::builder()
                .next_attempt_delay_seconds(delay_secs)
                .build(),
        );

    if let Some(n) = name {
        builder = builder.name(n);
    }

    if let Some(parent) = parent_wire_id {
        builder = builder.parent_id(parent);
    }

    #[expect(clippy::expect_used)] // reason: all required fields are set above
    builder
        .build()
        .expect("all required OperationUpdate fields set")
}

fn build_fail_update(
    wire_id: &str,
    name: Option<&str>,
    sub_type: &str,
    parent_wire_id: Option<&str>,
    error: &crate::error::WireError,
) -> OperationUpdate {
    let mut builder = OperationUpdate::builder()
        .id(wire_id)
        .r#type(OperationType::Step)
        .sub_type(sub_type)
        .action(OperationAction::Fail)
        .error(error.to_error_object());

    if let Some(n) = name {
        builder = builder.name(n);
    }

    if let Some(parent) = parent_wire_id {
        builder = builder.parent_id(parent);
    }

    #[expect(clippy::expect_used)] // reason: all required fields are set above
    builder
        .build()
        .expect("all required OperationUpdate fields set")
}

// Serialization helpers

/// Serializes a step value through the configured serdes.
///
/// The serdes decides where its work runs (inline for `JsonSerdes`, one
/// blocking task for `FileSystemSerdes`); the SDK awaits the returned
/// future directly. Taking `value` by ownership keeps the future `Send`
/// without requiring `O: Sync`.
///
/// It returns the serdes error unchanged. The caller passes it to
/// [`DurableContext::route_serdes_error`] before any other handling.
async fn serialize_value<O, S: Serdes<O>>(
    ctx: &DurableContext,
    serdes: &S,
    value: O,
    serdes_ctx: SerdesContext,
) -> Result<String, BoxError> {
    ctx.hold_activity(serdes.serialize(value, serdes_ctx)).await
}

/// Deserializes a step wire string through the configured serdes.
///
/// A marked error ends the invocation
/// ([`DurableContext::route_serdes_error`]); any other error becomes
/// `SerializationFailed`.
async fn deserialize_result<O, S: Serdes<O>>(
    ctx: &DurableContext,
    name: Option<&str>,
    serdes: &S,
    serialized: String,
    serdes_ctx: SerdesContext,
) -> Result<O, OperationError> {
    let operation_id = serdes_ctx.operation_id().to_owned();
    match ctx
        .hold_activity(serdes.deserialize(serialized, serdes_ctx))
        .await
    {
        Ok(value) => Ok(value),
        Err(err) => Err(step_serialization_error(
            ctx.route_serdes_error("deserialize", &operation_id, name, err)
                .await,
        )),
    }
}

/// Wraps a serdes error as a step `SerializationFailed` operation error,
/// carrying the error itself as the source.
fn step_serialization_error(e: BoxError) -> OperationError {
    OperationError::from_kind(OperationErrorKind::Step(StepError::new(
        StepErrorKind::SerializationFailed,
        Some(e),
    )))
}

async fn replay_success<O, S: Serdes<O>>(
    ctx: &DurableContext,
    name: Option<&str>,
    serdes: &S,
    result: Option<String>,
    serdes_ctx: SerdesContext,
) -> Result<O, OperationError> {
    let payload = result.unwrap_or_else(|| "null".to_owned());
    deserialize_result(ctx, name, serdes, payload, serdes_ctx).await
}

/// Rebuilds a step error from the failure fields of a replayed record.
///
/// The recorded wire fields travel on the synthetic source (a
/// [`crate::error::ReplayedFailure`]) rather than being folded into a
/// message, so `kind()` remains meaningful after a replay and the
/// recorded `error_type` stays programmatically recoverable through a
/// `source()` downcast.
///
/// A record whose `error_type` is the serialization discriminator
/// ([`crate::error::SERIALIZATION_FAILED_ERROR_TYPE`]) reconstructs
/// `StepErrorKind::SerializationFailed`, the kind the live path yielded
/// after persisting that record (issue #43). A record whose `error_type`
/// is [`STEP_INTERRUPTED_ERROR_TYPE`] reconstructs
/// `StepErrorKind::Interrupted`, the kind the live path yielded after the
/// retry strategy stopped an interrupted `AtMostOnce` attempt.
/// Every other record is an
/// ordinary terminal step failure, which the live path yields as
/// `StepErrorKind::ExecutionFailed` after its retry strategy stopped, so
/// replay reconstructs the SAME kind: a handler that branches on the
/// kind takes the same path live and replayed.
fn replay_failure(wire: crate::error::WireError, wire_id: &str) -> OperationError {
    let kind = match wire.error_type() {
        Some(crate::error::SERIALIZATION_FAILED_ERROR_TYPE) => StepErrorKind::SerializationFailed,
        Some(STEP_INTERRUPTED_ERROR_TYPE) => StepErrorKind::Interrupted,
        _ => StepErrorKind::ExecutionFailed,
    };
    OperationError::from_kind(OperationErrorKind::Step(StepError::new(
        kind,
        Some(crate::error::ReplayedFailure::source_from(wire.clone())),
    )))
    .with_operation(wire_id, CheckpointStatus::Failed.wire_str())
    .with_wire(wire)
}

/// The wire `ErrorType` recorded for a step failure whose escaping error
/// carries no structured identity.
///
/// A step body returns `Result<O, BoxError>`, so the concrete error type
/// is erased *by the caller* before the SDK ever sees it: `?` boxes the
/// error at the user's call site, and Rust offers no runtime name for a
/// `dyn Error`. Rather than guessing one from a `Debug` rendering, the
/// SDK records this explicit generic name. An error that *does* carry
/// structured identity: an [`OperationError`], or a
/// [`crate::error::ReplayedFailure`]: records its registry name or its
/// original recorded type instead (see [`crate::error::wire_error_for`]).
const STEP_FALLBACK_ERROR_TYPE: &str = "Error";

/// The wire `ErrorType` recorded for an `AtMostOnce` attempt that
/// started but recorded no outcome. It is the name the JS SDK records.
const STEP_INTERRUPTED_ERROR_TYPE: &str = "StepInterruptedError";

#[cfg(test)]
#[expect(clippy::panic)]
// reason: test assertions with descriptive messages
// Tests deliberately spawn foreign (unblessed) tasks to exercise runtime
// behavior; production spawning is confined to the src/task.rs gateway.
#[expect(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::context::DurableContext;
    use crate::engine::CheckpointLog;
    use crate::plugin::recorder::UfHooks;
    use std::sync::Arc;

    // Replay tests

    #[tokio::test]
    async fn replay_success_deserializes_json() {
        let payload = "42".to_owned();
        let ctx = SerdesContext::new("op-1", "arn:test");
        let (dctx, _client) = context_over(Vec::new());
        let result: Result<i32, OperationError> =
            replay_success(&dctx, None, &crate::serdes::JsonSerdes, Some(payload), ctx).await;
        assert_eq!(result.unwrap(), 42);
    }

    #[tokio::test]
    async fn replay_success_null_returns_unit() {
        let ctx = SerdesContext::new("op-1", "arn:test");
        let (dctx, _client) = context_over(Vec::new());
        let result: Result<(), OperationError> =
            replay_success(&dctx, None, &crate::serdes::JsonSerdes, None, ctx).await;
        assert!(result.is_ok());
    }

    #[test]
    fn replay_failure_keeps_kind_and_wire_fields_apart() {
        let wire = crate::error::WireError::new(Some("TypeError"), Some("bad input"));
        let err = replay_failure(wire, "wire-1");
        // kind() is meaningful after a replay: an ordinary terminal step
        // failure replays as ExecutionFailed, the kind the live path
        // yielded.
        let OperationErrorKind::Step(step_err) = err.kind() else {
            unreachable!("replay builds a step error");
        };
        let StepErrorKind::ExecutionFailed = step_err.kind() else {
            unreachable!("ordinary failures replay as ExecutionFailed");
        };
        // The type is NOT folded into the message: the frame stays clean...
        assert_eq!(err.to_string(), "operation error: step");
        // ...and the recorded fields are programmatically recoverable.
        let source = std::error::Error::source(step_err).expect("synthetic source");
        let replayed = source
            .downcast_ref::<crate::error::ReplayedFailure>()
            .expect("replay source is a ReplayedFailure");
        assert_eq!(replayed.error_type(), Some("TypeError"));
        assert_eq!(replayed.error_message(), Some("bad input"));
        // The wire record, operation id, and status are reachable.
        assert_eq!(err.operation_id(), Some("wire-1"));
        assert_eq!(err.status(), Some("FAILED"));
        assert_eq!(
            err.wire().and_then(crate::error::WireError::error_type),
            Some("TypeError")
        );
        // The chain renders the recorded message via the alternate form:
        // without folding the type into the text.
        let chain = format!("{err:#}");
        assert!(chain.contains("bad input"), "got: {chain}");
        assert!(
            !chain.contains("TypeError"),
            "type must not fold into text: {chain}"
        );
    }

    #[test]
    fn replay_failure_empty_record_displays_unknown() {
        let err = replay_failure(crate::error::WireError::default(), "wire-1");
        let chain = format!("{err:#}");
        assert!(chain.contains("unknown error"), "got: {chain}");
    }

    #[test]
    fn replay_failure_serialization_discriminator_keeps_its_kind() {
        let wire = crate::error::WireError::new(
            Some(crate::error::SERIALIZATION_FAILED_ERROR_TYPE),
            Some("bad payload"),
        );
        let err = replay_failure(wire, "wire-1");
        let OperationErrorKind::Step(step_err) = err.kind() else {
            unreachable!("replay builds a step error");
        };
        assert!(matches!(
            step_err.kind(),
            StepErrorKind::SerializationFailed
        ));
    }

    // Serialization tests

    #[tokio::test]
    async fn serialize_deserialize_round_trip() {
        let ctx = SerdesContext::new("op-1", "arn:test");
        let (dctx, _client) = context_over(Vec::new());
        let serialized = serialize_value(
            &dctx,
            &crate::serdes::JsonSerdes,
            "hello".to_owned(),
            ctx.clone(),
        )
        .await
        .unwrap();
        let deserialized: String =
            deserialize_result(&dctx, None, &crate::serdes::JsonSerdes, serialized, ctx)
                .await
                .unwrap();
        assert_eq!(deserialized, "hello");
    }

    #[tokio::test]
    async fn serialize_with_custom_serdes_uppercases() {
        struct Upper;
        impl Serdes<String> for Upper {
            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn serialize(
                &self,
                value: String,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(serde_json::to_string(&value)?.to_uppercase())
            }
            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn deserialize(
                &self,
                wire: String,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(serde_json::from_str(&wire)?)
            }
        }
        let ctx = SerdesContext::new("op-1", "arn:test");
        let (dctx, _client) = context_over(Vec::new());
        let result = serialize_value(&dctx, &Upper, "hello".to_owned(), ctx)
            .await
            .unwrap();
        assert_eq!(result, "\"HELLO\"");
    }

    // Default retry strategy tests

    #[test]
    fn default_retry_stops_at_max_attempts() {
        let strategy = default_retry_strategy();
        let err = StepError::new(StepErrorKind::ExecutionFailed, Some("fail".into()));
        // Attempt 6 should stop (max_attempts = 6).
        let decision = strategy(&err, 6);
        assert_eq!(decision, RetryDecision::Stop);
    }

    #[test]
    fn default_retry_retries_below_max() {
        let strategy = default_retry_strategy();
        let err = StepError::new(StepErrorKind::ExecutionFailed, Some("fail".into()));
        let decision = strategy(&err, 1);
        match decision {
            RetryDecision::Retry { delay, .. } => {
                // With full jitter on 5s base, delay should be 1-5s.
                assert!(delay.as_secs() >= 1);
                assert!(delay.as_secs() <= 5);
            }
            RetryDecision::Stop => panic!("expected retry for attempt 1"),
        }
    }

    #[test]
    fn default_retry_delay_grows_with_attempts() {
        // Attempt 5: base = 5 * 2^4 = 80, capped at 60.
        // With full jitter: [0, 60] → rounded: [1, 60].
        let strategy = default_retry_strategy();
        let err = StepError::new(StepErrorKind::ExecutionFailed, Some("fail".into()));
        let decision = strategy(&err, 5);
        match decision {
            RetryDecision::Retry { delay, .. } => {
                // Max possible is 60s.
                assert!(delay.as_secs() <= 60);
                assert!(delay.as_secs() >= 1);
            }
            RetryDecision::Stop => panic!("expected retry for attempt 5"),
        }
    }

    // Live execution tests (with mock client)

    #[tokio::test]
    async fn step_live_success_checkpoints_and_returns() {
        use crate::client::InMemoryExecutionClient;

        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let log = Arc::new(CheckpointLog::empty());
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client,
            "token0".to_owned(),
        );
        let op_id = ctx.mint_id();
        let closure = |_: StepContext| async { Ok::<i32, BoxError>(42) };

        let exec = StepExecution {
            ctx,
            op_id,
            name: Some("test-step".to_owned()),
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let result = exec.execute().await;
        assert_eq!(result.unwrap(), 42);
    }

    /// A handler-level default retry strategy decides for a step that sets
    /// none.
    #[tokio::test]
    async fn handler_default_retry_strategy_stops_normal_failure() {
        let (ctx, client) = context_over(Vec::new());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_by_strategy = Arc::clone(&seen);
        let ctx = ctx.with_default_retry_strategy(Some(Arc::new(
            move |err: &StepError, attempt: u32| {
                seen_by_strategy
                    .lock()
                    .expect("strategy log lock")
                    .push((err.kind().to_string(), attempt));
                RetryDecision::Stop
            },
        )));
        let op_id = ctx.mint_id();
        let exec = StepExecution {
            ctx,
            op_id,
            name: Some("s".to_owned()),
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: |_: StepContext| async { Err::<i32, BoxError>("boom".into()) },
            _marker: std::marker::PhantomData,
        };
        let result = tokio::time::timeout(Duration::from_secs(5), exec.execute())
            .await
            .expect("the default stopped the step instead of waiting for a retry");
        result.expect_err("the default stopped the step");
        assert_eq!(
            *seen.lock().expect("strategy log lock"),
            [("execution failed".to_owned(), 1)]
        );
        let fail = recorded_error_for(&client, &OperationAction::Fail);
        assert_eq!(fail.error_message(), Some("boom"));
    }

    /// The handler default can retry a step that sets no strategy.
    #[tokio::test]
    async fn handler_default_retry_strategy_retries_normal_failure() {
        let (ctx, client) = context_over(Vec::new());
        let ctx =
            ctx.with_default_retry_strategy(Some(Arc::new(|_err: &StepError, _attempt: u32| {
                RetryDecision::retry(Duration::from_secs(7))
            })));
        let op_id = ctx.mint_id();
        let exec = StepExecution {
            ctx,
            op_id,
            name: Some("s".to_owned()),
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: |_: StepContext| async { Err::<i32, BoxError>("boom".into()) },
            _marker: std::marker::PhantomData,
        };
        let signal = Arc::clone(exec.ctx.coordinator());
        let ownership = Arc::clone(exec.ctx.task_ownership());
        let outcome = crate::driver::test_support::outcome_of(
            exec.ctx.clone(),
            ownership,
            signal,
            exec.execute(),
        )
        .await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        let retry = recorded_error_for(&client, &OperationAction::Retry);
        assert_eq!(retry.error_message(), Some("boom"));
        let updates = client.recorded_updates();
        let retry_update = updates
            .iter()
            .find(|u| matches!(u.action(), OperationAction::Retry))
            .expect("a Retry update must be recorded");
        let delay = retry_update
            .step_options()
            .and_then(aws_sdk_lambda::types::StepOptions::next_attempt_delay_seconds)
            .expect("Retry update must carry NextAttemptDelaySeconds");
        assert_eq!(delay, 7, "the handler default's delay must be used");
    }

    /// A step's own strategy wins over the handler default.
    #[tokio::test]
    async fn own_retry_strategy_wins_over_handler_default() {
        let (ctx, client) = context_over(Vec::new());
        let default_calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let default_calls_by_strategy = Arc::clone(&default_calls);
        let ctx = ctx.with_default_retry_strategy(Some(Arc::new(
            move |_err: &StepError, _attempt: u32| {
                default_calls_by_strategy.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                RetryDecision::Stop
            },
        )));
        let op_id = ctx.mint_id();
        let exec = StepExecution {
            ctx,
            op_id,
            name: Some("s".to_owned()),
            retry_strategy: Some(Box::new(|_err: &StepError, _attempt: u32| {
                RetryDecision::retry(Duration::from_secs(1))
            })),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: |_: StepContext| async { Err::<i32, BoxError>("boom".into()) },
            _marker: std::marker::PhantomData,
        };
        let signal = Arc::clone(exec.ctx.coordinator());
        let ownership = Arc::clone(exec.ctx.task_ownership());
        let outcome = crate::driver::test_support::outcome_of(
            exec.ctx.clone(),
            ownership,
            signal,
            exec.execute(),
        )
        .await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        assert!(
            client
                .recorded_updates()
                .iter()
                .any(|u| *u.action() == OperationAction::Retry)
        );
        assert_eq!(
            default_calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the step's own strategy wins"
        );
    }

    #[tokio::test]
    async fn per_operation_serdes_serializes_step_result() {
        use crate::client::InMemoryExecutionClient;

        // A per-operation serdes that uppercases on serialize and lowercases
        // on deserialize. The execution-wide serdes slot was removed with
        // the generic trait; per-operation configuration is the only path.
        struct Upper;
        impl Serdes<String> for Upper {
            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn serialize(
                &self,
                value: String,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(serde_json::to_string(&value)?.to_uppercase())
            }
            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn deserialize(
                &self,
                wire: String,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(serde_json::from_str(&wire.to_lowercase())?)
            }
        }

        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let log = Arc::new(CheckpointLog::empty());
        let ctx = DurableContext::new_root_with_client_and_defaults(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client.clone(),
            "token0".to_owned(),
            Duration::ZERO,
            0,
            None,
        );
        let op_id = ctx.mint_id();
        let closure = |_: StepContext| async { Ok::<String, BoxError>("hello".to_owned()) };

        let exec = StepExecution {
            ctx,
            op_id,
            name: Some("greet".to_owned()),
            retry_strategy: None,
            serdes: Upper,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        // The step returns the round-tripped value.
        let result = exec.execute().await;
        assert_eq!(result.unwrap(), "hello");

        // The Succeed checkpoint payload was serialized by the configured
        // serdes (uppercased). Without the serdes the payload would be the
        // plain "\"hello\"".
        let updates = client.recorded_updates();
        let succeed = updates
            .iter()
            .find(|u| matches!(u.action(), OperationAction::Succeed))
            .expect("a Succeed update must be recorded");
        assert_eq!(
            succeed.payload(),
            Some("\"HELLO\""),
            "the per-operation serdes must serialize the step result"
        );
    }

    #[tokio::test]
    async fn step_replay_returns_frozen_result_without_re_executing() {
        use crate::engine::{CheckpointLog, CheckpointRecord};
        use std::sync::atomic::{AtomicBool, Ordering};

        let executed = Arc::new(AtomicBool::new(false));
        let executed_clone = Arc::clone(&executed);

        // Build a checkpoint log with a succeeded record at position "1".
        // The log is keyed by wire ID (hash of positional "1"), matching
        // how parse_inline_operations stores records from the backend.
        let wire_key = crate::engine::compute_wire_id_public("1");
        let record = CheckpointRecord {
            id: wire_key.clone(),
            status: CheckpointStatus::Succeeded,
            result: Some("99".to_owned()),
            error_type: None,
            error_message: None,
            error_data: None,
            stack_trace: None,
            attempt: 0,
            invoke_result: None,
            invoke_error_type: None,
            invoke_error_message: None,
            invoke_error_data: None,
            invoke_stack_trace: None,
            replay_children: false,
            callback_id: None,
            op_type: None,
            sub_type: None,
            due_at: None,
            op_name: None,
            parent_id: None,
            start_timestamp: None,
            end_timestamp: None,
        };
        let log = Arc::new(CheckpointLog::from_records(vec![(wire_key, record)]));
        let ctx = DurableContext::new_root(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
        );
        let op_id = ctx.mint_id(); // This mints "1"

        let closure = move |_: StepContext| {
            executed_clone.store(true, Ordering::SeqCst);
            async { Ok::<i32, BoxError>(0) }
        };

        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let result = exec.execute().await;
        assert_eq!(result.unwrap(), 99);
        assert!(
            !executed.load(Ordering::SeqCst),
            "closure should NOT execute during replay"
        );
    }

    #[tokio::test]
    async fn step_replay_failure_returns_error_without_re_executing() {
        use crate::engine::{CheckpointLog, CheckpointRecord};
        use std::sync::atomic::{AtomicBool, Ordering};

        let executed = Arc::new(AtomicBool::new(false));
        let executed_clone = Arc::clone(&executed);

        let wire_key = crate::engine::compute_wire_id_public("1");
        let record = CheckpointRecord {
            id: wire_key.clone(),
            status: CheckpointStatus::Failed,
            result: None,
            error_type: Some("CustomError".to_owned()),
            error_message: Some("it broke".to_owned()),
            error_data: None,
            stack_trace: None,
            attempt: 0,
            invoke_result: None,
            invoke_error_type: None,
            invoke_error_message: None,
            invoke_error_data: None,
            invoke_stack_trace: None,
            replay_children: false,
            callback_id: None,
            op_type: None,
            sub_type: None,
            due_at: None,
            op_name: None,
            parent_id: None,
            start_timestamp: None,
            end_timestamp: None,
        };
        let log = Arc::new(CheckpointLog::from_records(vec![(wire_key, record)]));
        let ctx = DurableContext::new_root(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
        );
        let op_id = ctx.mint_id();

        let closure = move |_: StepContext| {
            executed_clone.store(true, Ordering::SeqCst);
            async { Ok::<String, BoxError>("should not run".to_owned()) }
        };

        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let result = exec.execute().await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(err_msg.contains("it broke"), "got: {err_msg}");
        // The recorded type is wire data, not display text.
        assert_eq!(
            err.wire().and_then(crate::error::WireError::error_type),
            Some("CustomError")
        );
        assert!(
            !executed.load(Ordering::SeqCst),
            "closure should NOT execute during replay"
        );
    }

    #[tokio::test]
    async fn step_retry_then_stop_on_exhaustion() {
        use crate::client::InMemoryExecutionClient;

        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let log = Arc::new(CheckpointLog::empty());
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client,
            "token0".to_owned(),
        );
        let op_id = ctx.mint_id();

        // A strategy that stops immediately (max_attempts = 1).
        let no_retry: RetryStrategy =
            Box::new(|_err: &StepError, _attempt: u32| RetryDecision::Stop);

        let closure = |_: StepContext| async { Err::<i32, BoxError>("always fails".into()) };

        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: Some(no_retry),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let result = exec.execute().await;
        assert!(result.is_err());
        let err_msg = format!("{:#}", result.unwrap_err());
        assert!(
            err_msg.contains("retries exhausted") || err_msg.contains("always fails"),
            "got: {err_msg}"
        );
    }

    /// A root context on the in-memory client, with `hooks` as the
    /// invocation's plugin, and the checkpoint buffer window `window`.
    fn context_with_plugin(
        hooks: &crate::plugin::test_support::OpHooks,
        window: Duration,
    ) -> (DurableContext, Arc<crate::client::InMemoryExecutionClient>) {
        let client = Arc::new(crate::client::InMemoryExecutionClient::new(Vec::new()));
        let ctx = DurableContext::new_root_with_client_and_defaults(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(CheckpointLog::empty()),
            Arc::clone(&client) as Arc<dyn crate::client::ExecutionClient>,
            "token0".to_owned(),
            window,
            0,
            Some(hooks.plugins()),
        );
        (ctx, client)
    }

    #[tokio::test]
    async fn hooks_run_outside_the_token_lock() {
        let lock: Arc<std::sync::OnceLock<Arc<tokio::sync::Mutex<String>>>> = Arc::default();
        let probe_lock = Arc::clone(&lock);
        let hooks = crate::plugin::test_support::OpHooks::probing(move || {
            let free = probe_lock
                .get()
                .is_some_and(|mutex| mutex.try_lock().is_ok());
            free.to_string()
        });
        let (ctx, _client) = context_with_plugin(&hooks, Duration::ZERO);
        lock.set(ctx.checkpoint_token_mutex()).expect("set once");
        let value = ctx.step(|_| async { Ok(1_u32) }).name("a").await.unwrap();
        assert_eq!(value, 1);
        let probes: Vec<String> = hooks.records().into_iter().map(|r| r.probe).collect();
        assert_eq!(probes, ["true"; 4]);
    }

    #[tokio::test]
    async fn hooks_run_on_the_operation_task() {
        let hooks = crate::plugin::test_support::OpHooks::probing(|| {
            format!("{:?}", tokio::task::try_id())
        });
        let (ctx, _client) = context_with_plugin(&hooks, Duration::ZERO);
        let body_task = Arc::new(std::sync::Mutex::new(None));
        let seen = Arc::clone(&body_task);
        let value = ctx
            .step(move |_| async move {
                *seen.lock().unwrap() = tokio::task::try_id();
                Ok(1_u32)
            })
            .name("a")
            .spawn()
            .await
            .unwrap();
        assert_eq!(value, 1);
        let body = body_task.lock().unwrap().expect("the body ran on a task");
        let records = hooks.records();
        let probe_of = |hook: &str| {
            records
                .iter()
                .find(|r| r.hook == hook)
                .map(|r| r.probe.clone())
                .expect("the hook ran")
        };
        let expected = format!("{:?}", Some(body));
        assert_eq!(probe_of("attempt_end"), expected);
        assert_eq!(probe_of("end"), expected);
    }

    #[tokio::test]
    async fn no_plugins_keeps_checkpoint_updates() {
        let (ctx, client) = context_over(Vec::new());
        assert!(ctx.plugins().is_none());
        let value = ctx.step(|_| async { Ok(1_u32) }).name("a").await.unwrap();
        assert_eq!(value, 1);
        let updates = client.recorded_updates();
        let wire_id = crate::engine::compute_wire_id_public("1");
        let fields: Vec<_> = updates
            .iter()
            .map(|u| {
                (
                    u.id().to_owned(),
                    u.r#type().clone(),
                    u.sub_type().map(str::to_owned),
                    u.name().map(str::to_owned),
                    u.action().clone(),
                    u.payload().map(str::to_owned),
                    u.parent_id().map(str::to_owned),
                    u.error().is_some(),
                )
            })
            .collect();
        let step = |action, payload: Option<&str>| {
            (
                wire_id.clone(),
                OperationType::Step,
                Some(STEP_SUB_TYPE.to_owned()),
                Some("a".to_owned()),
                action,
                payload.map(str::to_owned),
                None,
                false,
            )
        };
        assert_eq!(
            fields,
            [
                step(OperationAction::Start, None),
                step(OperationAction::Succeed, Some("1")),
            ]
        );
    }

    /// The SDK's in-memory client returns no record, so the end infos of a
    /// failed step carry the error the SDK wrote.
    #[tokio::test]
    async fn failed_step_end_infos_carry_the_written_error() {
        let hooks = crate::plugin::test_support::OpHooks::default();
        let (ctx, _client) = context_with_plugin(&hooks, Duration::ZERO);
        let err = ctx
            .step(|_| async { Err::<u32, BoxError>("boom".into()) })
            .name("a")
            .retry_strategy(|_err, _attempt| RetryDecision::Stop)
            .await
            .unwrap_err();
        assert!(err.wire().is_some());
        let records = hooks.records();
        let ends: Vec<_> = records
            .iter()
            .filter(|r| r.hook == "attempt_end" || r.hook == "end")
            .collect();
        assert_eq!(ends.len(), 2);
        let attempt_end = ends.first().expect("an attempt end");
        assert_eq!(attempt_end.error.as_deref(), Some("boom"));
        assert_eq!(attempt_end.status, Some(crate::OperationStatus::Failed));
    }

    /// A root context on the in-memory client over `records`, with the
    /// recorder's `p0` and `p1` as the invocation's plugins and no
    /// checkpoint buffer window.
    fn uf_context(
        hooks: &UfHooks,
        records: Vec<(String, crate::engine::CheckpointRecord)>,
    ) -> (DurableContext, Arc<crate::client::InMemoryExecutionClient>) {
        let client = Arc::new(crate::client::InMemoryExecutionClient::new(Vec::new()));
        let ctx = DurableContext::new_root_with_client_and_defaults(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(CheckpointLog::from_records(records)),
            Arc::clone(&client) as Arc<dyn crate::client::ExecutionClient>,
            "token0".to_owned(),
            Duration::ZERO,
            0,
            Some(hooks.plugins()),
        );
        (ctx, client)
    }

    /// Drives `fut` on `ctx`'s invocation driver to its outcome.
    async fn drive<F>(ctx: &DurableContext, fut: F) -> crate::driver::InvocationOutcome
    where
        F: IntoFuture + Send + 'static,
        F::IntoFuture: Send + 'static,
    {
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, fut).await
    }

    /// The first update `client` recorded for `name` with `action`.
    fn update_of(
        client: &crate::client::InMemoryExecutionClient,
        name: &str,
        action: &OperationAction,
    ) -> Option<OperationUpdate> {
        client
            .recorded_updates()
            .into_iter()
            .find(|u| u.name() == Some(name) && u.action() == action)
    }

    /// `(type, message)` of a wire error.
    fn type_and_message(wire: &crate::error::WireError) -> (Option<String>, Option<String>) {
        (
            wire.error_type().map(str::to_owned),
            wire.error_message().map(str::to_owned),
        )
    }

    /// `(type, message)` of the error object of `update`.
    fn update_error(update: &OperationUpdate) -> (Option<String>, Option<String>) {
        let error = update.error().expect("the update carries an error object");
        (
            error.error_type().map(str::to_owned),
            error.error_message().map(str::to_owned),
        )
    }

    /// The user-function records of one live attempt, in `p0`'s order.
    const LIVE_ATTEMPT: [&str; 6] = [
        "attempt_start",
        "uf_start",
        "wrap_enter",
        "wrap_exit",
        "uf_end",
        "attempt_end",
    ];

    /// Rule 7.8: an interrupted `AtMostOnce` attempt runs no
    /// body and fires no user-function hook; it records a RETRY. The next
    /// attempt is a user function.
    #[tokio::test]
    async fn interrupted_attempt_fires_no_user_function_hook() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let runs = Arc::new(AtomicU32::new(0));
        let step = |ctx: &DurableContext, runs: &Arc<AtomicU32>| {
            let runs = Arc::clone(runs);
            ctx.step(move |_| async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(42_u32)
            })
            .name("s")
            .semantics(StepSemantics::AtMostOnce)
            .retry_strategy(|_err, _attempt| RetryDecision::retry(Duration::from_secs(1)))
        };

        // Invocation 1: attempt 1 is STARTED.
        let hooks = UfHooks::default();
        let (ctx, client) = uf_context(
            &hooks,
            vec![step_record(CheckpointStatus::Started, 0, None)],
        );
        let outcome = drive(&ctx, step(&ctx, &runs)).await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        assert_eq!(runs.load(Ordering::SeqCst), 0, "the body did not run");
        let retry = recorded_error_for(&client, &OperationAction::Retry);
        assert_eq!(retry.error_type(), Some(STEP_INTERRUPTED_ERROR_TYPE));
        assert!(!hooks.any_user_function_record(), "{:?}", hooks.records());

        // Invocation 2: the retry timer fired, so attempt 2 runs.
        let hooks = UfHooks::default();
        let (ctx, _client) =
            uf_context(&hooks, vec![step_record(CheckpointStatus::Ready, 1, None)]);
        assert_eq!(step(&ctx, &runs).await.unwrap(), 42);
        let mut expected = vec!["start"];
        expected.extend(LIVE_ATTEMPT);
        expected.push("end");
        assert_eq!(hooks.hooks_of("s"), expected);
        assert_eq!(hooks.find("s", "uf_start").info_attempt, Some(2));
        assert_eq!(hooks.find("s", "uf_end").ok, Some(true));
    }

    /// Rule 7.8: a step in its retry delay runs no body, builds no node
    /// and fires no user-function hook.
    #[tokio::test]
    async fn retry_wait_fires_no_user_function_hook() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let runs = Arc::new(AtomicU32::new(0));
        let step = |ctx: &DurableContext, runs: &Arc<AtomicU32>| {
            let runs = Arc::clone(runs);
            ctx.step(move |_| async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Err::<u32, BoxError>("transient".into())
            })
            .name("s")
            .retry_strategy(|_err, _attempt| RetryDecision::retry(Duration::from_secs(10)))
        };

        // Invocation 1: attempt 1 fails and schedules a 10 s retry.
        let hooks = UfHooks::default();
        let (ctx, client) = uf_context(&hooks, Vec::new());
        let outcome = drive(&ctx, step(&ctx, &runs)).await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let mut expected = vec!["start"];
        expected.extend(LIVE_ATTEMPT);
        assert_eq!(hooks.hooks_of("s"), expected);
        assert_eq!(hooks.find("s", "uf_end").ok, Some(false));
        assert!(update_of(&client, "s", &OperationAction::Retry).is_some());

        // Invocation 2 starts within the delay: the record is PENDING.
        let hooks = UfHooks::default();
        let (wire_key, mut record) = step_record(CheckpointStatus::Pending, 1, None);
        record.due_at = Some(std::time::SystemTime::now() + Duration::from_secs(10));
        let (ctx, client) = uf_context(&hooks, vec![(wire_key, record)]);
        let outcome = drive(&ctx, step(&ctx, &runs)).await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "no body ran in invocation 2"
        );
        assert!(!hooks.any_user_function_record(), "{:?}", hooks.records());
        assert!(
            client.recorded_updates().is_empty(),
            "the step stays PENDING: {:?}",
            client.recorded_updates()
        );
    }

    /// The end hook runs before the outcome is checkpointed: the START is
    /// recorded, the SUCCEED is not.
    #[tokio::test]
    async fn end_hook_before_outcome_record() {
        let client_cell: Arc<std::sync::OnceLock<Arc<crate::client::InMemoryExecutionClient>>> =
            Arc::default();
        let probe_client = Arc::clone(&client_cell);
        let hooks = UfHooks::probing(move || {
            let actions: Vec<String> = probe_client
                .get()
                .map(|client| client.recorded_updates())
                .unwrap_or_default()
                .iter()
                .map(|u| format!("{:?}", u.action()))
                .collect();
            actions.join(",")
        });
        let (ctx, client) = uf_context(&hooks, Vec::new());
        client_cell.set(Arc::clone(&client)).expect("set once");
        // The body starts before its START is written, so it returns once
        // the client has the START: the end hook then sees it.
        let body_client = Arc::clone(&client);
        let value = ctx
            .step(move |_| async move {
                for _ in 0..1000 {
                    if update_of(&body_client, "s", &OperationAction::Start).is_some() {
                        return Ok(1_u32);
                    }
                    tokio::task::yield_now().await;
                }
                Err("the START was never written".into())
            })
            .name("s")
            .await
            .unwrap();
        assert_eq!(value, 1);
        assert_eq!(hooks.find("s", "uf_end").probe, "Start");
        assert!(update_of(&client, "s", &OperationAction::Succeed).is_some());
    }

    /// A failed body's wire is derived once, in the runner: the error's
    /// `Display` runs once, and the end hook's wire is the wire of
    /// `on_attempt_end`, where it fires, and of the FAIL or flat
    /// `BatchItem`.
    #[tokio::test]
    async fn failed_body_wire_derived_once() {
        use crate::plugin::recorder::Counted;

        // A step that the retry strategy stops.
        let hooks = UfHooks::default();
        let (ctx, client) = uf_context(&hooks, Vec::new());
        let dc = Counted::new();
        let body_dc = dc.clone();
        let err = ctx
            .step(move |_| async move { Err::<u32, BoxError>(body_dc.boxed()) })
            .name("step")
            .retry_strategy(|_err, _attempt| RetryDecision::Stop)
            .await
            .unwrap_err();
        drop(err);
        assert_eq!(dc.calls(), 1, "step");
        let end = hooks.find("step", "uf_end").wire.expect("an Err outcome");
        let attempt_end = hooks.find("step", "attempt_end").wire.expect("an error");
        assert_eq!(type_and_message(&end), type_and_message(&attempt_end));
        let fail = update_of(&client, "step", &OperationAction::Fail).expect("a FAIL");
        assert_eq!(type_and_message(&end), update_error(&fail));
        assert_eq!(end.error_message(), Some("counted"));

        // A child whose body returns `Err`.
        let hooks = UfHooks::default();
        let (ctx, client) = uf_context(&hooks, Vec::new());
        let dc = Counted::new();
        let body_dc = dc.clone();
        let err = ctx
            .run_in_child_context(
                move |_child| async move { Err::<u32, BoxError>(body_dc.boxed()) },
            )
            .name("child")
            .await
            .unwrap_err();
        drop(err);
        assert_eq!(dc.calls(), 1, "child");
        let end = hooks.find("child", "uf_end").wire.expect("an Err outcome");
        let fail = update_of(&client, "child", &OperationAction::Fail).expect("a FAIL");
        assert_eq!(type_and_message(&end), update_error(&fail));

        // A `wait_for_callback` submitter that the retry strategy stops.
        // The probe reads the count when each hook runs.
        let dc = Counted::new();
        let probe_dc = dc.clone();
        let hooks = UfHooks::probing(move || probe_dc.calls().to_string());
        let (ctx, client) = uf_context(&hooks, Vec::new());
        let body_dc = dc.clone();
        let err = ctx
            .wait_for_callback::<String>(move |_step_ctx, _callback_id| async move {
                Err(body_dc.boxed())
            })
            .name("cb")
            .submitter_retry(|_err, _attempt| RetryDecision::Stop)
            .await
            .unwrap_err();
        drop(err);
        // The submitter's wire is derived once: one call by its end hooks.
        assert_eq!(hooks.find("cb-submitter", "uf_end").probe, "1");
        assert_eq!(hooks.find("cb-submitter", "end").probe, "1");
        // The body's own wire (rule 11's `wait_for_callback` body row,
        // `extract_wire_error`) takes the submitter step's recorded
        // message, so it does not format the error again.
        assert_eq!(dc.calls(), 1, "the submitter only");
        assert_eq!(hooks.find("cb", "uf_end").probe, "1");
        let outer = hooks.find("cb", "uf_end").wire.expect("an Err outcome");
        assert_eq!(outer.error_message(), Some("counted"));
        let end = hooks
            .find("cb-submitter", "uf_end")
            .wire
            .expect("an Err outcome");
        let attempt_end = hooks
            .find("cb-submitter", "attempt_end")
            .wire
            .expect("an error");
        assert_eq!(type_and_message(&end), type_and_message(&attempt_end));
        assert_eq!(end.error_message(), Some("counted"));
        // The submitter step's record carries no name.
        let fail = client
            .recorded_updates()
            .into_iter()
            .find(|u| u.r#type() == &OperationType::Step && u.action() == &OperationAction::Fail)
            .expect("the submitter's FAIL");
        assert_eq!(type_and_message(&end), update_error(&fail));

        // A `map` item, in both modes.
        map_item_wire_derived_once().await;
    }

    /// A step body that returns a recorded operation error records that
    /// error's type, message, data and stack unchanged.
    #[tokio::test]
    async fn failed_body_records_a_propagated_record_unchanged() {
        let hooks = UfHooks::default();
        let (ctx, client) = uf_context(&hooks, Vec::new());
        let err = ctx
            .step(|_| async {
                let wire = crate::error::WireError::new(Some("InnerType"), Some("inner"))
                    .with_error_data(Some("inner-data"))
                    .with_stack_trace(vec!["inner-frame".to_owned()]);
                Err::<u32, BoxError>(Box::new(crate::error::recorded_step_error(wire)))
            })
            .name("step")
            .retry_strategy(|_err, _attempt| RetryDecision::Stop)
            .await
            .unwrap_err();
        drop(err);
        let fail = update_of(&client, "step", &OperationAction::Fail).expect("a FAIL");
        let error = fail.error().expect("the FAIL carries an error object");
        assert_eq!(error.error_type(), Some("InnerType"));
        assert_eq!(error.error_message(), Some("inner"));
        assert_eq!(error.error_data(), Some("inner-data"));
        assert_eq!(error.stack_trace(), ["inner-frame"]);
    }

    /// The `map` item case of [`failed_body_wire_derived_once`], in
    /// both modes.
    async fn map_item_wire_derived_once() {
        use crate::builders::map_parallel::CompletionConfig;
        use crate::map_parallel::NestingMode;
        use crate::plugin::recorder::Counted;

        for mode in [NestingMode::Normal, NestingMode::Flat] {
            let hooks = UfHooks::default();
            let (ctx, client) = uf_context(&hooks, Vec::new());
            let dc = Counted::new();
            let body_dc = dc.clone();
            let batch = ctx
                .map(vec![1_u32], move |_child, _item, _idx| {
                    let dc = body_dc.clone();
                    async move { Err::<u32, BoxError>(dc.boxed()) }
                })
                .name("m")
                .nesting(mode)
                .completion(CompletionConfig::with_tolerated_failure_count(1))
                .await_batch()
                .await
                .unwrap();
            assert_eq!(dc.calls(), 1, "{mode:?}");
            let end = hooks
                .find("map-item-0", "uf_end")
                .wire
                .expect("an Err outcome");
            let item = batch.errors().next().expect("the item failed");
            assert_eq!(
                type_and_message(&end),
                (
                    item.error_type.map(str::to_owned),
                    Some(item.message.to_owned())
                ),
                "{mode:?}"
            );
            let fail = update_of(&client, "map-item-0", &OperationAction::Fail);
            match mode {
                NestingMode::Normal => {
                    assert_eq!(type_and_message(&end), update_error(&fail.expect("a FAIL")));
                }
                NestingMode::Flat => assert!(fail.is_none(), "a flat item writes no record"),
            }
        }
    }

    /// Rule 8.2: the wire is derived under `ActiveBody::Outcome`, so an
    /// operation the error's `Display` claims fails the execution with a
    /// context usage error naming the step. That record precedes the
    /// step's `FAIL`, so the `FAIL` is refused and the step never resolves.
    #[tokio::test]
    async fn failing_step_display_calls_durable_op() {
        use crate::plugin::recorder::Counted;
        let hooks = UfHooks::default();
        let (ctx, client) = uf_context(&hooks, Vec::new());
        let claim_ctx = ctx.clone();
        let dc = Counted::calling(move || drop(claim_ctx.wait(Duration::from_secs(1))));
        let body_dc = dc.clone();
        let step = ctx
            .step(move |_| async move { Err::<u32, BoxError>(body_dc.boxed()) })
            .name("s")
            .retry_strategy(|_err, _attempt| RetryDecision::Stop);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), step.into_future())
                .await
                .is_err(),
            "the step's FAIL is refused, so the step never resolves"
        );
        assert_eq!(dc.calls(), 1);
        assert!(
            update_of(&client, "s", &OperationAction::Fail).is_none(),
            "no terminal update is recorded"
        );
        assert!(update_of(&client, "s", &OperationAction::Succeed).is_none());
        let fatal = ctx.coordinator().fatal_error().expect("fatal recorded");
        assert!(
            fatal
                .error_message
                .contains("while the SDK records the outcome of operation \"1\""),
            "{}",
            fatal.error_message
        );
    }

    /// A serdes that fails every serialization with a permanent error.
    struct FailingSerializer;

    impl<T: Send + 'static> Serdes<T> for FailingSerializer {
        // reason: a test serdes that completes at once, in the async-fn form user code writes
        #[expect(clippy::unused_async_trait_impl)]
        async fn serialize(&self, _value: T, _context: SerdesContext) -> Result<String, BoxError> {
            Err("cannot encode".into())
        }

        // reason: a test serdes that completes at once, in the async-fn form user code writes
        #[expect(clippy::unused_async_trait_impl)]
        async fn deserialize(&self, _wire: String, _context: SerdesContext) -> Result<T, BoxError> {
            Err("cannot decode".into())
        }
    }

    /// Rule 11's step row: a body that succeeds ends `Ok`; the
    /// serialization failure after it records its own wire.
    #[tokio::test]
    async fn serialization_failure_keeps_its_own_wire() {
        let hooks = UfHooks::default();
        let (ctx, client) = uf_context(&hooks, Vec::new());
        let err = ctx
            .step(|_| async { Ok(1_u32) })
            .name("s")
            .serdes(FailingSerializer)
            .await
            .unwrap_err();
        drop(err);
        let end = hooks.find("s", "uf_end");
        assert_eq!(end.ok, Some(true));
        assert_eq!(end.wire, None);
        let fail = update_of(&client, "s", &OperationAction::Fail).expect("a FAIL");
        let (error_type, _) = update_error(&fail);
        assert_eq!(
            error_type.as_deref(),
            Some(crate::error::SERIALIZATION_FAILED_ERROR_TYPE)
        );
    }

    /// Builds a step record for the first operation of a root context.
    pub(super) fn step_record(
        status: CheckpointStatus,
        attempt: u32,
        error: Option<&crate::error::WireError>,
    ) -> (String, crate::engine::CheckpointRecord) {
        let wire_key = crate::engine::compute_wire_id_public("1");
        let record = crate::engine::CheckpointRecord {
            id: wire_key.clone(),
            status,
            result: None,
            error_type: error
                .and_then(crate::error::WireError::error_type)
                .map(str::to_owned),
            error_message: error
                .and_then(crate::error::WireError::error_message)
                .map(str::to_owned),
            error_data: error
                .and_then(crate::error::WireError::error_data)
                .map(str::to_owned),
            stack_trace: None,
            attempt,
            invoke_result: None,
            invoke_error_type: None,
            invoke_error_message: None,
            invoke_error_data: None,
            invoke_stack_trace: None,
            replay_children: false,
            callback_id: None,
            op_type: None,
            sub_type: None,
            due_at: None,
            op_name: None,
            parent_id: None,
            start_timestamp: None,
            end_timestamp: None,
        };
        (wire_key, record)
    }

    /// Builds a root context over `records` that writes to a fresh
    /// in-memory client.
    fn context_over(
        records: Vec<(String, crate::engine::CheckpointRecord)>,
    ) -> (DurableContext, Arc<crate::client::InMemoryExecutionClient>) {
        let client = Arc::new(crate::client::InMemoryExecutionClient::new(Vec::new()));
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(CheckpointLog::from_records(records)),
            Arc::clone(&client) as Arc<dyn crate::client::ExecutionClient>,
            "token0".to_owned(),
        );
        (ctx, client)
    }

    /// The `FAIL` update a test context recorded, as a wire record.
    fn recorded_fail(client: &crate::client::InMemoryExecutionClient) -> crate::error::WireError {
        let updates = client.recorded_updates();
        let fail = updates
            .iter()
            .find(|u| matches!(u.action(), OperationAction::Fail))
            .expect("a FAIL update must be recorded");
        let error = fail
            .error()
            .expect("the FAIL update carries an error object");
        assert!(
            error.stack_trace().is_empty(),
            "the SDK captures no stack trace: {error:?}"
        );
        crate::error::WireError::new(error.error_type(), error.error_message())
            .with_error_data(error.error_data())
    }

    /// A step with subtype `Payment` that fails attempt 1 with a 1 s retry
    /// and succeeds attempt 2.
    fn payment_step(ctx: DurableContext) -> impl Future<Output = Result<i32, OperationError>> {
        let op_id = ctx.mint_id();
        StepExecution {
            ctx,
            op_id,
            name: Some("pay".to_owned()),
            retry_strategy: Some(Box::new(|_err: &StepError, attempt: u32| {
                if attempt >= 2 {
                    RetryDecision::Stop
                } else {
                    RetryDecision::retry(Duration::from_secs(1))
                }
            })),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::new("Payment").expect("a valid subtype"),
            plugin_name: None,
            on_pause: None,
            closure: |step_ctx: StepContext| async move {
                if step_ctx.attempt() == 1 {
                    Err::<i32, BoxError>("transient".into())
                } else {
                    Ok(7)
                }
            },
            _marker: std::marker::PhantomData,
        }
        .execute()
    }

    /// A custom subtype is the `SubType` of every update the step writes:
    /// START and RETRY on attempt 1, START and SUCCEED on attempt 2. The
    /// in-memory client never moves the record to `READY`, so attempt 2
    /// runs in a second invocation over a `READY` record.
    #[tokio::test]
    async fn custom_sub_type_on_every_step_update() {
        // Attempt 1: the body fails, the strategy retries, and the step
        // suspends.
        let (ctx, first) = context_over(Vec::new());
        let signal = Arc::clone(ctx.coordinator());
        let outcome = crate::driver::test_support::outcome_of(
            ctx.clone(),
            Arc::clone(ctx.task_ownership()),
            signal,
            payment_step(ctx),
        )
        .await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);

        // Attempt 2 over the READY record: the body succeeds.
        let (id, mut record) = step_record(CheckpointStatus::Ready, 1, None);
        record.sub_type = Some("Payment".to_owned());
        let (ctx, second) = context_over(vec![(id, record)]);
        assert_eq!(payment_step(ctx).await.expect("attempt 2 succeeds"), 7);

        let updates: Vec<OperationUpdate> = first
            .recorded_updates()
            .into_iter()
            .chain(second.recorded_updates())
            .collect();
        let actions: Vec<OperationAction> = updates.iter().map(|u| u.action().clone()).collect();
        assert_eq!(
            actions,
            [
                OperationAction::Start,
                OperationAction::Retry,
                OperationAction::Start,
                OperationAction::Succeed
            ]
        );
        for update in &updates {
            assert_eq!(update.sub_type(), Some("Payment"), "{update:?}");
        }
    }

    /// The SUCCEED write the service rejects carries the custom subtype,
    /// and no terminal FAIL follows it. SUCCEED is queued behind START, so
    /// both travel in the rejected request.
    #[tokio::test]
    async fn custom_sub_type_on_rejected_write_and_no_terminal_fail() {
        use crate::client::TestResponse;

        let (ctx, client) = context_over(Vec::new());
        client.enqueue_checkpoint_response(TestResponse::NonRetryableError(
            "payload rejected".to_owned(),
        ));
        let op_id = ctx.mint_id();
        let exec = StepExecution {
            ctx: ctx.clone(),
            op_id,
            name: Some("pay".to_owned()),
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::new("Payment").expect("a valid subtype"),
            plugin_name: None,
            on_pause: None,
            closure: |_: StepContext| async { Ok::<i32, BoxError>(7) },
            _marker: std::marker::PhantomData,
        };
        let signal = Arc::clone(ctx.coordinator());
        let outcome = crate::driver::test_support::outcome_of(
            ctx.clone(),
            Arc::clone(ctx.task_ownership()),
            signal,
            exec.execute(),
        )
        .await;
        assert!(
            matches!(outcome, crate::driver::InvocationOutcome::Failed { .. }),
            "a rejected SUCCEED fails the execution: {outcome:?}"
        );

        let updates = client.recorded_updates();
        let actions: Vec<OperationAction> = updates.iter().map(|u| u.action().clone()).collect();
        assert_eq!(actions, [OperationAction::Start, OperationAction::Succeed]);
        let rejected = updates.last().expect("the rejected SUCCEED is recorded");
        assert_eq!(rejected.sub_type(), Some("Payment"));
    }

    /// A step body that fails with a typed error carrying error data.
    async fn typed_failing_body(_: StepContext) -> Result<i32, BoxError> {
        Err(Box::new(
            crate::error::TypedError::with_type("PaymentError", "declined")
                .with_error_data(r#"{"code":42}"#),
        ))
    }

    #[tokio::test]
    async fn step_failure_records_typed_error_data() {
        // Live: the FAIL update carries the type and the data.
        let (ctx, client) = context_over(Vec::new());
        let op_id = ctx.mint_id();
        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: Some(Box::new(|_err: &StepError, _attempt: u32| {
                RetryDecision::Stop
            })),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: typed_failing_body,
            _marker: std::marker::PhantomData,
        };
        let live = exec.execute().await.expect_err("the step must fail");
        let recorded = recorded_fail(&client);
        assert_eq!(recorded.error_type(), Some("PaymentError"));
        assert_eq!(recorded.error_message(), Some("declined"));
        assert_eq!(recorded.error_data(), Some(r#"{"code":42}"#));
        assert_eq!(
            live.wire().and_then(crate::error::WireError::error_data),
            Some(r#"{"code":42}"#)
        );
        assert_eq!(
            live.wire().and_then(crate::error::WireError::error_message),
            Some("declined")
        );

        // Replay: the recorded data is reachable through `wire()`.
        let replayed_wire = crate::error::WireError::new(Some("PaymentError"), Some("declined"))
            .with_error_data(Some(r#"{"code":42}"#));
        let (ctx, _client) = context_over(vec![step_record(
            CheckpointStatus::Failed,
            0,
            Some(&replayed_wire),
        )]);
        let op_id = ctx.mint_id();
        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: typed_failing_body,
            _marker: std::marker::PhantomData,
        };
        let err = exec
            .execute()
            .await
            .expect_err("the replayed step must fail");
        assert_eq!(
            err.wire().and_then(crate::error::WireError::error_data),
            Some(r#"{"code":42}"#)
        );
        assert_eq!(
            err.wire().and_then(crate::error::WireError::error_message),
            Some("declined")
        );
    }

    #[tokio::test]
    async fn step_stop_returns_execution_failed_live_and_replay() {
        fn retry_once() -> RetryStrategy {
            Box::new(|_err: &StepError, attempt: u32| {
                if attempt >= 2 {
                    RetryDecision::Stop
                } else {
                    RetryDecision::retry(Duration::from_secs(1))
                }
            })
        }
        fn execution(ctx: DurableContext) -> impl Future<Output = Result<i32, OperationError>> {
            let op_id = ctx.mint_id();
            StepExecution {
                ctx,
                op_id,
                name: None,
                retry_strategy: Some(retry_once()),
                serdes: crate::serdes::JsonSerdes,
                semantics: StepSemantics::default(),
                sub_type: OperationSubType::STEP,
                plugin_name: None,
                on_pause: None,
                closure: |_: StepContext| async { Err::<i32, BoxError>("boom".into()) },
                _marker: std::marker::PhantomData,
            }
            .execute()
        }
        fn assert_execution_failed(err: &OperationError) {
            let OperationErrorKind::Step(step_err) = err.kind() else {
                unreachable!("a step builds a step error: {err:?}");
            };
            assert!(
                matches!(step_err.kind(), StepErrorKind::ExecutionFailed),
                "unexpected kind: {:?}",
                step_err.kind()
            );
            let rendered = format!("{err:#}");
            assert!(rendered.ends_with("boom"), "got: {rendered}");
            assert!(!rendered.contains("retries exhausted"), "got: {rendered}");
        }

        // Attempt 1: the strategy retries, so the step suspends.
        let (ctx, client) = context_over(Vec::new());
        let signal = Arc::clone(ctx.coordinator());
        let outcome = crate::driver::test_support::outcome_of(
            ctx.clone(),
            Arc::clone(ctx.task_ownership()),
            signal,
            execution(ctx),
        )
        .await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        assert!(
            client
                .recorded_updates()
                .iter()
                .any(|u| matches!(u.action(), OperationAction::Retry)),
            "attempt 1 records a RETRY"
        );

        // Attempt 2 (one completed retry): the strategy stops.
        let (ctx, client) = context_over(vec![step_record(CheckpointStatus::Ready, 1, None)]);
        let live = execution(ctx).await.expect_err("the step must fail");
        assert_execution_failed(&live);
        assert_eq!(
            format!("{live:#}"),
            "operation error: step: execution failed: boom"
        );

        // Replay of the recorded FAIL: the same kind and the same chain end.
        let recorded = recorded_fail(&client);
        let (ctx, _client) = context_over(vec![step_record(
            CheckpointStatus::Failed,
            1,
            Some(&recorded),
        )]);
        let replayed = execution(ctx)
            .await
            .expect_err("the replayed step must fail");
        assert_execution_failed(&replayed);
    }

    /// Acceptance (issue #41): on the live path, an operation failure
    /// exposes the caller's concrete error type through a `source()`
    /// downcast: the escaping error is carried, not stringified.
    #[tokio::test]
    async fn step_live_failure_source_downcasts_to_concrete_user_type() {
        use crate::client::InMemoryExecutionClient;

        #[derive(Debug)]
        struct PaymentDeclined {
            code: u16,
        }
        impl std::fmt::Display for PaymentDeclined {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "payment declined (code {})", self.code)
            }
        }
        impl std::error::Error for PaymentDeclined {}

        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let log = Arc::new(CheckpointLog::empty());
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client,
            "token0".to_owned(),
        );
        let op_id = ctx.mint_id();

        let no_retry: RetryStrategy =
            Box::new(|_err: &StepError, _attempt: u32| RetryDecision::Stop);
        let closure = |_: StepContext| async {
            Err::<i32, BoxError>(Box::new(PaymentDeclined { code: 402 }))
        };

        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: Some(no_retry),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let err = exec.execute().await.expect_err("step must fail");

        // Walk source() to the caller's concrete error and downcast it.
        let mut source: Option<&(dyn std::error::Error + 'static)> =
            std::error::Error::source(&err);
        let mut found = None;
        while let Some(e) = source {
            if let Some(declined) = e.downcast_ref::<PaymentDeclined>() {
                found = Some(declined);
                break;
            }
            source = e.source();
        }
        let declined = found.expect("caller's concrete error type must be reachable via source()");
        assert_eq!(declined.code, 402);

        // The wire failure record is reachable from the error too.
        assert_eq!(err.status(), Some("FAILED"));
        let wire = err.wire().expect("live failure carries its wire record");
        assert_eq!(wire.error_type(), Some("Error"));
        assert!(
            wire.error_message()
                .is_some_and(|m| m.contains("payment declined (code 402)")),
            "wire message flattens the chain: {wire:?}"
        );
        assert!(
            wire.stack_trace().is_empty(),
            "the SDK captures no stack trace for a live failure"
        );
    }

    #[tokio::test]
    async fn step_retry_schedules_and_suspends() {
        use crate::client::InMemoryExecutionClient;

        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let log = Arc::new(CheckpointLog::empty());
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client,
            "token0".to_owned(),
        );
        let op_id = ctx.mint_id();

        // Strategy that always retries with 1s delay.
        let always_retry: RetryStrategy = Box::new(|_err: &StepError, _attempt: u32| {
            RetryDecision::retry(Duration::from_secs(1))
        });

        let closure = |_: StepContext| async { Err::<i32, BoxError>("transient".into()) };

        let exec = StepExecution {
            ctx: ctx.clone(),
            op_id,
            name: None,
            retry_strategy: Some(always_retry),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let signal = Arc::clone(ctx.coordinator());
        // Retry timer is backend-owned: the operation suspends (parks) rather
        // than surfacing a fabricated error to the caller.
        let outcome = crate::driver::test_support::outcome_of(
            ctx.clone(),
            Arc::clone(ctx.task_ownership()),
            signal,
            exec.execute(),
        )
        .await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
    }

    #[tokio::test]
    async fn step_retry_fractional_delay_rounds_up() {
        use crate::client::InMemoryExecutionClient;

        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let log = Arc::new(CheckpointLog::empty());
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client.clone(),
            "token0".to_owned(),
        );
        let op_id = ctx.mint_id();

        // Strategy that retries with a fractional 1.9s delay. Truncation
        // would checkpoint 1s and retry EARLIER than requested; ceiling
        // semantics must checkpoint 2s.
        let fractional_retry: RetryStrategy = Box::new(|_err: &StepError, _attempt: u32| {
            RetryDecision::retry(Duration::from_millis(1900))
        });

        let closure = |_: StepContext| async { Err::<i32, BoxError>("transient".into()) };

        let exec = StepExecution {
            ctx: ctx.clone(),
            op_id,
            name: None,
            retry_strategy: Some(fractional_retry),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::default(),
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let signal = Arc::clone(ctx.coordinator());
        let outcome = crate::driver::test_support::outcome_of(
            ctx.clone(),
            Arc::clone(ctx.task_ownership()),
            signal,
            exec.execute(),
        )
        .await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);

        // The RETRY update must carry the rounded-up delay.
        let updates = client.recorded_updates();
        let retry = updates
            .iter()
            .find(|u| matches!(u.action(), OperationAction::Retry))
            .expect("a Retry update must be recorded");
        let delay = retry
            .step_options()
            .and_then(aws_sdk_lambda::types::StepOptions::next_attempt_delay_seconds)
            .expect("Retry update must carry NextAttemptDelaySeconds");
        assert_eq!(delay, 2, "1.9s must round UP to 2s, not truncate to 1s");
    }

    #[tokio::test]
    async fn step_spawn_executes_on_blessed_task() {
        use crate::client::InMemoryExecutionClient;

        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let log = Arc::new(CheckpointLog::empty());
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client,
            "token0".to_owned(),
        );

        // Use ctx.step() which wires up the closure properly.
        let handle = ctx.step(|_| async { Ok(7i32) }).name("spawned").spawn();
        let result = handle.await;
        assert_eq!(result.unwrap(), 7);
    }

    #[tokio::test]
    async fn step_ownership_rejection_from_foreign_task() {
        use crate::client::InMemoryExecutionClient;

        // Must create the context inside a spawned task where try_id()
        // returns Some: #[tokio::test] root runs in block_on with no task ID.
        let result = tokio::spawn(async {
            let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
            let log = Arc::new(CheckpointLog::empty());
            let ctx = DurableContext::new_root_with_client(
                "arn:test".to_owned(),
                lambda_runtime::Context::default(),
                log,
                client,
                "token0".to_owned(),
            );

            // Spawn a DIFFERENT (non-blessed) task and try executing a step.
            let ctx_clone = ctx.clone();
            let handle = tokio::spawn(async move {
                let op_id = ctx_clone.mint_id();
                let closure = |_: StepContext| async { Ok::<i32, BoxError>(1) };

                let exec = StepExecution {
                    ctx: ctx_clone,
                    op_id,
                    name: None,
                    retry_strategy: None,
                    serdes: crate::serdes::JsonSerdes,
                    semantics: StepSemantics::default(),
                    sub_type: OperationSubType::STEP,
                    plugin_name: None,
                    on_pause: None,
                    closure,
                    _marker: std::marker::PhantomData,
                };
                exec.execute().await
            });

            handle.await.unwrap()
        })
        .await;

        let inner_result = result.unwrap();
        assert!(inner_result.is_err());
        let err_msg = format!("{:#}", inner_result.unwrap_err());
        assert!(
            err_msg.contains("task") || err_msg.contains("ownership"),
            "expected ownership error, got: {err_msg}"
        );
    }

    // AtMostOnce tests

    /// A strategy that records the display of each kind it sees and
    /// returns `decision`.
    fn kind_recording_strategy(
        decision: RetryDecision,
    ) -> (RetryStrategy, Arc<std::sync::Mutex<Vec<String>>>) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen);
        let strategy: RetryStrategy = Box::new(move |err: &StepError, _attempt: u32| {
            seen_clone
                .lock()
                .expect("kind log lock")
                .push(err.kind().to_string());
            decision.clone()
        });
        (strategy, seen)
    }

    /// The error object of the first update a test context recorded with
    /// `action`, as a wire record.
    fn recorded_error_for(
        client: &crate::client::InMemoryExecutionClient,
        action: &OperationAction,
    ) -> crate::error::WireError {
        let updates = client.recorded_updates();
        let update = updates
            .iter()
            .find(|u| u.action() == action)
            .unwrap_or_else(|| panic!("a {action:?} update must be recorded: {updates:?}"));
        let error = update.error().expect("the update carries an error object");
        crate::error::WireError::new(error.error_type(), error.error_message())
    }

    /// An `AtMostOnce` step over a STARTED record, whose body
    /// sets `executed` if it runs.
    fn at_most_once_over_started(
        ctx: DurableContext,
        retry_strategy: Option<RetryStrategy>,
        executed: Arc<std::sync::atomic::AtomicBool>,
    ) -> StepExecution<
        i32,
        impl FnOnce(StepContext) -> std::future::Ready<Result<i32, BoxError>> + Clone,
        crate::serdes::JsonSerdes,
    > {
        let op_id = ctx.mint_id();
        StepExecution {
            ctx,
            op_id,
            name: Some("at-most-once-step".to_owned()),
            retry_strategy,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::AtMostOnce,
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: move |_: StepContext| {
                executed.store(true, std::sync::atomic::Ordering::SeqCst);
                std::future::ready(Ok::<i32, BoxError>(42))
            },
            _marker: std::marker::PhantomData,
        }
    }

    #[tokio::test]
    async fn step_at_most_once_replay_started_no_retry_fails_permanently() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let executed = Arc::new(AtomicBool::new(false));
        let (ctx, client) = context_over(vec![step_record(CheckpointStatus::Started, 0, None)]);
        let (strategy, seen) = kind_recording_strategy(RetryDecision::Stop);
        let exec = at_most_once_over_started(ctx, Some(strategy), Arc::clone(&executed));

        let err = exec
            .execute()
            .await
            .expect_err("expected failure for interrupted + no retry");

        assert_eq!(*seen.lock().expect("kind log lock"), ["step interrupted"]);
        let fail = recorded_error_for(&client, &OperationAction::Fail);
        assert_eq!(fail.error_type(), Some(STEP_INTERRUPTED_ERROR_TYPE));
        assert_eq!(fail.error_message(), Some(STEP_INTERRUPTED_MESSAGE));
        let OperationErrorKind::Step(step_err) = err.kind() else {
            panic!("expected a step error, got {err:?}");
        };
        assert!(
            matches!(step_err.kind(), StepErrorKind::Interrupted),
            "got {step_err:?}"
        );
        assert_eq!(
            err.wire().and_then(crate::error::WireError::error_type),
            Some(STEP_INTERRUPTED_ERROR_TYPE)
        );
        assert!(
            !executed.load(Ordering::SeqCst),
            "closure should NOT execute when AtMostOnce and replay=Started"
        );
    }

    #[tokio::test]
    async fn interrupted_attempt_gives_strategy_step_error_interrupted() {
        let executed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (ctx, _client) = context_over(vec![step_record(CheckpointStatus::Started, 0, None)]);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen);
        let strategy: RetryStrategy = Box::new(move |err: &StepError, _attempt: u32| {
            let source = std::error::Error::source(err).map(ToString::to_string);
            seen_clone
                .lock()
                .expect("strategy log lock")
                .push((err.kind().to_string(), source));
            RetryDecision::Stop
        });
        let exec = at_most_once_over_started(ctx, Some(strategy), executed);

        exec.execute()
            .await
            .expect_err("an interrupted attempt with no retry fails");

        let expected = StepError::interrupted();
        assert_eq!(
            *seen.lock().expect("strategy log lock"),
            [(
                expected.kind().to_string(),
                std::error::Error::source(&expected).map(ToString::to_string),
            )]
        );
    }

    #[tokio::test]
    async fn step_at_most_once_replay_started_with_retry_suspends() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let executed = Arc::new(AtomicBool::new(false));
        let (ctx, client) = context_over(vec![step_record(CheckpointStatus::Started, 0, None)]);
        let (strategy, seen) =
            kind_recording_strategy(RetryDecision::retry(Duration::from_secs(5)));
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let root = ctx.clone();
        let exec = at_most_once_over_started(ctx, Some(strategy), Arc::clone(&executed));

        // Retry timer is backend-owned: the operation suspends (parks) rather
        // than surfacing a fabricated retry-schedule error to the caller.
        let outcome =
            crate::driver::test_support::outcome_of(root, ownership, signal, exec.execute()).await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        assert_eq!(*seen.lock().expect("kind log lock"), ["step interrupted"]);
        let retry = recorded_error_for(&client, &OperationAction::Retry);
        assert_eq!(retry.error_type(), Some(STEP_INTERRUPTED_ERROR_TYPE));
        assert_eq!(retry.error_message(), Some(STEP_INTERRUPTED_MESSAGE));
        assert!(
            !executed.load(Ordering::SeqCst),
            "closure should NOT execute when AtMostOnce and replay=Started"
        );
    }

    #[tokio::test]
    async fn step_at_most_once_interrupted_default_strategy_retries() {
        use std::sync::atomic::AtomicBool;

        let executed = Arc::new(AtomicBool::new(false));
        let (ctx, client) = context_over(vec![step_record(CheckpointStatus::Started, 0, None)]);
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let root = ctx.clone();
        let exec = at_most_once_over_started(ctx, None, executed);

        let outcome =
            crate::driver::test_support::outcome_of(root, ownership, signal, exec.execute()).await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        let retry = recorded_error_for(&client, &OperationAction::Retry);
        assert_eq!(retry.error_type(), Some(STEP_INTERRUPTED_ERROR_TYPE));
    }

    #[tokio::test]
    async fn step_at_most_once_interrupted_uses_handler_default_strategy() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let executed = Arc::new(AtomicBool::new(false));
        let (ctx, client) = context_over(vec![step_record(CheckpointStatus::Started, 0, None)]);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_by_strategy = Arc::clone(&seen);
        let ctx = ctx.with_default_retry_strategy(Some(Arc::new(
            move |err: &StepError, _attempt: u32| {
                seen_by_strategy
                    .lock()
                    .expect("strategy log lock")
                    .push(err.kind().to_string());
                RetryDecision::Stop
            },
        )));
        let exec = at_most_once_over_started(ctx, None, Arc::clone(&executed));

        let err = exec
            .execute()
            .await
            .expect_err("the default stopped the interrupted step");
        assert_eq!(
            *seen.lock().expect("strategy log lock"),
            ["step interrupted"]
        );
        let fail = recorded_error_for(&client, &OperationAction::Fail);
        assert_eq!(fail.error_type(), Some(STEP_INTERRUPTED_ERROR_TYPE));
        assert!(!executed.load(Ordering::SeqCst));
        assert!(
            matches!(err.kind(), OperationErrorKind::Step(step_err) if matches!(step_err.kind(), StepErrorKind::Interrupted)),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn step_at_most_once_interrupted_own_strategy_wins_over_handler_default() {
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

        let executed = Arc::new(AtomicBool::new(false));
        let (ctx, client) = context_over(vec![step_record(CheckpointStatus::Started, 0, None)]);
        let default_calls = Arc::new(AtomicU32::new(0));
        let default_calls_by_strategy = Arc::clone(&default_calls);
        let ctx = ctx.with_default_retry_strategy(Some(Arc::new(
            move |_err: &StepError, _attempt: u32| {
                default_calls_by_strategy.fetch_add(1, Ordering::SeqCst);
                RetryDecision::Stop
            },
        )));
        let (strategy, seen) =
            kind_recording_strategy(RetryDecision::retry(Duration::from_secs(5)));
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let root = ctx.clone();
        let exec = at_most_once_over_started(ctx, Some(strategy), Arc::clone(&executed));

        let outcome =
            crate::driver::test_support::outcome_of(root, ownership, signal, exec.execute()).await;
        assert_eq!(outcome, crate::driver::InvocationOutcome::Pending);
        assert_eq!(*seen.lock().expect("kind log lock"), ["step interrupted"]);
        assert_eq!(
            default_calls.load(Ordering::SeqCst),
            0,
            "the step's own strategy wins"
        );
        assert!(!executed.load(Ordering::SeqCst));
        assert!(
            client
                .recorded_updates()
                .iter()
                .any(|u| *u.action() == OperationAction::Retry)
        );
    }

    #[tokio::test]
    async fn step_body_error_strategy_sees_execution_failed() {
        let (ctx, client) = context_over(Vec::new());
        let op_id = ctx.mint_id();
        let (strategy, seen) = kind_recording_strategy(RetryDecision::Stop);
        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: Some(strategy),
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::AtMostOnce,
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: |_: StepContext| async { Err::<i32, BoxError>("boom".into()) },
            _marker: std::marker::PhantomData,
        };

        let err = exec.execute().await.expect_err("the step must fail");

        assert_eq!(*seen.lock().expect("kind log lock"), ["execution failed"]);
        let fail = recorded_error_for(&client, &OperationAction::Fail);
        assert_eq!(fail.error_type(), Some(STEP_FALLBACK_ERROR_TYPE));
        let OperationErrorKind::Step(step_err) = err.kind() else {
            panic!("expected a step error, got {err:?}");
        };
        assert!(
            matches!(step_err.kind(), StepErrorKind::ExecutionFailed),
            "got {step_err:?}"
        );
    }

    #[tokio::test]
    async fn step_interrupted_fail_record_replays_as_interrupted() {
        let wire = crate::error::WireError::new(
            Some(STEP_INTERRUPTED_ERROR_TYPE),
            Some(STEP_INTERRUPTED_MESSAGE),
        );
        let (ctx, _client) =
            context_over(vec![step_record(CheckpointStatus::Failed, 1, Some(&wire))]);
        let op_id = ctx.mint_id();
        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics: StepSemantics::AtMostOnce,
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure: |_: StepContext| async { Ok::<i32, BoxError>(1) },
            _marker: std::marker::PhantomData,
        };

        let err = exec
            .execute()
            .await
            .expect_err("the replayed step must fail");

        let OperationErrorKind::Step(step_err) = err.kind() else {
            panic!("expected a step error, got {err:?}");
        };
        assert!(
            matches!(step_err.kind(), StepErrorKind::Interrupted),
            "got {step_err:?}"
        );
        assert_eq!(
            err.wire().and_then(crate::error::WireError::error_type),
            Some(STEP_INTERRUPTED_ERROR_TYPE)
        );
        let replayed = std::error::Error::source(step_err)
            .and_then(|s| s.downcast_ref::<crate::error::ReplayedFailure>())
            .expect("replay source is a ReplayedFailure");
        assert_eq!(replayed.error_type(), Some(STEP_INTERRUPTED_ERROR_TYPE));
    }

    #[tokio::test]
    async fn step_at_least_once_replay_started_re_executes() {
        // Verify that the DEFAULT semantics still re-execute on Started replay.
        step_replay_started_re_executes(StepSemantics::AtLeastOnce).await;
    }

    #[tokio::test]
    async fn step_at_least_once_async_replay_started_re_executes() {
        step_replay_started_re_executes(StepSemantics::AtLeastOnceAsync).await;
    }

    /// A step under `semantics` over a STARTED record runs its body again.
    async fn step_replay_started_re_executes(semantics: StepSemantics) {
        use crate::engine::{CheckpointLog, CheckpointRecord};
        use std::sync::atomic::{AtomicBool, Ordering};

        let executed = Arc::new(AtomicBool::new(false));
        let executed_clone = Arc::clone(&executed);

        let wire_key = crate::engine::compute_wire_id_public("1");
        let record = CheckpointRecord {
            id: wire_key.clone(),
            status: CheckpointStatus::Started,
            result: None,
            error_type: None,
            error_message: None,
            error_data: None,
            stack_trace: None,
            attempt: 0,
            invoke_result: None,
            invoke_error_type: None,
            invoke_error_message: None,
            invoke_error_data: None,
            invoke_stack_trace: None,
            replay_children: false,
            callback_id: None,
            op_type: None,
            sub_type: None,
            due_at: None,
            op_name: None,
            parent_id: None,
            start_timestamp: None,
            end_timestamp: None,
        };
        let log = Arc::new(CheckpointLog::from_records(vec![(wire_key, record)]));

        let client = Arc::new(crate::client::InMemoryExecutionClient::new(Vec::new()));
        let ctx = DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            log,
            client,
            "token0".to_owned(),
        );
        let op_id = ctx.mint_id();

        let closure = move |_: StepContext| {
            executed_clone.store(true, Ordering::SeqCst);
            async { Ok::<i32, BoxError>(77) }
        };

        let exec = StepExecution {
            ctx,
            op_id,
            name: None,
            retry_strategy: None,
            serdes: crate::serdes::JsonSerdes,
            semantics,
            sub_type: OperationSubType::STEP,
            plugin_name: None,
            on_pause: None,
            closure,
            _marker: std::marker::PhantomData,
        };

        let result = exec.execute().await;
        assert_eq!(result.unwrap(), 77);
        assert!(
            executed.load(Ordering::SeqCst),
            "closure SHOULD execute under {semantics:?} with Started replay"
        );
    }

    // RetryStrategyConfig delay shaping

    use crate::builders::{Backoff, JitterStrategy, RetryStrategyConfig};

    fn sample_error() -> StepError {
        StepError::new(StepErrorKind::ExecutionFailed, Some("boom".into()))
    }

    /// Extracts the retry delay in whole seconds, panicking on `Stop`.
    fn retry_secs(decision: &RetryDecision) -> u64 {
        match decision {
            RetryDecision::Retry { delay, .. } => delay.as_secs(),
            RetryDecision::Stop => panic!("expected Retry, got Stop"),
        }
    }

    /// The default config with jitter disabled reproduces the documented
    /// constants attempt by attempt: 5s initial delay doubling to a 60s
    /// cap, stopping at the 6th attempt. This pins the deterministic
    /// backbone that `default_retry_strategy` jitters over.
    #[test]
    fn default_config_without_jitter_matches_documented_constants() {
        let config = RetryStrategyConfig::builder()
            .max_attempts(6)
            .max_delay(Duration::from_mins(1))
            .jitter(JitterStrategy::None)
            .build();

        // initial 5s, rate 2.0: 5, 10, 20, 40, then capped at 60.
        let expected = [5u64, 10, 20, 40, 60];
        for (attempt, expected_secs) in (1u32..).zip(expected) {
            assert_eq!(
                retry_secs(&config.decide(&sample_error(), attempt)),
                expected_secs,
                "attempt {attempt}"
            );
        }
        assert_eq!(config.decide(&sample_error(), 6), RetryDecision::Stop);
        assert_eq!(config.decide(&sample_error(), 7), RetryDecision::Stop);
    }

    /// `default_retry_strategy` agrees with `RetryStrategyConfig::default_preset`
    /// attempt by attempt, modulo jitter: it stops at exactly the same
    /// attempts, and each retry delay falls within the full-jitter envelope
    /// `[1, base]` where `base` is the no-jitter delay for that attempt.
    #[test]
    fn default_retry_strategy_matches_default_config_modulo_jitter() {
        let strategy = default_retry_strategy();
        let no_jitter = RetryStrategyConfig::builder()
            .max_attempts(6)
            .max_delay(Duration::from_mins(1))
            .jitter(JitterStrategy::None)
            .build();
        let err = sample_error();

        for attempt in 1u32..=5 {
            // Sample repeatedly: full jitter randomizes within [1, base].
            let base = retry_secs(&no_jitter.decide(&sample_error(), attempt));
            for _ in 0..50 {
                let secs = retry_secs(&strategy(&err, attempt));
                assert!(
                    (1..=base).contains(&secs),
                    "attempt {attempt}: delay {secs}s outside full-jitter envelope [1, {base}]"
                );
            }
        }
        // Both stop at the same attempt boundary (6 total attempts).
        assert_eq!(strategy(&err, 6), RetryDecision::Stop);
        assert_eq!(no_jitter.decide(&sample_error(), 6), RetryDecision::Stop);
        assert_eq!(strategy(&err, 7), RetryDecision::Stop);
    }

    /// Half jitter keeps every sampled delay within `[base / 2, base]`.
    #[test]
    fn half_jitter_delays_stay_within_bounds() {
        let config = RetryStrategyConfig::builder()
            .max_attempts(6)
            .initial_delay(Duration::from_secs(8))
            .max_delay(Duration::from_secs(64))
            .backoff_rate(2.0)
            .jitter(JitterStrategy::Half)
            .build();

        for attempt in 1u32..=3 {
            // base: 8, 16, 32: half-jitter bounds [4, 8], [8, 16], [16, 32].
            let base = 8u64 << (attempt - 1);
            for _ in 0..100 {
                let secs = retry_secs(&config.decide(&sample_error(), attempt));
                assert!(
                    (base / 2..=base).contains(&secs),
                    "attempt {attempt}: delay {secs}s outside half-jitter bounds \
                     [{}, {base}]",
                    base / 2
                );
            }
        }
    }

    /// The computed delay is capped at `max_delay` and never drops below
    /// one second, whatever the configuration.
    #[test]
    fn delays_are_capped_and_have_one_second_floor() {
        // A sub-second initial delay rises to the 1s floor.
        let tiny = RetryStrategyConfig::builder()
            .initial_delay(Duration::from_millis(1))
            .jitter(JitterStrategy::None)
            .build();
        assert_eq!(retry_secs(&tiny.decide(&sample_error(), 1)), 1);

        // A huge backoff rate hits the cap immediately.
        let capped = RetryStrategyConfig::builder()
            .initial_delay(Duration::from_secs(30))
            .max_delay(Duration::from_secs(45))
            .backoff_rate(100.0)
            .jitter(JitterStrategy::None)
            .build();
        assert_eq!(retry_secs(&capped.decide(&sample_error(), 1)), 30);
        assert_eq!(retry_secs(&capped.decide(&sample_error(), 2)), 45);
    }

    /// `max_attempts(1)` never retries: the first failure already reaches
    /// the attempt budget.
    #[test]
    fn max_attempts_one_never_retries() {
        let config = RetryStrategyConfig::builder().max_attempts(1).build();
        assert_eq!(config.decide(&sample_error(), 1), RetryDecision::Stop);
    }

    /// Every row of the `quantize_delay` case table: round to nearest,
    /// one-second floor, and 1 second for a non-finite input. The rule is
    /// the JS rule `Math.max(1, Math.round(x))`.
    #[test]
    fn quantize_delay_rounds_to_nearest_with_one_second_floor() {
        let cases = [
            (0.0, 1u64),
            (0.4, 1),
            (1.1, 1),
            (2.25, 2),
            (2.5, 3),
            (4.4, 4),
            (5.0, 5),
            (f64::NAN, 1),
            (f64::INFINITY, 1),
        ];
        for (input, expected) in cases {
            assert_eq!(
                quantize_delay(input),
                Duration::from_secs(expected),
                "input {input}"
            );
        }
    }

    /// Non-jittered fractional delays round to the nearest whole second,
    /// as in JS and Go: 1.1 s schedules 1 s, 2.2 s schedules 2 s, 2.25 s
    /// schedules 2 s, and 2.5 s schedules 3 s.
    #[test]
    fn fractional_delays_round_to_nearest() {
        let config = RetryStrategyConfig::builder()
            .initial_delay(Duration::from_millis(1100))
            .jitter(JitterStrategy::None)
            .build();
        assert_eq!(retry_secs(&config.decide(&sample_error(), 1)), 1);
        // 1.1 * 2 = 2.2 s.
        assert_eq!(retry_secs(&config.decide(&sample_error(), 2)), 2);

        // 1 * 1.5^2 = 2.25 s.
        let slow = RetryStrategyConfig::builder()
            .max_attempts(6)
            .initial_delay(Duration::from_secs(1))
            .backoff_rate(1.5)
            .jitter(JitterStrategy::None)
            .build();
        assert_eq!(retry_secs(&slow.decide(&sample_error(), 3)), 2);

        let half = RetryStrategyConfig::builder()
            .initial_delay(Duration::from_millis(2500))
            .jitter(JitterStrategy::None)
            .build();
        assert_eq!(retry_secs(&half.decide(&sample_error(), 1)), 3);
    }

    /// Every row of the linear backoff case table, with no jitter. The
    /// JS formula is `min(initialDelay + increment * (attempt - 1),
    /// maxDelay)`, rounded to the nearest second with a 1 s floor. Row G
    /// pins the exponential default schedule, unchanged.
    #[test]
    fn linear_backoff_cases() {
        let linear = |initial: Duration, increment: Duration| {
            RetryStrategyConfig::builder()
                .initial_delay(initial)
                .backoff(Backoff::linear(increment))
                .jitter(JitterStrategy::None)
        };
        let delays = |config: &RetryStrategyConfig, attempts: std::ops::RangeInclusive<u32>| {
            attempts
                .map(|attempt| retry_secs(&config.decide(&sample_error(), attempt)))
                .collect::<Vec<_>>()
        };

        // A: the preset's 1, 2, 3, 4, 5 s.
        let preset = RetryStrategyConfig::linear();
        assert_eq!(delays(&preset, 1..=5), [1, 2, 3, 4, 5], "case A");
        // B: the sixth failure is final.
        assert_eq!(
            preset.decide(&sample_error(), 6),
            RetryDecision::Stop,
            "case B"
        );

        // C: 1, 11, then 21 capped at 15.
        let capped = linear(Duration::from_secs(1), Duration::from_secs(10))
            .max_delay(Duration::from_secs(15))
            .max_attempts(6)
            .build();
        assert_eq!(delays(&capped, 1..=3), [1, 11, 15], "case C");

        // D: 1, 1.25, 1.5, 1.75 round to nearest: 1, 1, 2, 2.
        let fractional = linear(Duration::from_secs(1), Duration::from_millis(250))
            .max_attempts(6)
            .build();
        assert_eq!(delays(&fractional, 1..=4), [1, 1, 2, 2], "case D");

        // E: a zero delay rises to the 1 s floor.
        let zero = linear(Duration::ZERO, Duration::ZERO)
            .max_attempts(3)
            .build();
        assert_eq!(delays(&zero, 1..=1), [1], "case E");

        // F: no_retry stops on the first failure.
        assert_eq!(
            RetryStrategyConfig::no_retry().decide(&sample_error(), 1),
            RetryDecision::Stop,
            "case F"
        );

        // G: the default exponential schedule without jitter, unchanged.
        let exponential = RetryStrategyConfig::builder()
            .max_attempts(6)
            .max_delay(Duration::from_mins(1))
            .jitter(JitterStrategy::None)
            .build();
        assert_eq!(delays(&exponential, 1..=5), [5, 10, 20, 40, 60], "case G");
    }

    /// Half jitter on a linear backoff keeps every sampled delay within
    /// `[base / 2, base]`, with base 8, 16 and 24 s.
    #[test]
    fn linear_half_jitter_stays_within_bounds() {
        let config = RetryStrategyConfig::builder()
            .initial_delay(Duration::from_secs(8))
            .backoff(Backoff::linear(Duration::from_secs(8)))
            .jitter(JitterStrategy::Half)
            .build();

        for (attempt, base) in [(1u32, 8u64), (2, 16), (3, 24)] {
            for _ in 0..100 {
                let secs = retry_secs(&config.decide(&sample_error(), attempt));
                assert!(
                    (base / 2..=base).contains(&secs),
                    "attempt {attempt}: delay {secs}s outside half-jitter bounds \
                     [{}, {base}]",
                    base / 2
                );
            }
        }
    }

    /// A test error type for the `retry_if` case table.
    #[derive(Debug)]
    struct Transient;

    impl std::fmt::Display for Transient {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("transient")
        }
    }

    impl std::error::Error for Transient {}

    fn is_transient(err: &StepError) -> bool {
        std::error::Error::source(err)
            .and_then(|e| e.downcast_ref::<Transient>())
            .is_some()
    }

    fn mentions_timeout(err: &StepError) -> bool {
        std::error::Error::source(err)
            .map(ToString::to_string)
            .is_some_and(|message| message.contains("timeout"))
    }

    fn body_error(source: crate::error::Source) -> StepError {
        StepError::new(StepErrorKind::ExecutionFailed, Some(source))
    }

    /// Every row of the `retry_if` case table: the cap is checked first
    /// (the predicate is not called at the cap), then the predicate, then
    /// the unchanged delay schedule. Matching on the source's type
    /// (`instanceof` in JS), on its message (`includes` in JS), and on
    /// both with `||` (the OR of the two JS lists).
    #[test]
    fn retry_if_filter_cases() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        type Predicate = fn(&StepError) -> bool;
        /// (case, predicate, error, attempt, expected delay secs, predicate called)
        type Case = (
            &'static str,
            Option<Predicate>,
            StepError,
            u32,
            Option<u64>,
            bool,
        );
        let either: Predicate = |err| is_transient(err) || mentions_timeout(err);
        let boom = || body_error("boom".into());
        let transient = || body_error(Box::new(Transient));
        let timeout = || body_error("read timeout".into());

        let cases: Vec<Case> = vec![
            ("A", None, boom(), 1, Some(1), false),
            ("B", Some(|_| false), boom(), 1, None, true),
            ("C", Some(|_| true), boom(), 2, Some(2), true),
            ("D", Some(|_| true), boom(), 3, None, false),
            ("E", Some(is_transient), transient(), 1, Some(1), true),
            ("F", Some(is_transient), boom(), 1, None, true),
            ("G", Some(mentions_timeout), timeout(), 1, Some(1), true),
            ("H", Some(either), boom(), 1, None, true),
            ("I", Some(either), timeout(), 1, Some(1), true),
        ];

        for (case, predicate, err, attempt, expected, called) in cases {
            let calls = Arc::new(AtomicU32::new(0));
            let mut builder = RetryStrategyConfig::builder()
                .max_attempts(3)
                .initial_delay(Duration::from_secs(1))
                .jitter(JitterStrategy::None);
            if let Some(predicate) = predicate {
                let calls = Arc::clone(&calls);
                builder = builder.retry_if(move |err| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    predicate(err)
                });
            }
            let config = builder.build();

            let decision = config.decide(&err, attempt);
            let expected = expected.map_or(RetryDecision::Stop, |secs| {
                RetryDecision::retry(Duration::from_secs(secs))
            });
            assert_eq!(decision, expected, "case {case}");
            assert_eq!(
                calls.load(Ordering::SeqCst),
                u32::from(called),
                "case {case}: predicate calls"
            );
        }
    }

    /// The predicate sees the strategy's error kind, so a filter can tell
    /// an interrupted at-most-once attempt from a body error.
    #[test]
    fn retry_if_sees_the_error_kind() {
        let config = RetryStrategyConfig::builder()
            .max_attempts(3)
            .initial_delay(Duration::from_secs(1))
            .jitter(JitterStrategy::None)
            .retry_if(|err| matches!(err.kind(), StepErrorKind::ExecutionFailed))
            .build();
        let interrupted = StepError::new(StepErrorKind::Interrupted, None);
        assert_eq!(config.decide(&interrupted, 1), RetryDecision::Stop);
        assert_eq!(
            config.decide(&sample_error(), 1),
            RetryDecision::retry(Duration::from_secs(1))
        );
    }

    /// `into_retry_strategy` passes the error to the filter.
    #[test]
    fn into_retry_strategy_applies_retry_if() {
        let strategy = RetryStrategyConfig::builder()
            .retry_if(|_| false)
            .build()
            .into_retry_strategy();
        assert_eq!(strategy(&sample_error(), 1), RetryDecision::Stop);
    }
}

#[cfg(test)]
mod coordinator_tests {
    use crate::driver::InvocationOutcome;
    use crate::driver::test_support::{
        RefreshClient, RefreshRequest, assert_near, drive_handler, named, operation_like,
        poll_once, refresh_ctx, wire_err,
    };
    use aws_sdk_lambda::types::{
        ErrorObject, Operation, OperationAction, OperationStatus, OperationType, OperationUpdate,
        StepDetails,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// A step record of `update` with `status` and `attempt`, and, when
    /// `next_in` is `Some`, a next attempt `next_in` from now.
    fn step_record(
        req: &RefreshRequest<'_>,
        update: &OperationUpdate,
        status: OperationStatus,
        next_in: Option<Duration>,
    ) -> Operation {
        let mut details = StepDetails::builder().attempt(1);
        if let Some(next_in) = next_in {
            details = details.next_attempt_timestamp(req.timestamp_in(next_in));
        }
        operation_like(update, status)
            .step_details(details.build())
            .build()
            .expect("all required fields set")
    }

    /// Answers a RETRY of `name` with `PENDING` and a next attempt 1 s
    /// ahead, and the first refresh with `name` `READY`.
    fn retry_client(name: &'static str) -> RefreshClient {
        RefreshClient::new(move |req| {
            let mut ops = Vec::new();
            if let Some(retry) = named(req.updates, name, &OperationAction::Retry) {
                ops.push(step_record(
                    req,
                    retry,
                    OperationStatus::Pending,
                    Some(secs(1)),
                ));
            }
            if req.empty_number == 1
                && let Some(retry) = named(req.history, name, &OperationAction::Retry)
            {
                ops.push(step_record(req, retry, OperationStatus::Ready, None));
            }
            Ok(ops)
        })
    }

    /// Retries attempt 1 after 1 s and stops at attempt 2.
    fn retry_once(_err: &crate::StepError, attempt: u32) -> crate::RetryDecision {
        if attempt < 2 {
            crate::RetryDecision::retry(secs(1))
        } else {
            crate::RetryDecision::Stop
        }
    }

    /// A step that sleeps 3 s of tokio time.
    async fn sleeping_step(ctx: &crate::DurableContext) -> Result<u32, crate::error::WireError> {
        ctx.step(|_| async {
            tokio::time::sleep(secs(3)).await;
            Ok(1_u32)
        })
        .name("s")
        .await
        .map_err(wire_err)
    }

    #[tokio::test(start_paused = true)]
    async fn step_retry_runs_next_attempt_in_invocation() {
        let client = Arc::new(retry_client("flaky"));
        let ctx = refresh_ctx(&client);
        let start = tokio::time::Instant::now();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let body_attempts = Arc::clone(&attempts);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut flaky = std::pin::pin!(
                ctx.step(move |step_ctx| {
                    let attempts = Arc::clone(&body_attempts);
                    async move {
                        attempts
                            .lock()
                            .expect("lock")
                            .push((step_ctx.attempt(), start.elapsed()));
                        if step_ctx.attempt() < 2 {
                            return Err::<u32, crate::BoxError>("transient".into());
                        }
                        Ok(7)
                    }
                })
                .name("flaky")
                .retry_strategy(retry_once)
                .spawn()
            );
            poll_once(flaky.as_mut()).await;
            sleeping_step(&ctx).await?;
            let value = flaky.await.map_err(wire_err)?;
            Ok(value.to_string())
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Complete("7".to_owned()));
        let attempts = attempts.lock().expect("lock").clone();
        let numbers: Vec<u32> = attempts.iter().map(|(n, _)| *n).collect();
        assert_eq!(numbers, vec![1, 2]);
        assert_near(attempts.get(1).expect("attempt 2 ran").1, secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn step_retry_in_invocation_fires_start() {
        use crate::plugin::AttemptOutcome::{Failed, Succeeded};
        let client = Arc::new(retry_client("flaky"));
        let hooks = crate::plugin::test_support::OpHooks::default();
        let ctx = crate::DurableContext::new_root_with_client_and_defaults(
            "arn:aws:lambda:us-east-1:1:function:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(crate::engine::CheckpointLog::empty()),
            Arc::clone(&client) as Arc<dyn crate::client::ExecutionClient>,
            "t0".to_owned(),
            Duration::ZERO,
            0,
            Some(hooks.plugins()),
        );
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut flaky = std::pin::pin!(
                ctx.step(|step_ctx| async move {
                    if step_ctx.attempt() < 2 {
                        return Err::<u32, crate::BoxError>("transient".into());
                    }
                    Ok(7)
                })
                .name("flaky")
                .retry_strategy(retry_once)
                .spawn()
            );
            poll_once(flaky.as_mut()).await;
            sleeping_step(&ctx).await?;
            let value = flaky.await.map_err(wire_err)?;
            Ok(value.to_string())
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Complete("7".to_owned()));
        let records = hooks.of("flaky");
        let shapes: Vec<_> = records
            .iter()
            .map(crate::plugin::test_support::OpRecord::shape)
            .collect();
        assert_eq!(
            shapes,
            [
                ("start", false, None, None),
                ("attempt_start", false, Some(1), None),
                ("attempt_end", false, Some(1), Some(Failed)),
                ("start", true, None, None),
                ("attempt_start", false, Some(2), None),
                ("attempt_end", false, Some(2), Some(Succeeded)),
                ("end", false, None, None),
            ]
        );
        let error = records.get(2).and_then(|r| r.error.as_deref());
        assert_eq!(error, Some("transient"));
        // The client returns no record for the SUCCEED, so the result is
        // the one the SDK wrote.
        let result = records.get(5).and_then(|r| r.result.as_deref());
        assert_eq!(result, Some("7"));
        let statuses: Vec<_> = records.iter().map(|r| r.status).collect();
        assert_eq!(
            statuses,
            [
                Some(crate::OperationStatus::Started),
                Some(crate::OperationStatus::Started),
                Some(crate::OperationStatus::Pending),
                Some(crate::OperationStatus::Started),
                Some(crate::OperationStatus::Started),
                Some(crate::OperationStatus::Succeeded),
                Some(crate::OperationStatus::Succeeded),
            ]
        );
    }

    /// Rule 7.3: `on_attempt_start`, the user-function hooks and the
    /// wrap of attempt 2 share one info: `Started`, attempt 2, not a
    /// replay, with the attempt's start timestamp. `on_operation_start`
    /// of attempt 2 is a replay.
    #[tokio::test(start_paused = true)]
    async fn attempt_info_shared_by_hooks() {
        let client = Arc::new(retry_client("flaky"));
        let hooks = crate::plugin::recorder::UfHooks::default();
        let ctx = crate::DurableContext::new_root_with_client_and_defaults(
            "arn:aws:lambda:us-east-1:1:function:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(crate::engine::CheckpointLog::empty()),
            Arc::clone(&client) as Arc<dyn crate::client::ExecutionClient>,
            "t0".to_owned(),
            Duration::ZERO,
            0,
            Some(hooks.plugins()),
        );
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut flaky = std::pin::pin!(
                ctx.step(|step_ctx| async move {
                    if step_ctx.attempt() < 2 {
                        return Err::<u32, crate::BoxError>("transient".into());
                    }
                    Ok(7)
                })
                .name("flaky")
                .retry_strategy(retry_once)
                .spawn()
            );
            poll_once(flaky.as_mut()).await;
            sleeping_step(&ctx).await?;
            let value = flaky.await.map_err(wire_err)?;
            Ok(value.to_string())
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Complete("7".to_owned()));
        let records = hooks.of("flaky");
        let starts: Vec<_> = records.iter().filter(|r| r.hook == "start").collect();
        assert_eq!(starts.len(), 2, "{records:?}");
        assert!(starts.get(1).is_some_and(|r| r.replay), "{starts:?}");
        let second = records
            .iter()
            .position(|r| r.hook == "attempt_start" && r.attempt == Some(2))
            .expect("attempt 2 started");
        let shared: Vec<_> = records
            .get(second..)
            .unwrap_or_default()
            .iter()
            .filter(|r| {
                matches!(
                    r.hook,
                    "attempt_start" | "uf_start" | "wrap_enter" | "wrap_exit" | "uf_end"
                )
            })
            .collect();
        let hook_names: Vec<_> = shared.iter().map(|r| r.hook).collect();
        assert_eq!(
            hook_names,
            [
                "attempt_start",
                "uf_start",
                "wrap_enter",
                "wrap_exit",
                "uf_end"
            ]
        );
        let first = shared.first().expect("attempt_start");
        for record in &shared {
            assert_eq!(
                record.info_addr, first.info_addr,
                "{} shares the info",
                record.hook
            );
            assert_eq!(record.status, Some(crate::OperationStatus::Started));
            assert_eq!(record.info_attempt, Some(2));
            assert!(!record.replay, "{}", record.hook);
            assert!(record.has_start_timestamp, "{}", record.hook);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn each_attempt_starts_from_original_captures() {
        let client = Arc::new(retry_client("vec"));
        let ctx = refresh_ctx(&client);
        let outcome = drive_handler(ctx, None, |ctx| async move {
            let v = vec![0_u32];
            let mut step = std::pin::pin!(
                ctx.step(move |step_ctx| async move {
                    let mut v = v;
                    v.push(step_ctx.attempt());
                    if step_ctx.attempt() < 2 {
                        return Err::<Vec<u32>, crate::BoxError>("transient".into());
                    }
                    Ok(v)
                })
                .name("vec")
                .retry_strategy(retry_once)
                .spawn()
            );
            poll_once(step.as_mut()).await;
            sleeping_step(&ctx).await?;
            let v = step.await.map_err(wire_err)?;
            Ok(format!("{v:?}"))
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Complete("[0, 2]".to_owned()));
    }

    #[tokio::test(start_paused = true)]
    async fn arc_capture_is_shared_across_attempts_in_invocation() {
        let client = Arc::new(retry_client("arc"));
        let ctx = refresh_ctx(&client);
        let counter = Arc::new(AtomicUsize::new(0));
        let handler_counter = Arc::clone(&counter);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut step = std::pin::pin!(
                ctx.step(move |step_ctx| async move {
                    handler_counter.fetch_add(1, Ordering::SeqCst);
                    if step_ctx.attempt() < 2 {
                        return Err::<u32, crate::BoxError>("transient".into());
                    }
                    Ok(1)
                })
                .name("arc")
                .retry_strategy(retry_once)
                .spawn()
            );
            poll_once(step.as_mut()).await;
            sleeping_step(&ctx).await?;
            step.await.map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Complete("done".to_owned()));
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn lone_step_retry_suspends() {
        let client = Arc::new(retry_client("lone"));
        let ctx = refresh_ctx(&client);
        let runs = Arc::new(AtomicUsize::new(0));
        let body_runs = Arc::clone(&runs);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            ctx.step(move |_| async move {
                body_runs.fetch_add(1, Ordering::SeqCst);
                Err::<u32, crate::BoxError>("transient".into())
            })
            .name("lone")
            .retry_strategy(retry_once)
            .await
            .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Pending);
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the body ran once");
        assert!(client.empty_calls().is_empty(), "no refresh was sent");
    }

    #[tokio::test(start_paused = true)]
    async fn replayed_pending_step_runs_next_attempt_in_invocation() {
        let client = Arc::new(RefreshClient::new(|req| {
            let mut ops = Vec::new();
            if req.empty_number == 1 {
                ops.push(
                    operation_like(&flaky_update(), OperationStatus::Ready)
                        .step_details(StepDetails::builder().attempt(1).build())
                        .build()
                        .expect("all required fields set"),
                );
            }
            Ok(ops)
        }));
        let ctx = pending_flaky_ctx(&client);
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let body_attempts = Arc::clone(&attempts);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut flaky = std::pin::pin!(
                ctx.step(move |step_ctx| {
                    let attempts = Arc::clone(&body_attempts);
                    async move {
                        attempts.lock().expect("lock").push(step_ctx.attempt());
                        Ok::<u32, crate::BoxError>(7)
                    }
                })
                .name("flaky")
                .retry_strategy(retry_once)
                .spawn()
            );
            poll_once(flaky.as_mut()).await;
            sleeping_step(&ctx).await?;
            let value = flaky.await.map_err(wire_err)?;
            Ok(value.to_string())
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Complete("7".to_owned()));
        assert_eq!(*attempts.lock().expect("lock"), vec![2]);
    }

    /// The root context over a log that holds the step `flaky` `PENDING`
    /// after attempt 1, with its next attempt 1 s ahead.
    fn pending_flaky_ctx(client: &Arc<RefreshClient>) -> crate::DurableContext {
        let pending = operation_like(&flaky_update(), OperationStatus::Pending)
            .step_details(
                StepDetails::builder()
                    .attempt(1)
                    .next_attempt_timestamp(aws_smithy_types::DateTime::from(
                        std::time::SystemTime::now() + secs(1),
                    ))
                    .build(),
            )
            .build()
            .expect("all required fields set");
        crate::DurableContext::new_root_with_client(
            "arn:aws:lambda:us-east-1:1:function:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(crate::client::operations_to_checkpoint_log(&[pending])),
            Arc::clone(client) as Arc<dyn crate::client::ExecutionClient>,
            "t0".to_owned(),
        )
    }

    /// A waiting step whose record turns terminal returns the recorded
    /// outcome in the invocation, without running the body and without an
    /// `operation_replayed` event.
    #[tokio::test(start_paused = true)]
    async fn pending_step_returns_terminal_record_in_invocation() {
        let (events, _guard) = crate::driver::test_support::EventMessages::install();
        let client = Arc::new(RefreshClient::new(|req| {
            let mut ops = Vec::new();
            if req.empty_number == 1 {
                ops.push(
                    operation_like(&flaky_update(), OperationStatus::Succeeded)
                        .step_details(StepDetails::builder().attempt(2).result("5").build())
                        .build()
                        .expect("all required fields set"),
                );
            }
            Ok(ops)
        }));
        let ctx = pending_flaky_ctx(&client);
        let runs = Arc::new(AtomicUsize::new(0));
        let body_runs = Arc::clone(&runs);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut flaky = std::pin::pin!(
                ctx.step(move |_| async move {
                    body_runs.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, crate::BoxError>(7)
                })
                .name("flaky")
                .spawn()
            );
            poll_once(flaky.as_mut()).await;
            sleeping_step(&ctx).await?;
            let value = flaky.await.map_err(wire_err)?;
            Ok(value.to_string())
        })
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Complete("5".to_owned()));
        assert_eq!(runs.load(Ordering::SeqCst), 0, "the body never ran");
        assert_eq!(
            events.replayed(),
            0,
            "a resumed record emits no replay event"
        );
    }

    /// A waiting step whose record turns FAILED returns the recorded error
    /// in the invocation, without running the body and without an
    /// `operation_replayed` event.
    #[tokio::test(start_paused = true)]
    async fn pending_step_returns_failed_record_in_invocation() {
        let (events, _guard) = crate::driver::test_support::EventMessages::install();
        let client = Arc::new(RefreshClient::new(|req| {
            let mut ops = Vec::new();
            if req.empty_number == 1 {
                ops.push(
                    operation_like(&flaky_update(), OperationStatus::Failed)
                        .step_details(
                            StepDetails::builder()
                                .attempt(2)
                                .error(
                                    ErrorObject::builder()
                                        .error_type("PaymentError")
                                        .error_message("declined")
                                        .build(),
                                )
                                .build(),
                        )
                        .build()
                        .expect("all required fields set"),
                );
            }
            Ok(ops)
        }));
        let ctx = pending_flaky_ctx(&client);
        let runs = Arc::new(AtomicUsize::new(0));
        let body_runs = Arc::clone(&runs);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut flaky = std::pin::pin!(
                ctx.step(move |_| async move {
                    body_runs.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, crate::BoxError>(7)
                })
                .name("flaky")
                .spawn()
            );
            poll_once(flaky.as_mut()).await;
            sleeping_step(&ctx).await?;
            let err = flaky.await.expect_err("the recorded failure returns");
            let error_type = err
                .wire()
                .and_then(crate::WireError::error_type)
                .unwrap_or_default()
                .to_owned();
            Ok(error_type)
        })
        .await
        .expect("no panic");
        assert_eq!(
            outcome,
            InvocationOutcome::Complete("PaymentError".to_owned())
        );
        assert_eq!(runs.load(Ordering::SeqCst), 0, "the body never ran");
        assert_eq!(
            events.replayed(),
            0,
            "a resumed record emits no replay event"
        );
    }

    /// The identity of the first root step, named `flaky`, as an update.
    fn flaky_update() -> OperationUpdate {
        OperationUpdate::builder()
            .id(crate::engine::compute_wire_id_public("1"))
            .r#type(OperationType::Step)
            .sub_type(super::STEP_SUB_TYPE)
            .name("flaky")
            .action(OperationAction::Start)
            .build()
            .expect("all required fields set")
    }

    /// A [`RefreshClient`] that accepts every pause call and counts them.
    /// The service has not processed the pause yet, so it keeps answering
    /// checkpoints with a token and reports the retried step `READY`.
    struct PausingRefresh(RefreshClient, Mutex<u32>);

    type ClientFuture<'a, T> = std::pin::Pin<
        Box<dyn Future<Output = Result<T, crate::client::ExecutionClientError>> + Send + 'a>,
    >;

    impl crate::client::ExecutionClient for PausingRefresh {
        fn checkpoint(
            &self,
            arn: &str,
            token: &str,
            updates: Vec<OperationUpdate>,
        ) -> ClientFuture<'_, crate::client::CheckpointOutput> {
            self.0.checkpoint(arn, token, updates)
        }

        fn get_state(
            &self,
            arn: &str,
            token: &str,
            marker: Option<&str>,
        ) -> ClientFuture<'_, crate::client::GetStateOutput> {
            self.0.get_state(arn, token, marker)
        }

        fn pause_execution(
            &self,
            _arn: &str,
            _client_token: &str,
            _reason: &str,
        ) -> Option<crate::client::PauseFuture<'_>> {
            *self.1.lock().expect("lock") += 1;
            Some(Box::pin(async { Ok(()) }))
        }
    }

    /// A step that paused runs no further attempt in the invocation, even
    /// when another branch keeps the invocation running past the retry
    /// delay and the service still reports the step `READY`. The other
    /// branch runs to its checkpoint, and the invocation ends `PENDING`.
    #[tokio::test(start_paused = true)]
    async fn paused_step_does_not_run_again_in_the_same_invocation() {
        let client = Arc::new(PausingRefresh(retry_client("flaky"), Mutex::new(0)));
        let ctx = crate::DurableContext::new_root_with_client(
            "arn:aws:lambda:us-east-1:1:function:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(crate::engine::CheckpointLog::empty()),
            Arc::clone(&client) as Arc<dyn crate::client::ExecutionClient>,
            "t0".to_owned(),
        );
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let body_attempts = Arc::clone(&attempts);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let mut flaky = std::pin::pin!(
                ctx.step(move |step_ctx| {
                    let attempts = Arc::clone(&body_attempts);
                    async move {
                        attempts.lock().expect("lock").push(step_ctx.attempt());
                        if step_ctx.attempt() < 2 {
                            return Err::<u32, crate::BoxError>("transient".into());
                        }
                        Ok(7)
                    }
                })
                .name("flaky")
                .retry_strategy(|_err: &crate::StepError, attempt: u32| {
                    if attempt < 2 {
                        crate::RetryDecision::retry(secs(1)).with_pause(true)
                    } else {
                        crate::RetryDecision::Stop
                    }
                })
                .spawn()
            );
            poll_once(flaky.as_mut()).await;
            sleeping_step(&ctx).await?;
            let value = flaky.await.map_err(wire_err)?;
            Ok(value.to_string())
        })
        .await
        .expect("no panic");
        assert_eq!(*client.1.lock().expect("lock"), 1, "one pause call");
        assert_eq!(*attempts.lock().expect("lock"), vec![1]);
        assert_eq!(outcome, InvocationOutcome::Pending);
    }
}

/// When an attempt's body runs relative to its `START` write. Every test
/// runs under paused tokio time, with a client that answers each
/// checkpoint call 500 ms after it receives it.
#[cfg(test)]
mod start_write_tests {
    use crate::StepSemantics;
    use crate::driver::InvocationOutcome;
    use crate::driver::test_support::{LatencyClient, drive_handler, latency_ctx, wire_err};
    use aws_sdk_lambda::types::OperationAction;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    const LATENCY: Duration = Duration::from_millis(500);

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    /// Runs, on a client with [`LATENCY`] and `buffer_window`, a handler
    /// whose step records the tokio time its body starts and returns `1`.
    /// Returns the client, the time the body started, and the handler's
    /// outcome: the step's value and the time the step returned.
    async fn timed_step(
        buffer_window: Duration,
        semantics: StepSemantics,
    ) -> (Arc<LatencyClient>, Duration, InvocationOutcome) {
        let client = Arc::new(LatencyClient::new(LATENCY));
        let ctx = latency_ctx(&client, buffer_window);
        let started = Arc::new(Mutex::new(None));
        let body_started = Arc::clone(&started);
        let clock = Arc::clone(&client);
        let outcome = drive_handler(ctx, None, move |ctx| async move {
            let body_clock = Arc::clone(&clock);
            let value = ctx
                .step(move |_| {
                    let started = Arc::clone(&body_started);
                    let clock = Arc::clone(&body_clock);
                    async move {
                        *started.lock().expect("lock") = Some(clock.elapsed());
                        Ok(1_u32)
                    }
                })
                .name("s")
                .semantics(semantics)
                .await
                .map_err(wire_err)?;
            Ok(format!("{value}@{}", clock.elapsed().as_millis()))
        })
        .await
        .expect("no panic");
        let started = started.lock().expect("lock").expect("the body ran");
        (client, started, outcome)
    }

    #[tokio::test(start_paused = true)]
    async fn at_least_once_body_starts_before_start_response() {
        let (client, started, outcome) =
            timed_step(Duration::ZERO, StepSemantics::AtLeastOnce).await;
        assert_eq!(started, ms(0), "the body starts before START is answered");
        let start = client.request_with(&OperationAction::Start).expect("START");
        let succeed = client
            .request_with(&OperationAction::Succeed)
            .expect("SUCCEED");
        assert_eq!(start.received, ms(0));
        assert_eq!(
            succeed.received,
            ms(0),
            "SUCCEED is queued behind START without waiting for its response"
        );
        assert_eq!(
            step_actions(&client),
            [OperationAction::Start, OperationAction::Succeed]
        );
        assert_eq!(
            outcome,
            InvocationOutcome::Complete("1@500".to_owned()),
            "the step returns once SUCCEED is answered: one round trip"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn buffered_start_precedes_outcome() {
        let (client, started, outcome) = timed_step(ms(50), StepSemantics::AtLeastOnce).await;
        assert_eq!(started, ms(0), "the body starts before START is answered");
        let requests = client.requests();
        let first = requests.first().expect("a request");
        let actions: Vec<&OperationAction> = first
            .updates
            .iter()
            .map(aws_sdk_lambda::types::OperationUpdate::action)
            .collect();
        assert_eq!(
            actions,
            vec![&OperationAction::Start, &OperationAction::Succeed],
            "START and SUCCEED wait in the buffer, in that order, and go out together"
        );
        assert!(matches!(outcome, InvocationOutcome::Complete(ref v) if v.starts_with("1@")));
    }

    /// The actions of the step updates `client` received, in order.
    fn step_actions(client: &LatencyClient) -> Vec<OperationAction> {
        client
            .requests()
            .iter()
            .flat_map(|r| r.updates.clone())
            .filter(|u| u.r#type() == &aws_sdk_lambda::types::OperationType::Step)
            .map(|u| u.action().clone())
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn at_least_once_async_returns_before_start_and_succeed_responses() {
        let (client, started, outcome) =
            timed_step(Duration::ZERO, StepSemantics::AtLeastOnceAsync).await;
        assert_eq!(started, ms(0), "the body starts before START is answered");
        let start = client.request_with(&OperationAction::Start).expect("START");
        let succeed = client
            .request_with(&OperationAction::Succeed)
            .expect("SUCCEED");
        assert_eq!(start.received, ms(0));
        assert_eq!(succeed.received, ms(0), "SUCCEED does not wait for START");
        assert_eq!(
            step_actions(&client),
            [OperationAction::Start, OperationAction::Succeed]
        );
        assert_eq!(
            outcome,
            InvocationOutcome::Complete("1@0".to_owned()),
            "the step returns before START and SUCCEED are answered"
        );
    }

    /// Under a coalescing window the async step still returns at once:
    /// `START` and `SUCCEED` wait in the buffer, in that order.
    #[tokio::test(start_paused = true)]
    async fn buffered_at_least_once_async_returns_before_start_and_succeed_responses() {
        let (client, _started, outcome) = timed_step(ms(50), StepSemantics::AtLeastOnceAsync).await;
        let start = client.request_with(&OperationAction::Start).expect("START");
        let succeed = client
            .request_with(&OperationAction::Succeed)
            .expect("SUCCEED");
        assert!(start.received >= ms(0) && succeed.received >= start.received);
        assert_eq!(
            step_actions(&client),
            [OperationAction::Start, OperationAction::Succeed]
        );
        assert_eq!(
            outcome,
            InvocationOutcome::Complete("1@0".to_owned()),
            "the step returns before START and SUCCEED are answered"
        );
    }

    /// The `START` of an async step fails while its `SUCCEED` waits behind
    /// it. The execution fails with the checkpoint error, and the step
    /// records no outcome.
    #[tokio::test(start_paused = true)]
    async fn at_least_once_async_failed_start_records_no_outcome() {
        let client = Arc::new(LatencyClient::new(LATENCY).failing_start());
        let ctx = latency_ctx(&client, Duration::ZERO);
        let outcome = drive_handler(ctx.clone(), None, move |ctx| async move {
            ctx.step(|_| async { Ok(1_u32) })
                .name("s")
                .semantics(StepSemantics::AtLeastOnceAsync)
                .await
                .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await
        .expect("no panic");
        let InvocationOutcome::Failed { error } = &outcome else {
            unreachable!("expected a failed execution, got {outcome:?}");
        };
        assert_eq!(
            error.error_type(),
            Some(crate::error::CHECKPOINT_EXECUTION_FAILED_ERROR_TYPE)
        );
        let view = ctx.checkpoint_status_view("1");
        assert!(
            view.as_ref()
                .is_none_or(|v| v.status != crate::engine::CheckpointStatus::Succeeded),
            "no SUCCEEDED record: {view:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    #[expect(deprecated, reason = "the test checks the deprecated names")]
    async fn deprecated_names_behave_as_new_names() {
        assert_eq!(StepSemantics::default(), StepSemantics::AtLeastOnce);
        assert_eq!(
            StepSemantics::AtLeastOncePerRetry,
            StepSemantics::AtLeastOnce
        );
        assert_eq!(StepSemantics::AtMostOncePerRetry, StepSemantics::AtMostOnce);
        assert_ne!(
            StepSemantics::AtLeastOncePerRetry,
            StepSemantics::AtMostOnce
        );
        assert_ne!(
            StepSemantics::AtLeastOncePerRetry,
            StepSemantics::AtLeastOnceAsync
        );

        let (_client, started, outcome) =
            timed_step(Duration::ZERO, StepSemantics::AtLeastOncePerRetry).await;
        assert_eq!(started, ms(0), "the body starts before START is answered");
        assert_eq!(outcome, InvocationOutcome::Complete("1@500".to_owned()));

        let (_client, started, _outcome) =
            timed_step(Duration::ZERO, StepSemantics::AtMostOncePerRetry).await;
        assert_eq!(started, ms(500), "the body starts after START is answered");
    }

    /// A step whose body fails with no retry, under `semantics`. Returns
    /// the client and the tokio time the step returned its error.
    async fn failing_step(semantics: StepSemantics) -> (Arc<LatencyClient>, Duration) {
        let client = Arc::new(LatencyClient::new(LATENCY));
        let ctx = latency_ctx(&client, Duration::ZERO);
        let clock = Arc::clone(&client);
        let returned = Arc::new(Mutex::new(None));
        let step_returned = Arc::clone(&returned);
        drive_handler(ctx, None, move |ctx| async move {
            let result: Result<u32, _> = ctx
                .step(|_| async { Err("boom".into()) })
                .name("s")
                .semantics(semantics)
                .retry_strategy(|_, _| crate::RetryDecision::Stop)
                .await;
            *step_returned.lock().expect("lock") = Some(clock.elapsed());
            result.map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await
        .expect("no panic");
        let returned = returned.lock().expect("lock").expect("the step returned");
        (client, returned)
    }

    #[tokio::test(start_paused = true)]
    async fn at_least_once_async_waits_for_fail_response() {
        let (client, returned) = failing_step(StepSemantics::AtLeastOnceAsync).await;
        let fail = client.request_with(&OperationAction::Fail).expect("FAIL");
        assert_eq!(fail.received, ms(500), "FAIL waits for the START response");
        assert_eq!(returned, ms(1000), "the step waits for FAIL");
    }

    #[tokio::test(start_paused = true)]
    async fn at_most_once_body_waits_for_start_response() {
        let (_client, started, outcome) =
            timed_step(Duration::ZERO, StepSemantics::AtMostOnce).await;
        assert_eq!(started, ms(500), "the body starts after START is answered");
        assert!(matches!(outcome, InvocationOutcome::Complete(ref v) if v.starts_with("1@")));
    }

    /// Asserts that a drive whose `START` write failed failed the
    /// execution with the checkpoint error's type, and sent no outcome
    /// without its `START`: an outcome queued behind `START` travels in the
    /// rejected request, and nothing is sent after it.
    fn assert_failed_without_outcome(client: &LatencyClient, outcome: &InvocationOutcome) {
        let InvocationOutcome::Failed { error } = outcome else {
            unreachable!("expected a failed execution, got {outcome:?}");
        };
        assert_eq!(
            error.error_type(),
            Some(crate::error::CHECKPOINT_EXECUTION_FAILED_ERROR_TYPE)
        );
        assert!(client.request_with(&OperationAction::Start).is_some());
        let requests = client.requests();
        for request in &requests {
            let has =
                |action: &OperationAction| request.updates.iter().any(|u| u.action() == action);
            if has(&OperationAction::Succeed)
                || has(&OperationAction::Fail)
                || has(&OperationAction::Retry)
            {
                assert!(
                    has(&OperationAction::Start),
                    "an outcome was sent without its START"
                );
            }
        }
        assert_eq!(
            requests.len(),
            1,
            "nothing is sent after the rejected START request"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failed_start_write_writes_no_outcome() {
        // (a) A step.
        let client = Arc::new(LatencyClient::new(LATENCY).failing_start());
        let runs = Arc::new(AtomicUsize::new(0));
        let body_runs = Arc::clone(&runs);
        let outcome = drive_handler(
            latency_ctx(&client, Duration::ZERO),
            None,
            move |ctx| async move {
                ctx.step(move |_| async move {
                    body_runs.fetch_add(1, Ordering::SeqCst);
                    Ok(1_u32)
                })
                .name("s")
                .await
                .map_err(wire_err)?;
                Ok("done".to_owned())
            },
        )
        .await
        .expect("no panic");
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the body ran once");
        assert_failed_without_outcome(&client, &outcome);

        // (b) A condition check.
        let client = Arc::new(LatencyClient::new(LATENCY).failing_start());
        let checks = Arc::new(AtomicUsize::new(0));
        let check_runs = Arc::clone(&checks);
        let outcome = drive_handler(
            latency_ctx(&client, Duration::ZERO),
            None,
            move |ctx| async move {
                ctx.wait_for_condition(
                    move |_, state: u32| {
                        let checks = Arc::clone(&check_runs);
                        async move {
                            checks.fetch_add(1, Ordering::SeqCst);
                            Ok(state + 1)
                        }
                    },
                    0,
                )
                .wait_strategy_fn(|_state, _attempt| {
                    crate::builders::wait_for_condition::WaitDecision::complete()
                })
                .name("c")
                .await
                .map_err(wire_err)?;
                Ok("done".to_owned())
            },
        )
        .await
        .expect("no panic");
        assert_eq!(checks.load(Ordering::SeqCst), 1, "the check ran once");
        assert_failed_without_outcome(&client, &outcome);
    }

    /// A serdes whose `serialize` fails with a `RetryableSerdesError`.
    struct MarkedSerializeFailure;

    impl crate::serdes::Serdes<u32> for MarkedSerializeFailure {
        // reason: the trait's async-fn form
        #[expect(clippy::unused_async_trait_impl)]
        async fn serialize(
            &self,
            _value: u32,
            _ctx: crate::serdes::SerdesContext,
        ) -> Result<String, crate::BoxError> {
            Err(crate::serdes::RetryableSerdesError::new("transient").into())
        }

        // reason: the trait's async-fn form
        #[expect(clippy::unused_async_trait_impl)]
        async fn deserialize(
            &self,
            _data: String,
            _ctx: crate::serdes::SerdesContext,
        ) -> Result<u32, crate::BoxError> {
            Ok(0)
        }
    }

    /// A serdes whose `serialize` fails with an unmarked error.
    struct SerializeFailure;

    impl crate::serdes::Serdes<u32> for SerializeFailure {
        // reason: the trait's async-fn form
        #[expect(clippy::unused_async_trait_impl)]
        async fn serialize(
            &self,
            _value: u32,
            _ctx: crate::serdes::SerdesContext,
        ) -> Result<String, crate::BoxError> {
            Err("cannot encode".into())
        }

        // reason: the trait's async-fn form
        #[expect(clippy::unused_async_trait_impl)]
        async fn deserialize(
            &self,
            _data: String,
            _ctx: crate::serdes::SerdesContext,
        ) -> Result<u32, crate::BoxError> {
            Ok(0)
        }
    }

    /// The `FAIL` of a result that fails to serialize: a default step
    /// queues it behind `START`, and an async step sends it only after the
    /// `START` response, as before.
    #[tokio::test(start_paused = true)]
    async fn serialization_failure_fail_timing_by_semantics() {
        for (semantics, expected) in [
            (StepSemantics::AtLeastOnce, ms(0)),
            (StepSemantics::AtLeastOnceAsync, ms(500)),
        ] {
            let client = Arc::new(LatencyClient::new(LATENCY));
            drive_handler(
                latency_ctx(&client, Duration::ZERO),
                None,
                move |ctx| async move {
                    let result = ctx
                        .step(|_| async { Ok(1_u32) })
                        .name("s")
                        .semantics(semantics)
                        .serdes(SerializeFailure)
                        .await;
                    assert!(result.is_err(), "{semantics:?}");
                    Ok("done".to_owned())
                },
            )
            .await
            .expect("no panic");
            let fail = client.request_with(&OperationAction::Fail).expect("FAIL");
            assert_eq!(fail.received, expected, "{semantics:?}");
        }
    }

    /// A default step whose result fails to serialize with a marked error
    /// while its `START` is in flight waits for `START` before the serdes
    /// fault ends the invocation. So a rejected `START` fails the
    /// execution, and the retryable fault cannot mask it.
    #[tokio::test(start_paused = true)]
    async fn marked_serialize_failure_waits_for_start() {
        let client = Arc::new(LatencyClient::new(LATENCY).failing_start());
        let outcome = drive_handler(
            latency_ctx(&client, Duration::ZERO),
            None,
            move |ctx| async move {
                ctx.step(|_| async { Ok(1_u32) })
                    .name("s")
                    .serdes(MarkedSerializeFailure)
                    .await
                    .map_err(wire_err)?;
                Ok("done".to_owned())
            },
        )
        .await
        .expect("no panic");
        assert_failed_without_outcome(&client, &outcome);
    }

    /// A default step whose body fails at once, and whose strategy
    /// retries, sends its `START` and `RETRY` in one request.
    #[tokio::test(start_paused = true)]
    async fn fast_failure_sends_start_and_retry_together() {
        let client = Arc::new(LatencyClient::new(LATENCY));
        let outcome = drive_handler(
            latency_ctx(&client, Duration::ZERO),
            None,
            move |ctx| async move {
                ctx.step(|_| async { Err::<u32, crate::BoxError>("boom".into()) })
                    .name("s")
                    .retry_strategy(|_, _| crate::RetryDecision::retry(Duration::from_secs(5)))
                    .await
                    .map_err(wire_err)?;
                Ok("done".to_owned())
            },
        )
        .await
        .expect("no panic");
        assert_eq!(outcome, InvocationOutcome::Pending);
        let first = client.requests().first().cloned().expect("a request");
        let actions: Vec<_> = first.updates.iter().map(|u| u.action().clone()).collect();
        assert_eq!(actions, [OperationAction::Start, OperationAction::Retry]);
    }

    /// A default step whose body fails after its `START` was sent on its
    /// own queues its `RETRY` behind it. When `START` is rejected, the
    /// `RETRY` is never sent and the execution fails.
    #[tokio::test(start_paused = true)]
    async fn rejected_start_drops_queued_retry() {
        let client = Arc::new(LatencyClient::new(LATENCY).failing_start());
        let outcome = drive_handler(
            latency_ctx(&client, Duration::ZERO),
            None,
            move |ctx| async move {
                ctx.step(|_| async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Err::<u32, crate::BoxError>("boom".into())
                })
                .name("s")
                .retry_strategy(|_, _| crate::RetryDecision::retry(Duration::from_secs(5)))
                .await
                .map_err(wire_err)?;
                Ok("done".to_owned())
            },
        )
        .await
        .expect("no panic");
        assert_failed_without_outcome(&client, &outcome);
        let start = client.request_with(&OperationAction::Start).expect("START");
        assert_eq!(start.updates.len(), 1, "START was sent on its own");
        assert!(
            !client.received_outcome(),
            "the queued RETRY was never sent"
        );
    }

    /// Asserts that a drive whose body or check panicked with `"boom"`
    /// before its `START` was answered kept the `START` write: the write
    /// was answered, no outcome was sent, the record is `STARTED`, and the
    /// panic left the drive only after the answer.
    fn assert_start_kept(
        client: &LatencyClient,
        ctx: &crate::DurableContext,
        result: Result<InvocationOutcome, Box<dyn std::any::Any + Send + 'static>>,
        returned: Duration,
    ) {
        let start = client.request_with(&OperationAction::Start).expect("START");
        let answered = start.answered.expect("START was answered");
        assert_eq!(answered, start.received + LATENCY);
        assert!(!client.received_outcome(), "no outcome update was sent");
        let wire_id = start.updates.first().expect("an update").id();
        assert_eq!(crate::engine::compute_wire_id_public("1"), wire_id);
        let view = ctx.checkpoint_status_view("1").expect("a record");
        assert_eq!(view.status, crate::engine::CheckpointStatus::Started);
        let payload = result.expect_err("the panic leaves the drive");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"boom"));
        assert!(
            returned >= answered,
            "the drive returned at {returned:?}, before {answered:?}"
        );
    }

    /// Drives, on a client with [`LATENCY`] and `buffer_window`, a step
    /// whose body panics with `"boom"` at once, and asserts the `START`
    /// write was kept.
    async fn panicking_step(buffer_window: Duration) {
        let client = Arc::new(LatencyClient::new(LATENCY));
        let ctx = latency_ctx(&client, buffer_window);
        let clock = Arc::clone(&client);
        let result = drive_handler(ctx.clone(), None, |ctx| async move {
            #[expect(clippy::panic)] // reason: the scenario is a panicking body
            let (): () = ctx
                .step(move |_| async move {
                    assert_eq!(
                        clock.elapsed(),
                        ms(0),
                        "the body runs before START is answered"
                    );
                    panic!("boom")
                })
                .name("s")
                .await
                .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await;
        assert_start_kept(&client, &ctx, result, client.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn body_panic_before_start_response_keeps_start_write() {
        // (a) No coalescing window.
        panicking_step(Duration::ZERO).await;
        // (b) A 50 ms coalescing window.
        panicking_step(ms(50)).await;

        // (c) A condition check, no coalescing window.
        let client = Arc::new(LatencyClient::new(LATENCY));
        let ctx = latency_ctx(&client, Duration::ZERO);
        let clock = Arc::clone(&client);
        let result = drive_handler(ctx.clone(), None, |ctx| async move {
            #[expect(clippy::panic)] // reason: the scenario is a panicking check
            ctx.wait_for_condition(
                move |_, _state: u32| {
                    let clock = Arc::clone(&clock);
                    async move {
                        assert_eq!(
                            clock.elapsed(),
                            ms(0),
                            "the check runs before START is answered"
                        );
                        panic!("boom")
                    }
                },
                0,
            )
            .wait_strategy_fn(|_state, _attempt| {
                crate::builders::wait_for_condition::WaitDecision::complete()
            })
            .name("c")
            .await
            .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await;
        assert_start_kept(&client, &ctx, result, client.elapsed());
    }
}

/// The execution's default step semantics
/// ([`default_step_semantics`](crate::OptionsBuilder::default_step_semantics)).
/// Each test checks whether a step awaited its `SUCCEED` write: an
/// `AtLeastOnceAsync` step drops the write without polling it.
#[cfg(test)]
mod default_semantics_tests {
    use crate::StepSemantics;
    use crate::context::DurableContext;
    use crate::driver::test_support::{drive_handler, wire_err};
    use aws_sdk_lambda::types::OperationAction;
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    /// Each `SUCCEED` of a step the recorder saw, with its first-poll flag.
    type Succeeds = Arc<Mutex<Vec<Arc<AtomicBool>>>>;

    /// Drives `handler` on a root whose default step semantics is
    /// `AtLeastOnceAsync`. Returns whether each step `SUCCEED` write was
    /// awaited, in submission order.
    async fn succeeds_awaited<F, Fut>(handler: F) -> Vec<bool>
    where
        F: FnOnce(DurableContext) -> Fut,
        Fut: Future<Output = Result<String, crate::error::WireError>> + Send + 'static,
    {
        let client = Arc::new(crate::client::InMemoryExecutionClient::new(Vec::new()));
        let ctx = DurableContext::test_context_with_depth_and_client(0, client)
            .with_default_step_semantics(StepSemantics::AtLeastOnceAsync);
        let succeeds: Succeeds = Arc::default();
        let recorded = Arc::clone(&succeeds);
        ctx.set_submission_recorder(Arc::new(move |updates, flag| {
            if updates.iter().any(|u| {
                u.action() == &OperationAction::Succeed
                    && u.r#type() == &aws_sdk_lambda::types::OperationType::Step
            }) {
                recorded.lock().expect("lock").push(Arc::clone(flag));
            }
        }));
        drive_handler(ctx, None, handler).await.expect("no panic");
        let succeeds = succeeds.lock().expect("lock");
        succeeds.iter().map(|f| f.load(Ordering::SeqCst)).collect()
    }

    #[tokio::test]
    async fn step_without_semantics_uses_the_default() {
        let awaited = succeeds_awaited(|ctx| async move {
            ctx.step(|_| async { Ok(1_u32) })
                .name("s")
                .await
                .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await;
        assert_eq!(awaited, [false]);
    }

    #[tokio::test]
    async fn step_semantics_wins_over_the_default() {
        let awaited = succeeds_awaited(|ctx| async move {
            ctx.step(|_| async { Ok(1_u32) })
                .name("s")
                .semantics(StepSemantics::AtLeastOnce)
                .await
                .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await;
        assert_eq!(awaited, [true]);
    }

    #[tokio::test]
    async fn child_context_step_uses_the_default() {
        let awaited = succeeds_awaited(|ctx| async move {
            ctx.run_in_child_context(|child| async move {
                child.step(|_| async { Ok(1_u32) }).name("s").await?;
                Ok(())
            })
            .name("child")
            .await
            .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await;
        assert_eq!(awaited, [false]);
    }

    #[tokio::test]
    async fn map_item_step_uses_the_default() {
        let awaited = succeeds_awaited(|ctx| async move {
            ctx.map(vec![1_u32], |item_ctx, item, _index| async move {
                Ok(item_ctx.step(move |_| async move { Ok(item) }).await?)
            })
            .name("map")
            .await
            .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await;
        assert_eq!(awaited, [false]);
    }

    #[tokio::test]
    async fn wait_for_callback_submitter_uses_the_default() {
        let awaited = succeeds_awaited(|ctx| async move {
            let _: String = ctx
                .wait_for_callback(|_, _callback_id| async { Ok(()) })
                .name("cb")
                .await
                .map_err(wire_err)?;
            Ok("done".to_owned())
        })
        .await;
        assert_eq!(awaited, [false]);
    }
}

/// An `AtLeastOnceAsync` step whose `SUCCEED` admission rejects stops, as
/// an awaited step does: the code after it does not run.
#[cfg(test)]
mod rejected_succeed_tests {
    use crate::StepSemantics;
    use crate::context::DurableContext;
    use crate::driver::InvocationOutcome;
    use crate::driver::test_support::{drive_handler, wire_err};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Drives a handler whose async step runs `reject` in its body, in a
    /// child context, and then sets a flag. Returns whether the flag was
    /// set, the outcome (`None` when the drive did not end within 10 s of
    /// tokio time), and the client.
    async fn run(
        reject: fn(&DurableContext),
    ) -> (
        bool,
        Option<InvocationOutcome>,
        Arc<crate::client::InMemoryExecutionClient>,
    ) {
        let client = Arc::new(crate::client::InMemoryExecutionClient::new(Vec::new()));
        let ctx = DurableContext::test_context_with_depth_and_client(
            0,
            Arc::clone(&client) as Arc<dyn crate::client::ExecutionClient>,
        );
        let after = Arc::new(AtomicBool::new(false));
        let step_after = Arc::clone(&after);
        let drive = drive_handler(ctx, None, move |ctx| async move {
            ctx.run_in_child_context(move |child| async move {
                let body_ctx = child.clone();
                child
                    .step(move |_| async move {
                        reject(&body_ctx);
                        Ok(1_u32)
                    })
                    .name("s")
                    .semantics(StepSemantics::AtLeastOnceAsync)
                    .await?;
                step_after.store(true, Ordering::SeqCst);
                Ok(())
            })
            .name("child")
            .await
            .map_err(wire_err)?;
            Ok("done".to_owned())
        });
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), drive)
            .await
            .ok()
            .map(|outcome| outcome.expect("no panic"));
        (after.load(Ordering::SeqCst), outcome, client)
    }

    /// Whether `client` received a `SUCCEED` for a step.
    fn sent_step_succeed(client: &crate::client::InMemoryExecutionClient) -> bool {
        client.recorded_updates().iter().any(|u| {
            u.action() == &aws_sdk_lambda::types::OperationAction::Succeed
                && u.r#type() == &aws_sdk_lambda::types::OperationType::Step
        })
    }

    /// The scope the step runs in is abandoned, as a batch abandons an
    /// item at early completion. The step never returns. In a batch the
    /// SDK also aborts the item's task.
    #[tokio::test(start_paused = true)]
    async fn abandoned_scope_stops_the_step() {
        let (after, outcome, client) = run(|ctx| {
            ctx.admission()
                .abandon(ctx.owners().iter().map(String::as_str));
        })
        .await;
        assert!(!after, "the code after the step does not run");
        assert!(!sent_step_succeed(&client));
        assert_eq!(outcome, None, "the step never returns");
    }

    /// The invocation recorded a fatal error, so no write is admitted.
    #[tokio::test(start_paused = true)]
    async fn fatal_error_stops_the_step() {
        let (after, outcome, client) = run(|ctx| {
            ctx.coordinator()
                .record_fatal("Fatal".to_owned(), "stop".to_owned());
        })
        .await;
        assert!(!after, "the code after the step does not run");
        assert!(!sent_step_succeed(&client));
        assert!(
            matches!(outcome, Some(InvocationOutcome::Failed { .. })),
            "{outcome:?}"
        );
    }
}

#[cfg(test)]
mod pause_tests {
    //! Pausing the execution from a retry decision.

    use std::sync::Arc;
    use std::time::Duration;

    use aws_sdk_lambda::types::OperationAction;

    use super::*;
    use crate::client::{
        ExecutionClientErrorScope, InMemoryExecutionClient, PauseCall, TestResponse,
    };
    use crate::driver::InvocationOutcome;
    use crate::engine::CheckpointLog;

    /// A root context over `client` with `records`.
    fn context(
        client: &Arc<InMemoryExecutionClient>,
        records: Vec<(String, crate::engine::CheckpointRecord)>,
    ) -> DurableContext {
        DurableContext::new_root_with_client(
            "arn:test".to_owned(),
            lambda_runtime::Context::default(),
            Arc::new(CheckpointLog::from_records(records)),
            Arc::clone(client) as Arc<dyn crate::client::ExecutionClient>,
            "token0".to_owned(),
        )
    }

    /// A client that answers every pause with `answer`.
    fn pausing_client(
        answer: Result<(), crate::client::ExecutionClientError>,
    ) -> Arc<InMemoryExecutionClient> {
        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        client.answer_pauses(answer);
        client
    }

    /// Drives one invocation of a step named `s` whose body always fails,
    /// with `strategy`, and returns its outcome.
    async fn drive_failing_step<R>(ctx: &DurableContext, strategy: R) -> InvocationOutcome
    where
        R: Fn(&StepError, u32) -> RetryDecision + Send + Sync + 'static,
    {
        let step = ctx
            .step(|_| async { Err::<u32, BoxError>("down".into()) })
            .name("s")
            .semantics(StepSemantics::AtMostOnce)
            .retry_strategy(strategy);
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, step).await
    }

    fn pause_on(_err: &StepError, _attempt: u32) -> RetryDecision {
        RetryDecision::retry(Duration::from_secs(1)).with_pause(true)
    }

    fn actions(client: &InMemoryExecutionClient) -> Vec<OperationAction> {
        client
            .recorded_updates()
            .iter()
            .map(|u| u.action().clone())
            .collect()
    }

    /// A decision with `pause` set saves the RETRY, then pauses once with
    /// the step's token and reason, and the invocation ends `PENDING`.
    #[tokio::test]
    async fn retry_with_pause_saves_retry_then_pauses() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        assert_eq!(
            drive_failing_step(&ctx, pause_on).await,
            InvocationOutcome::Pending
        );
        assert_eq!(
            actions(&client),
            [OperationAction::Start, OperationAction::Retry]
        );
        let wire_id = crate::engine::compute_wire_id_public("1");
        assert_eq!(
            client.pause_calls(),
            [PauseCall {
                execution_arn: "arn:test".to_owned(),
                client_token: pause_client_token("arn:test", &wire_id, 1),
                reason: "Step \"s\" failed attempt 1".to_owned(),
                updates_before: 2,
            }],
            "one pause, after START and RETRY were saved"
        );
    }

    /// The invocation does not suspend while the pause call runs, even when
    /// another operation waits on the service.
    #[tokio::test(start_paused = true)]
    async fn invocation_does_not_suspend_during_the_pause_call() {
        let client = pausing_client(Ok(()));
        client.delay_pauses(Duration::from_secs(5));
        let ctx = context(&client, Vec::new());
        let handler_ctx = ctx.clone();
        let handler = async move {
            let wait = handler_ctx.wait(Duration::from_secs(60)).name("w").spawn();
            let step = handler_ctx
                .step(|_| async { Err::<u32, BoxError>("down".into()) })
                .name("s")
                .semantics(StepSemantics::AtMostOnce)
                .retry_strategy(pause_on)
                .await;
            wait.await?;
            step
        };
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let outcome =
            crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, handler).await;
        assert_eq!(outcome, InvocationOutcome::Pending);
        assert_eq!(client.pause_calls().len(), 1);
        assert_eq!(client.pauses_answered(), 1, "the pause call finished");
    }

    /// An unnamed step names its wire ID in the reason.
    #[tokio::test]
    async fn unnamed_step_reason_names_the_wire_id() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let step = ctx
            .step(|_| async { Err::<u32, BoxError>("down".into()) })
            .retry_strategy(pause_on);
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, step).await;
        let wire_id = crate::engine::compute_wire_id_public("1");
        let reasons: Vec<String> = client.pause_calls().into_iter().map(|c| c.reason).collect();
        assert_eq!(reasons, [format!("Step \"{wire_id}\" failed attempt 1")]);
    }

    /// The submitter step of `wait_for_callback` honors `pause`. It is
    /// unnamed, so the reason names its wire ID.
    #[tokio::test]
    async fn wait_for_callback_submitter_pauses() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let callback = ctx
            .wait_for_callback::<String>(|_step_ctx, _callback_id| async {
                Err::<(), BoxError>("down".into())
            })
            .name("cb")
            .submitter_retry(pause_on);
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let outcome =
            crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, callback).await;
        assert_eq!(outcome, InvocationOutcome::Pending);
        let wire_id = crate::engine::compute_wire_id_public("1-2");
        let reasons: Vec<String> = client.pause_calls().into_iter().map(|c| c.reason).collect();
        assert_eq!(reasons, [format!("Step \"{wire_id}\" failed attempt 1")]);
    }

    /// A retry without `pause`, from `RetryDecision::retry` or the default
    /// strategy, never pauses.
    #[tokio::test]
    async fn retry_without_pause_does_not_pause() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let outcome = drive_failing_step(&ctx, |_err, _attempt| {
            RetryDecision::retry(Duration::from_secs(1)).with_pause(false)
        })
        .await;
        assert_eq!(outcome, InvocationOutcome::Pending);
        assert_eq!(
            actions(&client),
            [OperationAction::Start, OperationAction::Retry]
        );
        assert_eq!(client.pause_calls(), []);

        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let step = ctx
            .step(|_| async { Err::<u32, BoxError>("down".into()) })
            .name("s");
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, step).await;
        assert!(actions(&client).contains(&OperationAction::Retry));
        assert_eq!(client.pause_calls(), []);
    }

    /// The interrupted at-most-once path asks the strategy, records the
    /// RETRY, and ignores `pause`.
    #[tokio::test]
    async fn interrupted_attempt_ignores_pause() {
        let client = pausing_client(Ok(()));
        let ctx = context(
            &client,
            vec![tests::step_record(CheckpointStatus::Started, 0, None)],
        );
        assert_eq!(
            drive_failing_step(&ctx, pause_on).await,
            InvocationOutcome::Pending
        );
        assert_eq!(actions(&client), [OperationAction::Retry]);
        assert_eq!(client.pause_calls(), []);
    }

    /// A RETRY that the service answers without a token never resolves,
    /// so no pause is requested, and the invocation ends `PENDING`.
    #[tokio::test]
    async fn tokenless_retry_answer_requests_no_pause() {
        let client = pausing_client(Ok(()));
        client.enqueue_checkpoint_response(TestResponse::Success(Vec::new()));
        client.enqueue_checkpoint_response(TestResponse::Tokenless);
        let ctx = context(&client, Vec::new());
        assert_eq!(
            drive_failing_step(&ctx, pause_on).await,
            InvocationOutcome::Pending
        );
        assert_eq!(
            actions(&client),
            [OperationAction::Start, OperationAction::Retry]
        );
        assert_eq!(client.pause_calls(), []);
    }

    /// A step of an abandoned owner (a finished map or parallel no longer
    /// waits for it) never saves its RETRY, so it never pauses.
    #[tokio::test]
    async fn abandoned_step_does_not_pause() {
        let client = pausing_client(Ok(()));
        let root = context(&client, Vec::new());
        let item = root.new_child("1", None);
        root.admission()
            .abandon(item.owners().iter().map(String::as_str));
        let strategy: RetryStrategy = Box::new(pause_on);
        let message: BoxError = "down".into();
        let wire = crate::error::wire_error_for(&*message, STEP_FALLBACK_ERROR_TYPE);
        let wire_id = crate::engine::compute_wire_id_public("1-1");
        let failure = handle_failure(
            &item,
            None,
            &wire_id,
            Some("s"),
            STEP_SUB_TYPE,
            None,
            Some(&strategy),
            None,
            (StepError::execution_failed(message), wire),
            1,
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(1), failure)
                .await
                .is_err(),
            "the dropped RETRY never resolves"
        );
        assert_eq!(actions(&client), []);
        assert_eq!(client.pause_calls(), []);
    }

    /// A failed pause call logs a warning that names the error and the
    /// permission, and the step retries as usual.
    #[tokio::test]
    async fn failed_pause_warns_and_retries() {
        let (messages, _guard) = crate::driver::test_support::EventMessages::install();
        let client = pausing_client(Err(crate::client::ExecutionClientError::new(
            ExecutionClientErrorScope::Invocation,
            "AccessDeniedException: not allowed",
        )));
        let ctx = context(&client, Vec::new());
        assert_eq!(
            drive_failing_step(&ctx, pause_on).await,
            InvocationOutcome::Pending
        );
        assert_eq!(client.pause_calls().len(), 1);
        assert_eq!(
            actions(&client),
            [OperationAction::Start, OperationAction::Retry]
        );
        assert_eq!(
            messages.at(tracing::Level::WARN),
            [
                "Could not pause the execution after step \"s\" failed attempt 1: durable: \
                 client: AccessDeniedException: not allowed. The step retries as usual. One \
                 possible cause is that the execution role does not allow \
                 lambda:PauseDurableExecution."
            ]
        );
    }

    /// A `ResourceConflictException` warning says that the execution has
    /// closed or is already paused, with no permission hint.
    #[tokio::test]
    async fn conflict_warning_names_a_closed_or_paused_execution() {
        use crate::client::ExecutionClient as _;
        use aws_sdk_lambda::operation::pause_durable_execution::PauseDurableExecutionError as E;
        use aws_smithy_mocks::{mock, mock_client};
        let rule = mock!(aws_sdk_lambda::Client::pause_durable_execution).then_error(|| {
            E::ResourceConflictException(
                aws_sdk_lambda::types::error::ResourceConflictException::builder()
                    .message("already paused")
                    .build(),
            )
        });
        let err = crate::client::LambdaExecutionClient::new(mock_client!(aws_sdk_lambda, [&rule]))
            .pause_execution("arn:test", "tok", "why")
            .expect("the Lambda transport can pause")
            .await
            .expect_err("the pause fails");
        let warning = pause_failure_warning("s", 5, &err);
        assert!(
            warning
                .starts_with("Could not pause the execution after step \"s\" failed attempt 5: "),
            "{warning}"
        );
        assert!(warning.contains("already paused"), "{warning}");
        assert!(
            warning.ends_with(
                "The step retries as usual. The execution has closed (for example, stopped) or \
                 is already paused."
            ),
            "{warning}"
        );
        assert!(
            !warning.contains("lambda:PauseDurableExecution"),
            "{warning}"
        );
    }

    /// A transport without pause support retries as usual, with no warning.
    #[tokio::test]
    async fn client_without_pause_retries_as_usual() {
        let (messages, _guard) = crate::driver::test_support::EventMessages::install();
        let client = Arc::new(InMemoryExecutionClient::new(Vec::new()));
        let ctx = context(&client, Vec::new());
        assert_eq!(
            drive_failing_step(&ctx, pause_on).await,
            InvocationOutcome::Pending
        );
        assert_eq!(
            actions(&client),
            [OperationAction::Start, OperationAction::Retry]
        );
        assert_eq!(client.pause_calls(), []);
        assert_eq!(messages.at(tracing::Level::WARN), Vec::<String>::new());
    }

    /// What an `on_pause` hook saw: the info fields, and the number of
    /// pause calls the client had recorded when the hook ran.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct SeenPause {
        arn: String,
        step_name: Option<String>,
        step_id: String,
        attempt: u32,
        error: String,
        pauses_before: usize,
    }

    /// The list a [`recording_hook`] records into.
    type Seen = Arc<std::sync::Mutex<Vec<SeenPause>>>;

    /// A hook that records each call into the returned list, and then
    /// returns `answer`.
    fn recording_hook(
        client: &Arc<InMemoryExecutionClient>,
        answer: Result<(), &'static str>,
    ) -> (
        Seen,
        impl Fn(StepPauseInfo) -> std::future::Ready<Result<(), BoxError>> + Send + Sync + 'static,
    ) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        let client = Arc::clone(client);
        let hook = move |info: StepPauseInfo| {
            let source = std::error::Error::source(info.error())
                .map(ToString::to_string)
                .unwrap_or_default();
            sink.lock().expect("lock").push(SeenPause {
                arn: info.durable_execution_arn().to_owned(),
                step_name: info.step_name().map(str::to_owned),
                step_id: info.step_id().to_owned(),
                attempt: info.attempt(),
                error: source,
                pauses_before: client.pause_calls().len(),
            });
            std::future::ready(answer.map_err(BoxError::from))
        };
        (seen, hook)
    }

    /// Drives one invocation of a step named `s` whose body always fails,
    /// with `strategy` and the `on_pause` hook `hook`.
    async fn drive_failing_step_with_hook<R, H, HFut>(
        ctx: &DurableContext,
        strategy: R,
        hook: H,
    ) -> InvocationOutcome
    where
        R: Fn(&StepError, u32) -> RetryDecision + Send + Sync + 'static,
        H: Fn(StepPauseInfo) -> HFut + Send + Sync + 'static,
        HFut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        let step = ctx
            .step(|_| async { Err::<u32, BoxError>("down".into()) })
            .name("s")
            .semantics(StepSemantics::AtMostOnce)
            .retry_strategy(strategy)
            .on_pause(hook);
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, step).await
    }

    /// After an accepted pause, the hook runs once with the execution ARN,
    /// the step's name and ID, the failed attempt and its error, and the
    /// invocation ends `PENDING`.
    #[tokio::test]
    async fn on_pause_runs_after_an_accepted_pause() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let (seen, hook) = recording_hook(&client, Ok(()));
        assert_eq!(
            drive_failing_step_with_hook(&ctx, pause_on, hook).await,
            InvocationOutcome::Pending
        );
        assert_eq!(
            *seen.lock().expect("lock"),
            [SeenPause {
                arn: "arn:test".to_owned(),
                step_name: Some("s".to_owned()),
                step_id: crate::engine::compute_wire_id_public("1"),
                attempt: 1,
                error: "down".to_owned(),
                pauses_before: 1,
            }],
            "the hook runs once, after the pause call"
        );
        assert_eq!(
            actions(&client),
            [OperationAction::Start, OperationAction::Retry]
        );
    }

    /// The hook does not run when no pause is requested, when the strategy
    /// stops, when the pause call fails, or when the transport cannot
    /// pause.
    #[tokio::test]
    async fn on_pause_does_not_run_without_an_accepted_pause() {
        let no_pause = |_: &StepError, _: u32| RetryDecision::retry(Duration::from_secs(1));
        let stop = |_: &StepError, _: u32| RetryDecision::Stop;
        let failing = || {
            pausing_client(Err(crate::client::ExecutionClientError::new(
                ExecutionClientErrorScope::Invocation,
                "AccessDeniedException: not allowed",
            )))
        };
        let cannot_pause = || Arc::new(InMemoryExecutionClient::new(Vec::new()));

        let client = pausing_client(Ok(()));
        let (seen, hook) = recording_hook(&client, Ok(()));
        drive_failing_step_with_hook(&context(&client, Vec::new()), no_pause, hook).await;
        assert_eq!(*seen.lock().expect("lock"), [], "no pause requested");

        let client = pausing_client(Ok(()));
        let (seen, hook) = recording_hook(&client, Ok(()));
        drive_failing_step_with_hook(&context(&client, Vec::new()), stop, hook).await;
        assert_eq!(*seen.lock().expect("lock"), [], "the strategy stops");

        let client = failing();
        let (seen, hook) = recording_hook(&client, Ok(()));
        drive_failing_step_with_hook(&context(&client, Vec::new()), pause_on, hook).await;
        assert_eq!(client.pause_calls().len(), 1);
        assert_eq!(*seen.lock().expect("lock"), [], "the pause call fails");

        let client = cannot_pause();
        let (seen, hook) = recording_hook(&client, Ok(()));
        drive_failing_step_with_hook(&context(&client, Vec::new()), pause_on, hook).await;
        assert_eq!(
            *seen.lock().expect("lock"),
            [],
            "the transport cannot pause"
        );
    }

    /// A hook that returns `Err` logs a warning, and the invocation still
    /// ends `PENDING` with no further attempt.
    #[tokio::test]
    async fn on_pause_error_warns_and_stays_paused() {
        let (messages, _guard) = crate::driver::test_support::EventMessages::install();
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let (seen, hook) = recording_hook(&client, Err("queue unavailable"));
        assert_eq!(
            drive_failing_step_with_hook(&ctx, pause_on, hook).await,
            InvocationOutcome::Pending
        );
        assert_eq!(seen.lock().expect("lock").len(), 1);
        assert_eq!(
            actions(&client),
            [OperationAction::Start, OperationAction::Retry],
            "no FAIL and no further attempt"
        );
        assert_eq!(
            messages.at(tracing::Level::WARN),
            [
                "The on_pause hook of step \"s\" failed after attempt 1: queue unavailable. \
              The execution stays paused."
            ]
        );
    }

    /// The invocation does not suspend while the hook runs, even when
    /// another operation waits on the service.
    #[tokio::test(start_paused = true)]
    async fn invocation_does_not_suspend_during_on_pause() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = Arc::clone(&finished);
        let handler_ctx = ctx.clone();
        let handler = async move {
            let wait = handler_ctx.wait(Duration::from_secs(60)).name("w").spawn();
            let step = handler_ctx
                .step(|_| async { Err::<u32, BoxError>("down".into()) })
                .name("s")
                .semantics(StepSemantics::AtMostOnce)
                .retry_strategy(pause_on)
                .on_pause(move |_info| {
                    let done = Arc::clone(&done);
                    async move {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        done.store(true, std::sync::atomic::Ordering::SeqCst);
                        Ok(())
                    }
                })
                .await;
            wait.await?;
            step
        };
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let outcome =
            crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, handler).await;
        assert_eq!(outcome, InvocationOutcome::Pending);
        assert!(
            finished.load(std::sync::atomic::Ordering::SeqCst),
            "the hook finished before the invocation ended"
        );
    }

    /// A replayed paused step, whose `RETRY` is still `PENDING`, runs no
    /// body and no hook.
    #[tokio::test]
    async fn on_pause_does_not_run_on_replay() {
        let client = pausing_client(Ok(()));
        let ctx = context(
            &client,
            vec![tests::step_record(CheckpointStatus::Pending, 1, None)],
        );
        let (seen, hook) = recording_hook(&client, Ok(()));
        assert_eq!(
            drive_failing_step_with_hook(&ctx, pause_on, hook).await,
            InvocationOutcome::Pending
        );
        assert_eq!(*seen.lock().expect("lock"), []);
        assert_eq!(client.pause_calls(), []);
    }

    /// The submitter step of `wait_for_callback` runs its hook after an
    /// accepted pause, and reports the name `<name>-submitter`.
    #[tokio::test]
    async fn wait_for_callback_submitter_runs_on_pause() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let (seen, hook) = recording_hook(&client, Ok(()));
        let callback = ctx
            .wait_for_callback::<String>(|_step_ctx, _callback_id| async {
                Err::<(), BoxError>("down".into())
            })
            .name("cb")
            .submitter_retry(pause_on)
            .submitter_on_pause(hook);
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let outcome =
            crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, callback).await;
        assert_eq!(outcome, InvocationOutcome::Pending);
        assert_eq!(
            *seen.lock().expect("lock"),
            [SeenPause {
                arn: "arn:test".to_owned(),
                step_name: Some("cb-submitter".to_owned()),
                step_id: crate::engine::compute_wire_id_public("1-2"),
                attempt: 1,
                error: "down".to_owned(),
                pauses_before: 1,
            }]
        );
    }

    /// The submitter step of an explicit-ID callback runs the same pause
    /// hook, with the same step name and ID, as the native one.
    #[tokio::test]
    async fn callback_at_submitter_runs_on_pause() {
        let client = pausing_client(Ok(()));
        let ctx = context(&client, Vec::new());
        let (seen, hook) = recording_hook(&client, Ok(()));
        let id = ctx.claim_explicit_operation_id("callback", "cb");
        let callback = ctx
            .callback_at::<String, _>(id, "cb", |_step_ctx, _callback_id| async {
                Err::<(), BoxError>("down".into())
            })
            .submitter_retry(pause_on)
            .submitter_on_pause(hook);
        let signal = Arc::clone(ctx.coordinator());
        let ownership = Arc::clone(ctx.task_ownership());
        let outcome =
            crate::driver::test_support::outcome_of(ctx.clone(), ownership, signal, callback).await;
        assert_eq!(outcome, InvocationOutcome::Pending);
        assert_eq!(
            *seen.lock().expect("lock"),
            [SeenPause {
                arn: "arn:test".to_owned(),
                step_name: Some("cb-submitter".to_owned()),
                step_id: crate::engine::compute_wire_id_public("cb-2"),
                attempt: 1,
                error: "down".to_owned(),
                pauses_before: 1,
            }]
        );
    }

    /// The token is 64 lowercase hex characters, the same for the same
    /// attempt, and different across executions, steps and attempts.
    #[test]
    fn pause_client_token_is_stable_and_unique() {
        let token = pause_client_token("arn:a", "op", 5);
        assert_eq!(token.len(), 64);
        assert!(
            token
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
            "{token}"
        );
        assert_eq!(token, pause_client_token("arn:a", "op", 5));
        assert_eq!(
            token,
            crate::engine::compute_wire_id_public("pause:arn:a:op:5")
        );
        assert_ne!(token, pause_client_token("arn:b", "op", 5));
        assert_ne!(token, pause_client_token("arn:a", "op2", 5));
        assert_ne!(token, pause_client_token("arn:a", "op", 6));
    }

    /// `pause_every` pauses on multiples only, and a stop never pauses.
    #[test]
    fn pause_every_pauses_on_multiples_only() {
        let config = RetryStrategyConfig::builder()
            .max_attempts(20)
            .pause_every(5)
            .build();
        let err = StepError::execution_failed("down");
        let pauses: Vec<u32> = (1..=20)
            .filter(|&attempt| {
                matches!(
                    config.decide(&err, attempt),
                    RetryDecision::Retry { pause: true, .. }
                )
            })
            .collect();
        assert_eq!(pauses, [5, 10, 15], "attempt 20 stops");
        assert_eq!(config.decide(&err, 20), RetryDecision::Stop);
    }

    /// Without `pause_every`, and with `pause_every(0)`, no attempt pauses.
    #[test]
    fn pause_every_unset_or_zero_never_pauses() {
        let err = StepError::execution_failed("down");
        for config in [
            RetryStrategyConfig::builder().max_attempts(20).build(),
            RetryStrategyConfig::builder()
                .max_attempts(20)
                .pause_every(0)
                .build(),
            RetryStrategyConfig::default_preset(),
        ] {
            for attempt in 1..20 {
                assert!(
                    !matches!(
                        config.decide(&err, attempt),
                        RetryDecision::Retry { pause: true, .. }
                    ),
                    "{config:?} attempt {attempt}"
                );
            }
        }
    }

    /// A pausing attempt keeps the configured delay and jitter.
    #[test]
    fn pause_every_keeps_the_delay_and_jitter() {
        let err = StepError::execution_failed("down");
        let fixed = |pause_every: Option<u32>| {
            let builder = RetryStrategyConfig::builder()
                .max_attempts(20)
                .initial_delay(Duration::from_secs(10))
                .jitter(JitterStrategy::None);
            match pause_every {
                Some(n) => builder.pause_every(n),
                None => builder,
            }
            .build()
        };
        assert_eq!(
            fixed(Some(5)).decide(&err, 5),
            fixed(None).decide(&err, 5).with_pause(true)
        );

        // Full jitter on a 160 s base: the pausing attempt's delays vary
        // within [1, 160].
        let jittered = RetryStrategyConfig::builder()
            .max_attempts(20)
            .initial_delay(Duration::from_secs(10))
            .max_delay(Duration::from_secs(1000))
            .jitter(JitterStrategy::Full)
            .pause_every(5)
            .build();
        let delays: std::collections::BTreeSet<u64> = (0..50)
            .map(|_| match jittered.decide(&err, 5) {
                RetryDecision::Retry { delay, pause: true } => delay.as_secs(),
                other => unreachable!("attempt 5 retries and pauses: {other:?}"),
            })
            .collect();
        assert!(delays.len() > 1, "jittered: {delays:?}");
        assert!(delays.iter().all(|d| (1..=160).contains(d)), "{delays:?}");
    }
}
