//! Error types for durable operations.
//!
//! All error types are hand-written (no `thiserror`), `#[non_exhaustive]`,
//! and implement [`std::error::Error`]. Use the `kind()` accessor pattern
//! for matching error variants, and [`source()`](std::error::Error::source)
//! to reach the underlying cause.
//!
//! # `Display` convention
//!
//! Each layer's `Display` writes **one frame**: its own description, never
//! its source's text. Walking [`source()`](std::error::Error::source)
//! therefore never repeats text. To print the whole chain in one line, use
//! the alternate form `{:#}`, which walks the source chain from that layer
//! down. The message recorded on the wire is the message of the operation
//! failure that the error propagates, when it propagates one, and is
//! otherwise the chain's frames joined with `": "`, without the frame of a
//! [`TypedError`], whose type name the record carries as its type (see
//! [`wire_message`]).
//!
//! # Kinds classify, `source()` carries
//!
//! The `*ErrorKind` enums are pure classification: empty variants are unit
//! variants, and variants that retain structural facts (an attempt count,
//! a failed index) are newtype variants wrapping a payload struct with
//! accessors. The escaping error that caused the failure is never
//! stringified into a kind: it is carried by the error struct and
//! returned from `source()`.

use std::error::Error;
use std::fmt;

/// The boxed source type every error struct carries.
///
/// The `Send + Sync` bounds are load-bearing: all public error types are
/// `Send + Sync` (asserted at compile time below), and a bare
/// `Box<dyn Error>` would silently revoke that.
pub(crate) type Source = Box<dyn Error + Send + Sync + 'static>;

/// Maximum number of source-chain links walked when extracting wire
/// identity (the `TypedError` type name, `error_data`, `stack_trace`)
/// from an escaping error.
///
/// The walk reads the error itself and up to 10 causes, as the JS SDK
/// does: it checks the error's own data, then up to 10 causes. So a
/// payload survives the same nesting depth across SDKs.
const CHAIN_WALK_LIMIT: usize = 11;

/// Writes `frame` followed by every frame of `source`'s chain, separated
/// by `": "`.
///
/// This is the full-chain renderer: every alternate (`{:#}`) `Display`
/// implementation in this module funnels through it, and it writes every
/// frame, a [`TypedError`]'s type name included. The recorded message
/// uses [`chain_string`] instead, which omits the type names.
pub(crate) fn write_chain(
    f: &mut fmt::Formatter<'_>,
    frame: &dyn fmt::Display,
    mut source: Option<&(dyn Error + 'static)>,
) -> fmt::Result {
    write!(f, "{frame}")?;
    while let Some(s) = source {
        write!(f, ": {s}")?;
        source = s.source();
    }
    Ok(())
}

/// Flattens an error's chain into one line for a recorded message: the
/// `Display` frame of every error in the chain, in source order, joined
/// with `": "`, except the frame of each [`TypedError`].
///
/// A `TypedError`'s frame is its type name, which the record carries as
/// its `ErrorType`, so the message holds the wrapped error's text alone,
/// as JS records an error's `name` and `message` in separate fields.
/// `TypedError::with_type("PaymentError", "declined")` flattens to
/// `declined`. A `TypedError` always has a source, so the last frame of
/// a chain is never a `TypedError`'s and the result names every other
/// error.
pub(crate) fn chain_string(err: &(dyn Error + 'static)) -> String {
    let mut frames = Vec::new();
    let mut link = Some(err);
    while let Some(e) = link {
        if !e.is::<TypedError>() {
            frames.push(e.to_string());
        }
        link = e.source();
    }
    frames.join(": ")
}

/// The failure fields of a wire `ErrorObject`, as a named record.
///
/// Carries the four wire error fields: `error_type`, `error_message`,
/// `error_data`, and `stack_trace`. Reachable from a failed operation via
/// [`OperationError::wire`], and from a replayed failure's synthetic
/// source via [`ReplayedFailure::wire`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct WireError {
    error_type: Option<String>,
    error_message: Option<String>,
    error_data: Option<String>,
    stack_trace: Vec<String>,
}

impl WireError {
    /// Creates a wire error record from its type and message fields.
    pub(crate) fn new(
        error_type: Option<impl Into<String>>,
        error_message: Option<impl Into<String>>,
    ) -> Self {
        Self {
            error_type: error_type.map(Into::into),
            error_message: error_message.map(Into::into),
            error_data: None,
            stack_trace: Vec::new(),
        }
    }

    /// Sets the human-readable message.
    pub(crate) fn with_error_message(mut self, error_message: Option<impl Into<String>>) -> Self {
        self.error_message = error_message.map(Into::into);
        self
    }

    /// Sets the opaque `error_data` payload.
    pub(crate) fn with_error_data(mut self, error_data: Option<impl Into<String>>) -> Self {
        self.error_data = error_data.map(Into::into);
        self
    }

    /// Sets the stack trace frames.
    pub(crate) fn with_stack_trace(mut self, stack_trace: Vec<String>) -> Self {
        self.stack_trace = stack_trace;
        self
    }

    /// The wire `ErrorType`: the name of the error type that failed the
    /// operation, as recorded in the execution history.
    pub fn error_type(&self) -> Option<&str> {
        self.error_type.as_deref()
    }

    /// The wire `ErrorMessage`: the human-readable message.
    ///
    /// A failure that propagates another operation's failure records that
    /// operation's message. Any other failure records its error's chain,
    /// flattened into one line. Neither includes the name of a
    /// [`TypedError`], which the record carries as its type: a failure
    /// with `TypedError::with_type("PaymentError", "declined")` records the
    /// message `declined`.
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// The wire `ErrorData`: an opaque payload attached to the failure.
    ///
    /// The SDK writes this field and passes it through boundaries, and
    /// **never dispatches on it**: the wire error fields can be supplied
    /// by an external caller (via `SendDurableExecutionCallbackFailure`),
    /// so typed reconstruction from an attacker-influenced payload is
    /// decode surface the SDK refuses to have. Interpret it yourself if
    /// you know its shape. The one record the SDK decodes is its own
    /// `select_ok` `AllFailed` aggregate, whose `error_data` is
    /// SDK-authored (never pass-through) and holds the losers' recorded
    /// failure fields; combinator replay decodes it defensively and only
    /// stores and re-exposes the decoded strings, never branching on them.
    pub fn error_data(&self) -> Option<&str> {
        self.error_data.as_deref()
    }

    /// The wire `StackTrace` frames, stored and exposed verbatim.
    ///
    /// The SDK never captures frames. This field exposes the frames a
    /// recorded record already carries: an external callback failure, a
    /// remote invoke, or a replayed record. A failure the SDK records
    /// live carries frames only when an error in its source chain
    /// already carried them. A Rust [`std::backtrace::Backtrace`] cannot
    /// be reconstructed from recorded frames, so these are
    /// store-and-expose only.
    pub fn stack_trace(&self) -> &[String] {
        &self.stack_trace
    }

    /// Converts this record into the SDK `ErrorObject` wire shape
    /// (internal).
    pub(crate) fn to_error_object(&self) -> aws_sdk_lambda::types::ErrorObject {
        let mut builder = aws_sdk_lambda::types::ErrorObject::builder();
        if let Some(t) = self.error_type() {
            builder = builder.error_type(t);
        }
        if let Some(m) = self.error_message() {
            builder = builder.error_message(m);
        }
        if let Some(d) = self.error_data() {
            builder = builder.error_data(d);
        }
        for frame in self.stack_trace() {
            builder = builder.stack_trace(frame);
        }
        builder.build()
    }
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.error_type.as_deref(), self.error_message.as_deref()) {
            (Some(t), Some(m)) => write!(f, "{t}: {m}"),
            (None, Some(m)) => write!(f, "{m}"),
            (Some(t), None) => write!(f, "{t}"),
            (None, None) => write!(f, "unknown error"),
        }
    }
}

/// The synthetic source attached to an error rebuilt from a checkpointed
/// failure on replay.
///
/// On the live path an operation error's `source()` is the escaping error
/// itself; after a replay only the wire record survives, so `source()`
/// returns this type carrying the recorded `error_type` and
/// `error_message` (plus `error_data` and `stack_trace` when recorded).
/// Downcast to it to read the wire fields programmatically.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayedFailure {
    wire: WireError,
}

impl ReplayedFailure {
    /// Creates a replayed failure from the recorded wire fields.
    pub(crate) fn new(wire: WireError) -> Self {
        Self { wire }
    }

    /// Boxes a replayed failure as an error source.
    pub(crate) fn source_from(wire: WireError) -> Source {
        Box::new(Self::new(wire))
    }

    /// The recorded wire `ErrorType`.
    pub fn error_type(&self) -> Option<&str> {
        self.wire.error_type()
    }

    /// The recorded wire `ErrorMessage`.
    pub fn error_message(&self) -> Option<&str> {
        self.wire.error_message()
    }

    /// The full recorded wire failure record.
    pub fn wire(&self) -> &WireError {
        &self.wire
    }
}

impl fmt::Display for ReplayedFailure {
    /// Writes the recorded message as this frame.
    ///
    /// A recorded `error_type` is not prefixed to a recorded message: the
    /// type is data, answered by [`error_type()`](Self::error_type). When no
    /// message was recorded, the frame is the recorded type, and without
    /// either it is `unknown error`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.wire.error_message(), self.wire.error_type()) {
            (Some(m), _) => write!(f, "{m}"),
            (None, Some(t)) => write!(f, "{t}"),
            (None, None) => write!(f, "unknown error"),
        }
    }
}

impl Error for ReplayedFailure {}

/// Crate-internal error that adds one context frame on top of a cause,
/// without stringifying the cause into the frame.
#[derive(Debug)]
pub(crate) struct ContextualError {
    context: String,
    source: Source,
}

impl ContextualError {
    /// Boxes a context frame over `source` as an error source.
    pub(crate) fn source_from(context: impl Into<String>, source: impl Into<Source>) -> Source {
        Box::new(Self {
            context: context.into(),
            source: source.into(),
        })
    }
}

impl fmt::Display for ContextualError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.context, self.source())
        } else {
            write!(f, "{}", self.context)
        }
    }
}

impl Error for ContextualError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.source as &(dyn Error + 'static))
    }
}

/// An error wrapper that records its inner error's concrete type name for
/// the wire `ErrorType`.
///
/// Rust erases an error's concrete type the moment it is boxed into a
/// [`BoxError`](crate::BoxError): inside the SDK there is no runtime name
/// to recover, so an unwrapped error is recorded with the generic type
/// `"Error"`. Wrapping the error at the one place its type is still known
/// (its creation site) is the explicit alternative:
///
/// ```
/// use aws_durable_execution_sdk::{BoxError, TypedError};
///
/// #[derive(Debug)]
/// struct PaymentDeclined;
/// # impl std::fmt::Display for PaymentDeclined {
/// #     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
/// #         write!(f, "payment declined")
/// #     }
/// # }
/// # impl std::error::Error for PaymentDeclined {}
///
/// let err: BoxError = Box::new(TypedError::new(PaymentDeclined));
/// // The step that fails with `err` records ErrorType "PaymentDeclined".
/// ```
///
/// [`with_error_data`](Self::with_error_data) attaches an opaque payload,
/// recorded as the wire `ErrorData`. The SDK never parses it, and it
/// never appears in the recorded message:
///
/// ```
/// use aws_durable_execution_sdk::TypedError;
///
/// let err = TypedError::with_type("PaymentError", "declined").with_error_data(r#"{"code":42}"#);
/// assert_eq!(err.error_type(), "PaymentError");
/// assert_eq!(err.error_data(), Some(r#"{"code":42}"#));
/// ```
///
/// The wrapper is one chain layer: its `Display` frame is the recorded
/// type name, and its [`source()`](std::error::Error::source) is the
/// wrapped error itself, so the concrete error stays reachable through
/// the ordinary `source()` downcast walk, and the alternate form `{:#}`
/// reads `"TransientError: temporary failure"`.
///
/// The recorded message never includes the type name, because the record
/// carries it as its type, as JS records an error's `name` and `message`
/// apart. A failure with `TypedError::with_type("PaymentError", "declined")`
/// records the type `PaymentError` and the message `declined`. When the
/// wrapped error propagates another operation's failure, the message is
/// that failure's recorded message.
#[derive(Debug)]
#[non_exhaustive]
pub struct TypedError {
    error_type: String,
    inner: Source,
    error_data: Option<String>,
}

impl TypedError {
    /// Wraps `err`, recording its concrete type's name (without module
    /// path) as the wire `ErrorType`.
    #[must_use]
    pub fn new<E: Error + Send + Sync + 'static>(err: E) -> Self {
        Self {
            error_type: short_type_name(std::any::type_name::<E>()),
            inner: Box::new(err),
            error_data: None,
        }
    }

    /// Wraps `err` under an explicitly chosen wire `ErrorType`.
    #[must_use]
    pub fn with_type(error_type: impl Into<String>, err: impl Into<Source>) -> Self {
        Self {
            error_type: error_type.into(),
            inner: err.into(),
            error_data: None,
        }
    }

    /// Attaches an opaque payload, recorded as the wire `ErrorData`.
    ///
    /// The SDK passes the payload through unparsed. It does not appear in
    /// this error's `Display` or in the recorded `ErrorMessage`.
    #[must_use]
    pub fn with_error_data(mut self, error_data: impl Into<String>) -> Self {
        self.error_data = Some(error_data.into());
        self
    }

    /// The payload attached with [`with_error_data`](Self::with_error_data),
    /// if any.
    pub fn error_data(&self) -> Option<&str> {
        self.error_data.as_deref()
    }

    /// The wire `ErrorType` recorded for this error.
    pub fn error_type(&self) -> &str {
        &self.error_type
    }

    /// The wrapped error.
    pub fn inner(&self) -> &(dyn Error + 'static) {
        &*self.inner
    }
}

impl fmt::Display for TypedError {
    /// Writes the recorded type name as this layer's frame; the wrapped
    /// error is the next frame in the chain.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.error_type, self.source())
        } else {
            write!(f, "{}", self.error_type)
        }
    }
}

impl Error for TypedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.inner as &(dyn Error + 'static))
    }
}

/// Reduces `std::any::type_name` output to bare type names: every module
/// path segment is dropped, including inside generic arguments
/// (`a::B<c::D>` becomes `B<D>`).
fn short_type_name(full: &str) -> String {
    let mut result = String::with_capacity(full.len());
    let mut segment = String::new();
    for c in full.chars() {
        match c {
            ':' => segment.clear(),
            '<' | '>' | ',' | ' ' | '(' | ')' | '[' | ']' | '&' | ';' => {
                result.push_str(&segment);
                segment.clear();
                result.push(c);
            }
            _ => segment.push(c),
        }
    }
    result.push_str(&segment);
    result
}

/// Derives the wire failure record for an escaping error explicitly,
/// with no `Debug` scraping.
///
/// - `error_message` is the error's recorded message ([`wire_message`]):
///   the message of the first operation record its chain reaches through
///   the SDK's propagation carriers and [`TypedError`]s, else its
///   flattened source chain without the frames of [`TypedError`]s
///   ([`chain_string`]).
/// - `error_type` is taken from structured identity when the error *is*
///   one: an [`OperationError`] re-records its attached wire record's
///   type when it carries one (or a [`TypedError`]'s name from its
///   chain), falling back to its kind's registry name, so an explicitly
///   supplied user type survives re-recording across child-context and
///   map boundaries. A [`ReplayedFailure`] re-records its original type.
///   A plain user error has no recoverable type name in Rust (the
///   concrete type is erased when the caller boxes it), so it records
///   `fallback_type`.
/// - `error_data` is passed through from the first error in the source
///   chain (up to [`CHAIN_WALK_LIMIT`] links) that carries one: an
///   [`OperationError`] or [`ReplayedFailure`] whose record has data, or
///   a [`TypedError`] with [`TypedError::error_data`] set. So a payload
///   survives child-context and map boundaries. It is never synthesized
///   and never parsed.
/// - `stack_trace` is passed through from the first [`OperationError`] or
///   [`ReplayedFailure`] in the chain that carries frames. The SDK never
///   captures frames, so a chain with no recorded frames records none.
pub(crate) fn wire_error_for(err: &(dyn Error + 'static), fallback_type: &str) -> WireError {
    let error_type = if let Some(op) = err.downcast_ref::<OperationError>() {
        // An operation error's own recorded identity wins: the attached
        // wire record already names the user's type when one was
        // supplied, and a `TypedError` still in the chain names it
        // directly. Only an error with neither records its kind's
        // registry name.
        op.wire()
            .and_then(WireError::error_type)
            .map(str::to_owned)
            .or_else(|| typed_error_name(err))
            .unwrap_or_else(|| op.kind().wire_type_name().to_owned())
    } else if let Some(replayed) = err.downcast_ref::<ReplayedFailure>() {
        // Re-recording a replayed failure preserves its original type.
        replayed.error_type().unwrap_or(fallback_type).to_owned()
    } else {
        // A `TypedError` anywhere in the chain names the user's type
        // explicitly: the one non-erased source of a concrete name.
        typed_error_name(err).unwrap_or_else(|| fallback_type.to_owned())
    };
    wire_error_with_type(err, &error_type)
}

/// Walks the source chain (up to [`CHAIN_WALK_LIMIT`] links) for the first
/// [`TypedError`] and returns its recorded type name.
fn typed_error_name(err: &(dyn Error + 'static)) -> Option<String> {
    let mut link: Option<&(dyn Error + 'static)> = Some(err);
    for _ in 0..CHAIN_WALK_LIMIT {
        let e = link?;
        if let Some(typed) = e.downcast_ref::<TypedError>() {
            return Some(typed.error_type().to_owned());
        }
        link = e.source();
    }
    None
}

/// Like [`wire_error_for`], but with a caller-fixed wire `error_type`
/// (used where the type is a protocol discriminator, e.g. the combinator
/// replay markers). The message ([`wire_message`]) and the
/// `error_data`/`stack_trace` chain walk are identical.
pub(crate) fn wire_error_with_type(err: &(dyn Error + 'static), error_type: &str) -> WireError {
    let mut error_data = None;
    let mut stack_trace = Vec::new();
    let mut link: Option<&(dyn Error + 'static)> = Some(err);
    let mut walked = 0;
    while let Some(e) = link {
        if walked >= CHAIN_WALK_LIMIT {
            break;
        }
        if let Some(w) = wire_identity(e) {
            if error_data.is_none() {
                error_data = w.error_data().map(str::to_owned);
            }
            if stack_trace.is_empty() {
                stack_trace = w.stack_trace().to_vec();
            }
        } else if let Some(typed) = e.downcast_ref::<TypedError>()
            && error_data.is_none()
        {
            // A `TypedError` supplies data only; it carries no frames.
            error_data = typed.error_data().map(str::to_owned);
        }
        if error_data.is_some() && !stack_trace.is_empty() {
            break;
        }
        link = e.source();
        walked += 1;
    }

    WireError::new(Some(error_type), Some(wire_message(err)))
        .with_error_data(error_data)
        .with_stack_trace(stack_trace)
}

/// The recorded message of an escaping error.
///
/// An error that propagates another operation's failure records that
/// failure's recorded message, as JS does: the walk follows `source()`
/// through the SDK's propagation carriers ([`OperationError`] without a
/// record, the per-operation error structs, [`ChildFnError`],
/// [`ContextualError`] and [`TypedError`]) and returns the message of the
/// first record it reaches, an [`OperationError`] with a record or a
/// [`ReplayedFailure`], verbatim. It examines at most
/// [`CHAIN_WALK_LIMIT`] errors, counting `err`, and each [`TypedError`]
/// is one of them.
///
/// Every other case returns the flattened chain of `err`
/// ([`chain_string`]), which omits each [`TypedError`]'s type name: a
/// record without a message, which ends the walk, any other error on the
/// way (a serde error or a user wrapper, whose text the message keeps), a
/// carrier without a source, and a record past the limit.
pub(crate) fn wire_message(err: &(dyn Error + 'static)) -> String {
    let mut link = err;
    for _ in 0..CHAIN_WALK_LIMIT {
        if let Some(wire) = wire_identity(link) {
            return wire
                .error_message()
                .map_or_else(|| chain_string(err), str::to_owned);
        }
        if !is_propagation_carrier(link) {
            break;
        }
        match link.source() {
            Some(source) => link = source,
            None => break,
        }
    }
    chain_string(err)
}

/// Whether `err` only carries another error on its way to a record, so the
/// recorded-message walk follows its `source()`. An [`OperationError`]
/// with a record never reaches this check.
fn is_propagation_carrier(err: &(dyn Error + 'static)) -> bool {
    err.is::<OperationError>()
        || err.is::<StepError>()
        || err.is::<WaitError>()
        || err.is::<InvokeError>()
        || err.is::<CallbackError>()
        || err.is::<WaitForConditionError>()
        || err.is::<ChildContextError>()
        || err.is::<CombinatorError>()
        || err.is::<ChildFnError>()
        || err.is::<ContextualError>()
        || err.is::<TypedError>()
}

/// The error type of the fault that a retryable checkpoint failure records.
/// It ends the invocation, and the next invocation can recover. JS throws an
/// error of this class in the same case.
pub(crate) const CHECKPOINT_INVOCATION_FAILED_ERROR_TYPE: &str =
    "CheckpointUnrecoverableInvocationError";

/// The error type of the fault that a retryable serdes failure records. JS
/// throws an error of this class in the same case.
pub(crate) const SERDES_FAILED_ERROR_TYPE: &str = "SerdesFailedError";

/// The wire `ErrorType` recorded on the `FAILED` envelope when the
/// execution client fails permanently before the handler runs: a
/// non-retryable error of the bootstrap state read. It is the type JS
/// records for its `DurableExecutionClientError`.
pub(crate) const EXECUTION_CLIENT_ERROR_TYPE: &str = "DurableExecutionClientError";

/// The wire `ErrorType` recorded on the terminal `FAIL` an operation
/// persists when its result (or carried state) failed LOCAL serialization
/// before the outcome write (issue #43).
///
/// This type is the replay discriminator for the serialization
/// classification: the live path yields a `SerializationFailed`-kinded
/// error after persisting this record, and replay reconstructs the SAME
/// kind by matching this type, so a handler that branches on the kind
/// takes the same path live and replayed. It is a protocol discriminator
/// written via [`wire_error_with_type`], never derived from a user error's
/// own identity.
pub(crate) const SERIALIZATION_FAILED_ERROR_TYPE: &str = "SerializationError";

/// Builds the wire record a terminal `FAIL` carries when the operation's
/// result failed local serialization before its outcome write (issue #43).
///
/// The fixed [`SERIALIZATION_FAILED_ERROR_TYPE`] is what lets replay
/// reconstruct the serialization classification (see the constant's doc);
/// the message ([`wire_message`]) and the `error_data`/`stack_trace` chain
/// walk are the standard [`wire_error_with_type`] behavior.
pub(crate) fn serialization_failure_wire(err: &(dyn Error + 'static)) -> WireError {
    wire_error_with_type(err, SERIALIZATION_FAILED_ERROR_TYPE)
}

/// The wire `ErrorType` recorded on the terminal `FAIL` a
/// wait-for-condition operation persists when its wait strategy
/// exhausted (returned [`WaitDecision::Exhausted`]).
///
/// This type is the replay discriminator for the exhaustion
/// classification: the live path yields a
/// [`WaitForConditionErrorKind::MaxChecksExceeded`]-kinded error after
/// persisting this record, and replay reconstructs the SAME kind (with
/// the check count derived from the checkpoint record's attempt field)
/// by matching this type, so a handler that branches on the kind (or
/// reads [`MaxChecksExceeded::checks`]) takes the same path live and
/// replayed. It is a protocol discriminator written via
/// [`WireError::new`], never derived from a user error's own identity.
///
/// [`WaitDecision::Exhausted`]: crate::builders::wait_for_condition::WaitDecision::Exhausted
pub(crate) const WFC_EXHAUSTED_ERROR_TYPE: &str = "WaitForCondition.MaxChecksExceeded";

/// The wire `ErrorType` of the execution's `FAILED` record after a
/// non-retryable checkpoint failure. It is the type JS records for its
/// `CheckpointUnrecoverableExecutionError`. The SDK writes no further
/// update for any operation after the failure, so each operation's record
/// stays at the last update the service accepted.
pub(crate) const CHECKPOINT_EXECUTION_FAILED_ERROR_TYPE: &str =
    "CheckpointUnrecoverableExecutionError";

/// Builds the execution's `FAILED` record after a non-retryable
/// checkpoint failure: [`CHECKPOINT_EXECUTION_FAILED_ERROR_TYPE`] and the
/// message `[Unrecoverable Execution] Checkpoint failed: {m}`, as JS
/// writes. `{m}` is the record message of
/// [`client_error_record_message`](crate::client::client_error_record_message).
pub(crate) fn checkpoint_execution_failure_wire(
    err: &crate::client::ExecutionClientError,
) -> WireError {
    WireError::new(
        Some(CHECKPOINT_EXECUTION_FAILED_ERROR_TYPE),
        Some(format!(
            "[Unrecoverable Execution] Checkpoint failed: {}",
            crate::client::client_error_record_message(err)
        )),
    )
}

/// The message of the fault that a retryable checkpoint failure records:
/// `[Unrecoverable Invocation] Checkpoint failed: {m}`, as JS gives its
/// `CheckpointUnrecoverableInvocationError`. `{m}` is the record message
/// of [`client_error_record_message`](crate::client::client_error_record_message),
/// the text the non-retryable record of
/// [`checkpoint_execution_failure_wire`] uses.
pub(crate) fn checkpoint_invocation_failure_message(
    err: &crate::client::ExecutionClientError,
) -> String {
    format!(
        "[Unrecoverable Invocation] Checkpoint failed: {}",
        crate::client::client_error_record_message(err)
    )
}

/// Returns the wire record carried by `err`, when `err` is one of the
/// SDK's own wire-record-carrying types.
fn wire_identity<'a>(err: &'a (dyn Error + 'static)) -> Option<&'a WireError> {
    if let Some(op) = err.downcast_ref::<OperationError>() {
        return op.wire();
    }
    if let Some(replayed) = err.downcast_ref::<ReplayedFailure>() {
        return Some(replayed.wire());
    }
    None
}

/// The top-level error type returned by [`DurableFuture`](crate::DurableFuture).
///
/// Wraps a typed per-operation cause accessible via [`kind()`](Self::kind).
/// Match on the kind to determine the specific failure mode, and walk
/// [`source()`](std::error::Error::source) to reach the underlying cause:
/// on the live path that is the escaping error itself (downcastable to its
/// concrete type), and after a replay it is a [`ReplayedFailure`] carrying
/// the recorded wire fields.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{OperationError, OperationErrorKind};
///
/// fn handle_error(err: &OperationError) {
///     match err.kind() {
///         OperationErrorKind::Step(step_err) => {
///             // The step's escaping error is reachable through source().
///             if let Some(cause) = std::error::Error::source(step_err) {
///                 tracing::error!(%cause, "step failed");
///             }
///         }
///         // `{:#}` prints the full chain; `{}` prints one frame.
///         _ => tracing::error!(error = format!("{err:#}"), "operation failed"),
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct OperationError {
    kind: OperationErrorKind,
    /// Boxed so the failure context does not widen every
    /// `Result<_, OperationError>` on the happy path.
    context: Option<Box<OperationContext>>,
}

/// The failure's wire context: the operation it belongs to and the wire
/// record it produced or replayed.
#[derive(Debug, Default)]
struct OperationContext {
    operation_id: Option<String>,
    status: Option<String>,
    wire: Option<WireError>,
}

impl OperationError {
    /// Returns the specific error kind for this operation failure.
    ///
    /// # Examples
    ///
    /// ```
    /// use aws_durable_execution_sdk::{OperationError, OperationErrorKind, StepErrorKind};
    ///
    /// let err = OperationError::__test_error();
    /// if let OperationErrorKind::Step(step_err) = err.kind() {
    ///     assert!(matches!(step_err.kind(), StepErrorKind::ExecutionFailed { .. }));
    /// }
    /// ```
    pub fn kind(&self) -> &OperationErrorKind {
        &self.kind
    }

    /// The wire ID of the operation that failed, when known.
    pub fn operation_id(&self) -> Option<&str> {
        self.context.as_ref()?.operation_id.as_deref()
    }

    /// The operation's wire status (for example `FAILED` or `TIMED_OUT`),
    /// when known.
    pub fn status(&self) -> Option<&str> {
        self.context.as_ref()?.status.as_deref()
    }

    /// The wire failure record for this error, when one exists.
    ///
    /// On a replayed failure this is the record read back from the
    /// execution history; on a live failure it is the record the SDK
    /// wrote. `None` for errors that never reached the wire (for example
    /// a serialization failure before checkpointing).
    pub fn wire(&self) -> Option<&WireError> {
        self.context.as_ref()?.wire.as_ref()
    }

    /// Creates an `OperationError` from its kind (internal).
    pub(crate) fn from_kind(kind: OperationErrorKind) -> Self {
        Self {
            kind,
            context: None,
        }
    }

    /// Attaches the failing operation's wire ID and status (internal).
    pub(crate) fn with_operation(
        mut self,
        operation_id: impl Into<String>,
        status: impl Into<String>,
    ) -> Self {
        let context = self.context.get_or_insert_default();
        context.operation_id = Some(operation_id.into());
        context.status = Some(status.into());
        self
    }

    /// Attaches the wire failure record (internal).
    pub(crate) fn with_wire(mut self, wire: WireError) -> Self {
        self.context.get_or_insert_default().wire = Some(wire);
        self
    }

    /// Creates a test error (doc-hidden, for doctests only).
    #[doc(hidden)]
    #[must_use]
    pub fn __test_error() -> Self {
        Self::from_kind(OperationErrorKind::Step(StepError::new(
            StepErrorKind::ExecutionFailed,
            Some(Source::from("test")),
        )))
    }

    /// The operation family name used in this error's `Display` frame.
    fn family(&self) -> &'static str {
        match &self.kind {
            OperationErrorKind::Step(_) => "step",
            OperationErrorKind::Wait(_) => "wait",
            OperationErrorKind::Invoke(_) => "invoke",
            OperationErrorKind::Callback(_) => "callback",
            OperationErrorKind::WaitForCondition(_) => "wait_for_condition",
            OperationErrorKind::ChildContext(_) => "child_context",
            OperationErrorKind::Combinator(_) => "combinator",
            OperationErrorKind::NonDeterministicExecution(_) => "non_deterministic_execution",
            OperationErrorKind::DagInvalidTaskName(_)
            | OperationErrorKind::DagDuplicateTask(_)
            | OperationErrorKind::DagForeignDependency(_)
            | OperationErrorKind::DagCycle(_)
            | OperationErrorKind::DagRegistrationClosed(_)
            | OperationErrorKind::DagUnsupportedTriggerRule(_) => "dag",
        }
    }
}

impl fmt::Display for OperationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct Frame<'a>(&'a OperationError);
        impl fmt::Display for Frame<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "operation error: {}", self.0.family())
            }
        }
        if f.alternate() {
            write_chain(f, &Frame(self), self.source())
        } else {
            write!(f, "{}", Frame(self))
        }
    }
}

impl Error for OperationError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.kind {
            OperationErrorKind::Step(e) => Some(e),
            OperationErrorKind::Wait(e) => Some(e),
            OperationErrorKind::Invoke(e) => Some(e),
            OperationErrorKind::Callback(e) => Some(e),
            OperationErrorKind::WaitForCondition(e) => Some(e),
            OperationErrorKind::ChildContext(e) => Some(e),
            OperationErrorKind::Combinator(e) => Some(e),
            OperationErrorKind::NonDeterministicExecution(e) => Some(e),
            OperationErrorKind::DagInvalidTaskName(e)
            | OperationErrorKind::DagDuplicateTask(e)
            | OperationErrorKind::DagForeignDependency(e)
            | OperationErrorKind::DagCycle(e)
            | OperationErrorKind::DagRegistrationClosed(e)
            | OperationErrorKind::DagUnsupportedTriggerRule(e) => Some(e),
        }
    }
}

/// Classification of operation errors by operation type.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{OperationError, OperationErrorKind};
///
/// fn is_retryable(err: &OperationError) -> bool {
///     // Callback timeouts are external; everything else is treated as
///     // internal in this example.
///     matches!(err.kind(), OperationErrorKind::Callback(_))
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum OperationErrorKind {
    /// A step operation failed.
    Step(StepError),
    /// A wait operation failed.
    Wait(WaitError),
    /// An invoke operation failed.
    Invoke(InvokeError),
    /// A callback operation failed.
    Callback(CallbackError),
    /// A wait-for-condition operation failed.
    WaitForCondition(WaitForConditionError),
    /// A child context operation failed.
    ChildContext(ChildContextError),
    /// A combinator operation failed.
    Combinator(CombinatorError),
    /// The handler produced operations in a different order than the
    /// checkpointed history: the execution is non-deterministic.
    NonDeterministicExecution(NonDeterministicExecutionError),
    /// A DAG task name is invalid.
    /// Experimental: this variant may change or be removed in a future release.
    DagInvalidTaskName(DagError),
    /// A DAG contains two tasks with the same name.
    /// Experimental: this variant may change or be removed in a future release.
    DagDuplicateTask(DagError),
    /// A DAG task depends on a handle from another DAG or on a handle this
    /// DAG's registration did not create.
    /// Experimental: this variant may change or be removed in a future release.
    DagForeignDependency(DagError),
    /// The DAG's dependency graph contains a cycle.
    /// Experimental: this variant may change or be removed in a future release.
    DagCycle(DagError),
    /// A task method was called on a DAG context after registration closed.
    /// Experimental: this variant may change or be removed in a future release.
    DagRegistrationClosed(DagError),
    /// A DAG task uses a trigger rule that this SDK version does not support.
    /// Experimental: this variant may change or be removed in a future release.
    DagUnsupportedTriggerRule(DagError),
}

impl OperationErrorKind {
    /// The wire `ErrorType` name recorded for this kind when the failing
    /// error carries no more specific identity.
    pub(crate) fn wire_type_name(&self) -> &'static str {
        match self {
            Self::Step(_) => "StepError",
            Self::Wait(_) => "WaitError",
            Self::Invoke(_) => "InvokeError",
            Self::Callback(_) => "CallbackError",
            Self::WaitForCondition(_) => "WaitForConditionError",
            Self::ChildContext(_) => "ChildContextError",
            Self::Combinator(_) => "PromiseCombinatorError",
            Self::NonDeterministicExecution(_) => "NonDeterministicExecutionError",
            Self::DagInvalidTaskName(_) => "DagInvalidTaskNameError",
            Self::DagDuplicateTask(_) => "DagDuplicateTaskError",
            Self::DagForeignDependency(_) => "DagForeignDependencyError",
            Self::DagCycle(_) => "DagCycleError",
            Self::DagRegistrationClosed(_) => "DagRegistrationClosedError",
            Self::DagUnsupportedTriggerRule(_) => "DagUnsupportedTriggerRuleError",
        }
    }
}

impl fmt::Display for OperationErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Step(e) => write!(f, "step: {e}"),
            Self::Wait(e) => write!(f, "wait: {e}"),
            Self::Invoke(e) => write!(f, "invoke: {e}"),
            Self::Callback(e) => write!(f, "callback: {e}"),
            Self::WaitForCondition(e) => write!(f, "wait_for_condition: {e}"),
            Self::ChildContext(e) => write!(f, "child_context: {e}"),
            Self::Combinator(e) => write!(f, "combinator: {e}"),
            Self::NonDeterministicExecution(e) => write!(f, "non_deterministic_execution: {e}"),
            Self::DagInvalidTaskName(e) => write!(f, "dag_invalid_task_name: {e}"),
            Self::DagDuplicateTask(e) => write!(f, "dag_duplicate_task: {e}"),
            Self::DagForeignDependency(e) => write!(f, "dag_foreign_dependency: {e}"),
            Self::DagCycle(e) => write!(f, "dag_cycle: {e}"),
            Self::DagRegistrationClosed(e) => write!(f, "dag_registration_closed: {e}"),
            Self::DagUnsupportedTriggerRule(e) => write!(f, "dag_unsupported_trigger_rule: {e}"),
        }
    }
}

/// The detail of a DAG registration error.
///
/// [`OperationErrorKind`] identifies which DAG error occurred. This type
/// carries the human-readable detail. The DAG error is also an
/// [`OperationError`], so it keeps the operation ID and wire record of the
/// failed DAG container.
///
/// Experimental: this type may change or be removed in a future release.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DagError {
    message: String,
}

impl DagError {
    /// Creates a DAG error detail (internal).
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// The human-readable detail.
    ///
    /// Experimental: this method may change or be removed in a future release.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for DagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for DagError {}

/// The wire `ErrorMessage` recorded for an interrupted `AtMostOnce`
/// attempt, and the `source()` text of [`StepError::interrupted`]. It is the
/// message the JS SDK records.
pub(crate) const STEP_INTERRUPTED_MESSAGE: &str = "The step execution process was initiated but failed to reach completion due to an interruption.";

/// Error from a step operation.
///
/// Use [`kind()`](Self::kind) to determine the failure mode and
/// [`source()`](std::error::Error::source) to reach the escaping error.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{StepError, StepErrorKind};
///
/// fn describe(err: &StepError) -> String {
///     match err.kind() {
///         // The body's error, also when the retry strategy stopped. Its
///         // `source()` is that error, and `{:#}` flattens the chain.
///         StepErrorKind::ExecutionFailed { .. } => format!("body failed: {err:#}"),
///         _ => format!("{err:#}"),
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct StepError {
    kind: StepErrorKind,
    source: Option<Source>,
}

impl StepError {
    /// Returns the specific kind of step error.
    pub fn kind(&self) -> &StepErrorKind {
        &self.kind
    }

    /// Creates the error a retry strategy receives for a step body, a
    /// `wait_for_callback` submitter or a `with_retry` attempt that
    /// returned `source`.
    ///
    /// Its kind is [`StepErrorKind::ExecutionFailed`], and its
    /// [`source()`](std::error::Error::source) is `source`. A test uses it
    /// to call a retry strategy with the error the SDK passes.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use aws_durable_execution_sdk::{RetryDecision, StepError, StepErrorKind};
    ///
    /// /// Retries a body error twice, one second apart, and never retries an
    /// /// interrupted attempt.
    /// fn strategy(err: &StepError, attempt: u32) -> RetryDecision {
    ///     if matches!(err.kind(), StepErrorKind::Interrupted { .. }) || attempt >= 3 {
    ///         RetryDecision::Stop
    ///     } else {
    ///         RetryDecision::retry(Duration::from_secs(1))
    ///     }
    /// }
    ///
    /// assert_eq!(
    ///     strategy(&StepError::execution_failed("throttled"), 1),
    ///     RetryDecision::retry(Duration::from_secs(1))
    /// );
    /// assert_eq!(strategy(&StepError::execution_failed("throttled"), 3), RetryDecision::Stop);
    /// assert_eq!(strategy(&StepError::interrupted(), 1), RetryDecision::Stop);
    /// ```
    #[must_use]
    pub fn execution_failed(source: impl Into<crate::BoxError>) -> Self {
        Self::new(StepErrorKind::ExecutionFailed, Some(source.into()))
    }

    /// Creates the error a retry strategy receives for an interrupted
    /// `AtMostOnce` attempt.
    ///
    /// Its kind is [`StepErrorKind::Interrupted`], and its
    /// [`source()`](std::error::Error::source) displays the message the SDK
    /// records for an interrupted attempt: `The step execution process was
    /// initiated but failed to reach completion due to an interruption.`
    #[must_use]
    pub fn interrupted() -> Self {
        Self::new(
            StepErrorKind::Interrupted,
            Some(STEP_INTERRUPTED_MESSAGE.into()),
        )
    }

    /// Creates a `StepError` from its kind and source (internal).
    pub(crate) fn new(kind: StepErrorKind, source: Option<Source>) -> Self {
        Self { kind, source }
    }

    /// Moves the source out of this error (internal).
    pub(crate) fn into_source(self) -> Option<Source> {
        self.source
    }
}

impl fmt::Display for StepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.kind, self.source())
        } else {
            write!(f, "{}", self.kind)
        }
    }
}

impl Error for StepError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|s| s as &(dyn Error + 'static))
    }
}

/// Specific kinds of step failures.
///
/// Kinds classify; the escaping error is carried by [`StepError`] and
/// returned from its [`source()`](std::error::Error::source).
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::StepErrorKind;
///
/// fn body_failed(kind: &StepErrorKind) -> bool {
///     // Unit kind variants are `#[non_exhaustive]`: match them with
///     // `{ .. }` so a future field cannot break the pattern.
///     matches!(kind, StepErrorKind::ExecutionFailed { .. })
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum StepErrorKind {
    /// The step body returned an error. A retry strategy receives this kind
    /// for the body's error, and the step returns it once the strategy
    /// stops. The error's `source()` is the body's error.
    #[non_exhaustive]
    ExecutionFailed,
    /// A serialization or deserialization error occurred.
    #[non_exhaustive]
    SerializationFailed,
    /// An `AtMostOnce` attempt started but recorded no outcome.
    ///
    /// The SDK did not run the body again. It recorded the attempt as a
    /// failure with error type `StepInterruptedError` and asked the retry
    /// strategy whether to schedule another attempt.
    #[non_exhaustive]
    Interrupted,
}

impl fmt::Display for StepErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExecutionFailed => write!(f, "execution failed"),
            Self::SerializationFailed => write!(f, "serialization failed"),
            Self::Interrupted => write!(f, "step interrupted"),
        }
    }
}

/// Error from a wait operation.
///
/// Use [`kind()`](Self::kind) to determine the failure mode.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{WaitError, WaitErrorKind};
///
/// fn describe(err: &WaitError) -> String {
///     match err.kind() {
///         WaitErrorKind::UnexpectedStatus(details) => {
///             format!("cannot resume from status {}", details.status())
///         }
///         _ => format!("{err:#}"),
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct WaitError {
    kind: WaitErrorKind,
    source: Option<Source>,
}

impl WaitError {
    /// Returns the specific kind of wait error.
    pub fn kind(&self) -> &WaitErrorKind {
        &self.kind
    }

    /// Creates a `WaitError` from its kind and source (internal).
    pub(crate) fn new(kind: WaitErrorKind, source: Option<Source>) -> Self {
        Self { kind, source }
    }
}

impl fmt::Display for WaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.kind, self.source())
        } else {
            write!(f, "{}", self.kind)
        }
    }
}

impl Error for WaitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|s| s as &(dyn Error + 'static))
    }
}

/// Specific kinds of wait failures.
///
/// A checkpoint write failure is deliberately NOT a kind here: a failed
/// wait START write unwinds the handler through the unrecoverable path
/// (issue #43), so user code never observes it as a `WaitError`.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::WaitErrorKind;
///
/// fn is_unexpected_status(kind: &WaitErrorKind) -> bool {
///     matches!(kind, WaitErrorKind::UnexpectedStatus(_))
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum WaitErrorKind {
    /// The wait's checkpointed record carries a status the SDK cannot
    /// resume from.
    UnexpectedStatus(UnexpectedStatus),
}

impl fmt::Display for WaitErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedStatus(details) => write!(f, "{details}"),
        }
    }
}

/// Details of a [`WaitErrorKind::UnexpectedStatus`] failure.
#[derive(Debug)]
#[non_exhaustive]
pub struct UnexpectedStatus {
    status: String,
}

impl UnexpectedStatus {
    /// Creates the payload (internal).
    pub(crate) fn new(status: impl Into<String>) -> Self {
        Self {
            status: status.into(),
        }
    }

    /// The unexpected status found in the checkpoint log.
    pub fn status(&self) -> &str {
        &self.status
    }
}

impl fmt::Display for UnexpectedStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unexpected checkpointed status: {}", self.status)
    }
}

/// Error from an invoke operation.
///
/// # Examples
///
/// ```
/// use std::error::Error as _;
///
/// use aws_durable_execution_sdk::{InvokeError, InvokeErrorKind, ReplayedFailure};
///
/// fn remote_error_type(err: &InvokeError) -> Option<&str> {
///     match err.kind() {
///         InvokeErrorKind::FunctionFailed { .. } => err
///             .source()?
///             .downcast_ref::<ReplayedFailure>()?
///             .error_type(),
///         _ => None,
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct InvokeError {
    kind: InvokeErrorKind,
    source: Option<Source>,
}

impl InvokeError {
    /// Returns the specific kind of invoke error.
    pub fn kind(&self) -> &InvokeErrorKind {
        &self.kind
    }

    /// Creates an `InvokeError` from its kind and source (internal).
    pub(crate) fn new(kind: InvokeErrorKind, source: Option<Source>) -> Self {
        Self { kind, source }
    }
}

impl fmt::Display for InvokeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.kind, self.source())
        } else {
            write!(f, "{}", self.kind)
        }
    }
}

impl Error for InvokeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|s| s as &(dyn Error + 'static))
    }
}

/// Specific kinds of invoke failures.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::InvokeErrorKind;
///
/// fn failed_in_function(kind: &InvokeErrorKind) -> bool {
///     // Unit kind variants are `#[non_exhaustive]`: match them with
///     // `{ .. }` so a future field cannot break the pattern.
///     matches!(kind, InvokeErrorKind::FunctionFailed { .. })
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum InvokeErrorKind {
    /// The invoke's record ended `FAILED`, `TIMED_OUT`, `STOPPED` or
    /// `CANCELLED`.
    ///
    /// The error's [`wire()`](crate::OperationError::wire) and its
    /// [`ReplayedFailure`] source carry the record's error type, message,
    /// data and stack trace. A record without a message, or with an empty
    /// one, gives the message `Invoke failed`.
    #[non_exhaustive]
    FunctionFailed,
    /// A serialization or deserialization error occurred.
    #[non_exhaustive]
    SerializationFailed,
}

impl fmt::Display for InvokeErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FunctionFailed => write!(f, "function failed"),
            Self::SerializationFailed => write!(f, "serialization failed"),
        }
    }
}

/// Error from a callback operation.
///
/// Follows the graded external/internal split: external errors are
/// caused by the caller's system (timeout, invalid data), and internal
/// errors are SDK or service failures. For an
/// [`ExternalFailure`](CallbackErrorKind::ExternalFailure), the wire
/// record is reachable through the error's
/// [`source()`](std::error::Error::source) (a [`ReplayedFailure`]) and
/// through [`OperationError::wire`]. From `create_callback`, it keeps
/// the callback record's error type, error data and stack trace. From
/// `wait_for_callback`, it has the type `Callback.ExternalFailure` and
/// keeps the callback record's error data. Both keep a nonempty message
/// and otherwise use `Callback failed`.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{CallbackError, CallbackErrorKind};
///
/// fn describe(err: &CallbackError) -> String {
///     match err.kind() {
///         CallbackErrorKind::TimedOut { .. } => "timed out".to_owned(),
///         // The failure record travels on `source()`. Its type is the
///         // external caller's from `create_callback`, and
///         // `Callback.ExternalFailure` from `wait_for_callback`.
///         CallbackErrorKind::ExternalFailure { .. } => format!("{err:#}"),
///         _ => format!("{err:#}"),
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct CallbackError {
    kind: CallbackErrorKind,
    source: Option<Source>,
}

impl CallbackError {
    /// Returns the specific kind of callback error.
    pub fn kind(&self) -> &CallbackErrorKind {
        &self.kind
    }

    /// Creates a `CallbackError` from its kind and source (internal).
    pub(crate) fn new(kind: CallbackErrorKind, source: Option<Source>) -> Self {
        Self { kind, source }
    }
}

impl fmt::Display for CallbackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.kind, self.source())
        } else {
            write!(f, "{}", self.kind)
        }
    }
}

impl Error for CallbackError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|s| s as &(dyn Error + 'static))
    }
}

/// Specific kinds of callback failures.
///
/// The external/internal split separates user-attributable errors
/// (timeout, invalid payload) from SDK/service failures.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::CallbackErrorKind;
///
/// fn is_external(kind: &CallbackErrorKind) -> bool {
///     matches!(
///         kind,
///         CallbackErrorKind::TimedOut { .. }
///             | CallbackErrorKind::HeartbeatTimedOut { .. }
///             | CallbackErrorKind::ExternalFailure { .. }
///             | CallbackErrorKind::SubmitterFailed { .. }
///     )
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum CallbackErrorKind {
    /// The callback timed out waiting for completion.
    ///
    /// The enclosing error's [`OperationError::wire`] record keeps the
    /// callback record's message and error data. An absent or empty message
    /// becomes `Callback timed out`. From `wait_for_callback`, the wire
    /// record has type `Callback.Timeout`.
    #[non_exhaustive]
    TimedOut,
    /// The callback heartbeat timed out (no keep-alive received in time).
    ///
    /// The service records a heartbeat timeout as a `TIMED_OUT` callback
    /// with the error type `Callback.Heartbeat`. Both `create_callback`
    /// and `wait_for_callback` report it with this kind. The enclosing
    /// error's [`OperationError::wire`] record keeps the callback record's
    /// message and error data. An absent or empty message becomes
    /// `Callback timed out`. From `wait_for_callback`, the wire record has
    /// type `Callback.Heartbeat`.
    #[non_exhaustive]
    HeartbeatTimedOut,
    /// The callback record is `FAILED`, `CANCELLED` or `STOPPED`, whatever
    /// its error type: an external system failed the callback, or the
    /// service cancelled or stopped it.
    ///
    /// The failure fields travel as wire data. Read them from the error's
    /// [`source()`](std::error::Error::source) (a [`ReplayedFailure`]) or
    /// from [`OperationError::wire`]. From `create_callback`, the wire
    /// record keeps the callback record's error type, error data and stack
    /// trace. It keeps a nonempty message and otherwise uses
    /// `Callback failed`. From `wait_for_callback`, the wire record has the
    /// type `Callback.ExternalFailure`. It keeps the callback record's error
    /// data and the same normalized message. The callback operation's
    /// stored record keeps the external type and original message field.
    #[non_exhaustive]
    ExternalFailure,
    /// The callback payload could not be deserialized.
    ///
    /// This is a payload decode failure that the serdes did not mark with
    /// [`RetryableSerdesError`](crate::serdes::RetryableSerdesError); a
    /// marked failure ends the invocation instead. From `create_callback`,
    /// `create_callback(..).await` succeeds, and
    /// [`Callback::result`](crate::builders::callback::Callback::result) or
    /// [`Callback::spawn_result`](crate::builders::callback::Callback::spawn_result) returns
    /// this permanent error, live and on replay. From
    /// `wait_for_callback`, the outer operation's record has already
    /// succeeded with the raw payload, and this error is the decode of that
    /// payload with the operation's serdes. So every invocation that reads
    /// the record fails the same way.
    #[non_exhaustive]
    DeserializationFailed,
    /// An internal SDK or service error occurred.
    #[non_exhaustive]
    Internal,
    /// The `wait_for_callback` submitter failed and its retry strategy stopped.
    ///
    /// Live, `source()` is the submitter step's `OperationError`. On replay,
    /// `source()` is a `ReplayedFailure` holding the recorded outer failure.
    #[non_exhaustive]
    SubmitterFailed,
}

impl fmt::Display for CallbackErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimedOut => write!(f, "callback timed out"),
            Self::HeartbeatTimedOut => write!(f, "callback heartbeat timed out"),
            Self::ExternalFailure => write!(f, "external failure"),
            Self::DeserializationFailed => write!(f, "deserialization failed"),
            Self::Internal => write!(f, "internal error"),
            Self::SubmitterFailed => write!(f, "submitter failed"),
        }
    }
}

/// Error from a wait-for-condition operation.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{WaitForConditionError, WaitForConditionErrorKind};
///
/// fn checks_used(err: &WaitForConditionError) -> Option<u32> {
///     match err.kind() {
///         WaitForConditionErrorKind::MaxChecksExceeded(details) => Some(details.checks()),
///         _ => None,
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct WaitForConditionError {
    kind: WaitForConditionErrorKind,
    source: Option<Source>,
}

impl WaitForConditionError {
    /// Returns the specific kind of wait-for-condition error.
    pub fn kind(&self) -> &WaitForConditionErrorKind {
        &self.kind
    }

    /// Creates a `WaitForConditionError` from its kind and source (internal).
    pub(crate) fn new(kind: WaitForConditionErrorKind, source: Option<Source>) -> Self {
        Self { kind, source }
    }
}

impl fmt::Display for WaitForConditionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.kind, self.source())
        } else {
            write!(f, "{}", self.kind)
        }
    }
}

impl Error for WaitForConditionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|s| s as &(dyn Error + 'static))
    }
}

/// Specific kinds of wait-for-condition failures.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::WaitForConditionErrorKind;
///
/// fn check_function_failed(kind: &WaitForConditionErrorKind) -> bool {
///     matches!(kind, WaitForConditionErrorKind::CheckFailed { .. })
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum WaitForConditionErrorKind {
    /// The check function returned an error.
    #[non_exhaustive]
    CheckFailed,
    /// The maximum number of checks was exceeded.
    MaxChecksExceeded(MaxChecksExceeded),
    /// A serialization error occurred on the state.
    #[non_exhaustive]
    SerializationFailed,
}

impl fmt::Display for WaitForConditionErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CheckFailed => write!(f, "check failed"),
            Self::MaxChecksExceeded(details) => write!(f, "{details}"),
            Self::SerializationFailed => write!(f, "serialization failed"),
        }
    }
}

/// Details of a [`WaitForConditionErrorKind::MaxChecksExceeded`] failure.
#[derive(Debug)]
#[non_exhaustive]
pub struct MaxChecksExceeded {
    checks: u32,
}

impl MaxChecksExceeded {
    /// Creates the payload (internal).
    pub(crate) fn new(checks: u32) -> Self {
        Self { checks }
    }

    /// The number of checks performed.
    pub fn checks(&self) -> u32 {
        self.checks
    }
}

impl fmt::Display for MaxChecksExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "max checks exceeded: {}", self.checks)
    }
}

/// Error from a child context (sub-orchestration) operation.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{ChildContextError, ChildContextErrorKind};
///
/// fn child_body_failed(err: &ChildContextError) -> bool {
///     matches!(err.kind(), ChildContextErrorKind::ChildFailed { .. })
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct ChildContextError {
    kind: ChildContextErrorKind,
    source: Option<Source>,
}

impl ChildContextError {
    /// Returns the specific kind of child context error.
    pub fn kind(&self) -> &ChildContextErrorKind {
        &self.kind
    }

    /// Creates a `ChildContextError` from its kind and source (internal).
    pub(crate) fn new(kind: ChildContextErrorKind, source: Option<Source>) -> Self {
        Self { kind, source }
    }
}

impl fmt::Display for ChildContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.kind, self.source())
        } else {
            write!(f, "{}", self.kind)
        }
    }
}

impl Error for ChildContextError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|s| s as &(dyn Error + 'static))
    }
}

/// Specific kinds of child context failures.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::ChildContextErrorKind;
///
/// fn is_internal(kind: &ChildContextErrorKind) -> bool {
///     matches!(kind, ChildContextErrorKind::Internal { .. })
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum ChildContextErrorKind {
    /// The child function returned an error.
    #[non_exhaustive]
    ChildFailed,
    /// An internal error occurred setting up the child context.
    #[non_exhaustive]
    Internal,
    /// A map or parallel completion predicate completed the batch as failed
    /// (`CUSTOM_COMPLETION_FAILED`), and no item failed.
    #[non_exhaustive]
    BatchCompletionFailed,
    /// A [`BranchHandle`](crate::BranchHandle) has no result: the
    /// `parallel_mixed` operation that owns its branch has not returned, the
    /// branch never started, or the batch completed while the branch still
    /// ran.
    #[non_exhaustive]
    NotCompleted,
}

impl fmt::Display for ChildContextErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChildFailed => write!(f, "child failed"),
            Self::Internal => write!(f, "internal error"),
            Self::BatchCompletionFailed => write!(f, "batch completed as failed"),
            Self::NotCompleted => write!(f, "branch has no result"),
        }
    }
}

/// Error from a combinator operation (`try_join_all`, `join_all`,
/// `select_ok`, `race`).
///
/// The combinator preserves the losing futures' errors as errors:
/// [`source()`](std::error::Error::source) returns the first loser, and
/// [`failures()`](Self::failures) returns every loser (in input order for
/// [`CombinatorErrorKind::AllFailed`]).
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{CombinatorError, CombinatorErrorKind};
///
/// fn report(err: &CombinatorError) {
///     if let CombinatorErrorKind::AllFailed { .. } = err.kind() {
///         for loser in err.failures() {
///             tracing::error!(error = format!("{loser}"), "branch failed");
///         }
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct CombinatorError {
    kind: CombinatorErrorKind,
    failures: Vec<Source>,
}

impl CombinatorError {
    /// Creates a `CombinatorError` from a kind and its losing errors
    /// (internal).
    pub(crate) fn new(kind: CombinatorErrorKind, failures: Vec<Source>) -> Self {
        Self { kind, failures }
    }

    /// Returns the specific kind of combinator error.
    pub fn kind(&self) -> &CombinatorErrorKind {
        &self.kind
    }

    /// The underlying failures, preserved as errors.
    ///
    /// For [`CombinatorErrorKind::JoinFailed`] and
    /// [`CombinatorErrorKind::FirstSettledFailed`] this holds the single
    /// losing error; for [`CombinatorErrorKind::AllFailed`] it holds every
    /// loser in input order. After a replay, each entry is a
    /// [`ReplayedFailure`] rebuilt from the recorded wire fields.
    pub fn failures(&self) -> &[Box<dyn Error + Send + Sync + 'static>] {
        &self.failures
    }
}

impl fmt::Display for CombinatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &self.kind, self.source())
        } else {
            write!(f, "{}", self.kind)
        }
    }
}

impl Error for CombinatorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.failures
            .first()
            .map(|s| &**s as &(dyn Error + 'static))
    }
}

/// Specific kinds of combinator failures.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::CombinatorErrorKind;
///
/// fn first_failed_index(kind: &CombinatorErrorKind) -> Option<usize> {
///     match kind {
///         CombinatorErrorKind::JoinFailed(details) => Some(details.failed_index()),
///         _ => None,
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum CombinatorErrorKind {
    /// One or more futures in `try_join_all` failed.
    JoinFailed(JoinFailed),
    /// All futures in `select_ok` failed.
    ///
    /// Every loser's error is reachable through
    /// [`CombinatorError::failures`].
    #[non_exhaustive]
    AllFailed,
    /// The first settled future in `race` was a failure.
    ///
    /// `race` propagates the first outcome to settle, success or failure.
    /// When that outcome is a failure, the losing future's error is
    /// carried as the error's source.
    #[non_exhaustive]
    FirstSettledFailed,
    /// The combinator was called with no futures.
    ///
    /// Returned by `race` and `select_ok`, which cannot produce a winner
    /// from an empty input. `try_join_all` and `join_all` instead resolve
    /// successfully to an empty collection.
    #[non_exhaustive]
    EmptyInput,
    /// An internal error occurred.
    #[non_exhaustive]
    Internal,
}

impl fmt::Display for CombinatorErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::JoinFailed(details) => write!(f, "{details}"),
            Self::AllFailed => write!(f, "all futures failed"),
            Self::FirstSettledFailed => write!(f, "first settled future failed"),
            Self::EmptyInput => write!(f, "combinator called with no futures"),
            Self::Internal => write!(f, "internal error"),
        }
    }
}

/// Details of a [`CombinatorErrorKind::JoinFailed`] failure.
#[derive(Debug)]
#[non_exhaustive]
pub struct JoinFailed {
    failed_index: usize,
}

impl JoinFailed {
    /// Creates the payload (internal).
    pub(crate) fn new(failed_index: usize) -> Self {
        Self { failed_index }
    }

    /// The index of the first failed future in the combinator's input.
    pub fn failed_index(&self) -> usize {
        self.failed_index
    }
}

impl fmt::Display for JoinFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "join failed at index {}", self.failed_index)
    }
}

/// Error raised when replay cannot faithfully reproduce the checkpointed
/// history: the claimed operation does not match the record at its slot
/// (the handler produced operations in a different order between
/// invocations), or the record carries a status this SDK version cannot
/// interpret.
///
/// This is a fatal, non-recoverable error: the execution must be failed and
/// cannot be retried without resetting the checkpoint log.
///
/// There is no foreign cause to carry (the report *is* the
/// error), so this type has no source; its structural facts live behind
/// the kind payload's accessors (see [`OperationMismatch`] and
/// [`UnrecognizedStatus`]).
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::{
///     NonDeterministicExecutionError, NonDeterministicExecutionErrorKind,
/// };
///
/// fn report(err: &NonDeterministicExecutionError) {
///     match err.kind() {
///         NonDeterministicExecutionErrorKind::OperationMismatch(details) => {
///             tracing::error!(
///                 wire_id = details.wire_id(),
///                 expected = details.expected(),
///                 actual = details.actual(),
///                 "non-deterministic replay detected"
///             );
///         }
///         // The enum is `#[non_exhaustive]`: new mismatch kinds may be
///         // added without a major version bump.
///         _ => tracing::error!("non-deterministic replay detected"),
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct NonDeterministicExecutionError {
    kind: NonDeterministicExecutionErrorKind,
}

impl NonDeterministicExecutionError {
    /// Returns the specific kind of non-determinism error.
    pub fn kind(&self) -> &NonDeterministicExecutionErrorKind {
        &self.kind
    }

    /// Creates a `NonDeterministicExecutionError` from its kind (internal).
    pub(crate) fn from_kind(kind: NonDeterministicExecutionErrorKind) -> Self {
        Self { kind }
    }
}

impl fmt::Display for NonDeterministicExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind)
    }
}

impl Error for NonDeterministicExecutionError {}

/// Specific kinds of non-deterministic execution failures.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::NonDeterministicExecutionErrorKind;
///
/// fn mismatch_slot(kind: &NonDeterministicExecutionErrorKind) -> Option<&str> {
///     match kind {
///         NonDeterministicExecutionErrorKind::OperationMismatch(details) => {
///             Some(details.wire_id())
///         }
///         _ => None,
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum NonDeterministicExecutionErrorKind {
    /// The claimed operation's identity (type, sub-type, or name) does not
    /// match the checkpointed record at the same positional slot.
    OperationMismatch(OperationMismatch),
    /// The operation's checkpoint record carries a status the SDK does not
    /// recognize, so the recorded outcome cannot be interpreted.
    ///
    /// Guessing is unsafe in both directions: treating a possibly-terminal
    /// operation as re-runnable can repeat completed work, and fabricating a
    /// terminal outcome can return a result the service never recorded. The
    /// execution fails and names the raw status.
    UnrecognizedStatus(UnrecognizedStatus),
}

impl fmt::Display for NonDeterministicExecutionErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OperationMismatch(details) => write!(f, "{details}"),
            Self::UnrecognizedStatus(details) => write!(f, "{details}"),
        }
    }
}

/// Details of a [`NonDeterministicExecutionErrorKind::OperationMismatch`]
/// failure.
#[derive(Debug)]
#[non_exhaustive]
pub struct OperationMismatch {
    wire_id: String,
    expected: String,
    actual: String,
}

impl OperationMismatch {
    /// Creates the payload (internal).
    pub(crate) fn new(
        wire_id: impl Into<String>,
        expected: impl Into<String>,
        actual: impl Into<String>,
    ) -> Self {
        Self {
            wire_id: wire_id.into(),
            expected: expected.into(),
            actual: actual.into(),
        }
    }

    /// The wire ID (SHA-256 hex) of the positional slot that mismatched.
    pub fn wire_id(&self) -> &str {
        &self.wire_id
    }

    /// Human-readable description of what the checkpoint log expected.
    pub fn expected(&self) -> &str {
        &self.expected
    }

    /// Human-readable description of what the handler claimed.
    pub fn actual(&self) -> &str {
        &self.actual
    }
}

impl fmt::Display for OperationMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "operation at wire id {} does not match checkpoint: \
             expected {}, got {}",
            self.wire_id, self.expected, self.actual
        )
    }
}

/// Details of a [`NonDeterministicExecutionErrorKind::UnrecognizedStatus`]
/// failure.
#[derive(Debug)]
#[non_exhaustive]
pub struct UnrecognizedStatus {
    wire_id: String,
    status: String,
}

impl UnrecognizedStatus {
    /// Creates the payload (internal).
    pub(crate) fn new(wire_id: impl Into<String>, status: impl Into<String>) -> Self {
        Self {
            wire_id: wire_id.into(),
            status: status.into(),
        }
    }

    /// The wire ID (SHA-256 hex) of the operation whose record carries the
    /// unrecognized status.
    pub fn wire_id(&self) -> &str {
        &self.wire_id
    }

    /// The raw status value the service reported, verbatim.
    pub fn status(&self) -> &str {
        &self.status
    }
}

impl fmt::Display for UnrecognizedStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "operation at wire id {} has unrecognized status {:?}: \
             the SDK cannot interpret the recorded outcome",
            self.wire_id, self.status
        )
    }
}

/// Crate-internal error carrier for `run_in_child_context`, `parallel`, and
/// `map` closure bodies.
///
/// Public closure boundaries take [`crate::BoxError`]; the SDK converts a
/// `BoxError` into this type at the boundary and grades it into
/// [`ChildContextErrorKind::ChildFailed`] when a child body fails. It
/// carries the escaping error as its source rather than flattening it, so
/// the child-boundary pass-through guarantee (`error_data`, downcastable
/// cause) holds. It is not part of the public API.
#[derive(Debug)]
pub(crate) struct ChildFnError {
    source: Source,
}

impl ChildFnError {
    /// Creates a new `ChildFnError` carrying the given source.
    #[must_use]
    pub(crate) fn new(source: impl Into<Source>) -> Self {
        Self {
            source: source.into(),
        }
    }

    /// Moves the carried error out (internal).
    pub(crate) fn into_source(self) -> Source {
        self.source
    }

    /// The wire record a failed child, map item or branch writes: derived
    /// from the error the body returned, with fallback type `"Error"`.
    ///
    /// The record is derived from the body error, not from this carrier.
    /// The carrier is an internal Rust type. Deriving from it would record
    /// its name as the type and prefix its own text to the message. So the
    /// record follows [`wire_error_for`]'s rule applied to the body error:
    /// a body that propagates an operation failure records that failure's
    /// recorded message ([`wire_message`]).
    pub(crate) fn failure_wire(&self) -> WireError {
        wire_error_for(&*self.source, "Error")
    }
}

impl fmt::Display for ChildFnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write_chain(f, &"child function error", self.source())
        } else {
            write!(f, "child function error")
        }
    }
}

impl Error for ChildFnError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.source as &(dyn Error + 'static))
    }
}

impl From<OperationError> for ChildFnError {
    fn from(err: OperationError) -> Self {
        Self {
            source: Box::new(err),
        }
    }
}

impl From<crate::BoxError> for ChildFnError {
    /// Converts a user-facing [`crate::BoxError`] into the internal
    /// carrier, preserving the error itself as the source.
    fn from(err: crate::BoxError) -> Self {
        Self { source: err }
    }
}

// Static assertions: all public error types must be Send + Sync + 'static.
// These compile-time checks prevent accidental regressions: the `source`
// fields' `Send + Sync` bounds are what keep them true. The helper is
// genuinely called during const evaluation, so no dead-code override is
// needed (and `#[expect(dead_code)]` here diverges across toolchains).
const _: () = {
    const fn assert_send_sync_static<T: Send + Sync + 'static>() {}
    assert_send_sync_static::<OperationError>();
    assert_send_sync_static::<OperationErrorKind>();
    assert_send_sync_static::<StepError>();
    assert_send_sync_static::<StepErrorKind>();
    assert_send_sync_static::<WaitError>();
    assert_send_sync_static::<WaitErrorKind>();
    assert_send_sync_static::<UnexpectedStatus>();
    assert_send_sync_static::<InvokeError>();
    assert_send_sync_static::<InvokeErrorKind>();
    assert_send_sync_static::<CallbackError>();
    assert_send_sync_static::<CallbackErrorKind>();
    assert_send_sync_static::<WaitForConditionError>();
    assert_send_sync_static::<WaitForConditionErrorKind>();
    assert_send_sync_static::<MaxChecksExceeded>();
    assert_send_sync_static::<ChildContextError>();
    assert_send_sync_static::<ChildContextErrorKind>();
    assert_send_sync_static::<CombinatorError>();
    assert_send_sync_static::<CombinatorErrorKind>();
    assert_send_sync_static::<JoinFailed>();
    assert_send_sync_static::<NonDeterministicExecutionError>();
    assert_send_sync_static::<NonDeterministicExecutionErrorKind>();
    assert_send_sync_static::<DagError>();
    assert_send_sync_static::<OperationMismatch>();
    assert_send_sync_static::<WireError>();
    assert_send_sync_static::<TypedError>();
    assert_send_sync_static::<ReplayedFailure>();
    assert_send_sync_static::<ContextualError>();
    assert_send_sync_static::<ChildFnError>();
    assert_send_sync_static::<crate::serdes::FileSystemSerdesError>();
};

/// A failed step's error as an operation returns it: a
/// `Step(ExecutionFailed)` [`OperationError`] carrying `wire` as its record,
/// whose source is a [`ReplayedFailure`] of the same record (test helper).
#[cfg(test)]
pub(crate) fn recorded_step_error(wire: WireError) -> OperationError {
    OperationError::from_kind(OperationErrorKind::Step(StepError::new(
        StepErrorKind::ExecutionFailed,
        Some(ReplayedFailure::source_from(wire.clone())),
    )))
    .with_wire(wire)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The retryable checkpoint failure's message is JS's: the prefix
    /// `[Unrecoverable Invocation] Checkpoint failed: ` and the error's
    /// record message.
    #[test]
    fn checkpoint_invocation_failure_message_is_js_form() {
        let err = crate::client::ExecutionClientError::new(
            crate::client::ExecutionClientErrorScope::Invocation,
            "throttled",
        );
        assert_eq!(
            checkpoint_invocation_failure_message(&err),
            "[Unrecoverable Invocation] Checkpoint failed: throttled"
        );
    }
    /// A concrete user error type for downcast tests.
    #[derive(Debug)]
    struct UserBoom {
        detail: &'static str,
    }
    impl fmt::Display for UserBoom {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "user boom: {}", self.detail)
        }
    }
    impl Error for UserBoom {}

    fn step_error_with_user_source() -> OperationError {
        OperationError::from_kind(OperationErrorKind::Step(StepError::new(
            StepErrorKind::ExecutionFailed,
            Some(Box::new(UserBoom { detail: "flaky" })),
        )))
    }

    /// Walks the full `source()` chain and returns each layer's display.
    fn causal_chain(err: &dyn Error) -> Vec<String> {
        let mut chain = vec![err.to_string()];
        let mut current: &dyn Error = err;
        while let Some(next) = current.source() {
            chain.push(next.to_string());
            current = next;
        }
        chain
    }

    // Acceptance: live-path downcast

    #[test]
    fn live_failure_exposes_concrete_error_type_through_source_downcast() {
        let err = step_error_with_user_source();
        // Walk the chain until the caller's concrete type is found.
        let mut current: Option<&(dyn Error + 'static)> = err.source();
        let mut found = None;
        while let Some(e) = current {
            if let Some(user) = e.downcast_ref::<UserBoom>() {
                found = Some(user);
                break;
            }
            current = e.source();
        }
        let user = found.expect("caller's concrete error must be reachable via source()");
        assert_eq!(user.detail, "flaky");
    }

    // Acceptance: Display frames, alternate chain, no repeats

    #[test]
    fn display_writes_one_frame_and_alternate_walks_chain() {
        let err = step_error_with_user_source();

        // `{}` yields one frame, no cause text.
        let plain = format!("{err}");
        assert_eq!(plain, "operation error: step");

        // `{:#}` yields the chain.
        let alternate = format!("{err:#}");
        assert_eq!(
            alternate,
            "operation error: step: execution failed: user boom: flaky"
        );
    }

    #[test]
    fn walking_source_does_not_repeat_text() {
        let err = step_error_with_user_source();
        let chain = causal_chain(&err);
        // OperationError -> StepError -> UserBoom.
        assert_eq!(
            chain,
            vec![
                "operation error: step".to_owned(),
                "execution failed".to_owned(),
                "user boom: flaky".to_owned(),
            ]
        );
        // No frame's text appears in another frame.
        for (i, frame) in chain.iter().enumerate() {
            for (j, other) in chain.iter().enumerate() {
                if i != j {
                    assert!(
                        !other.contains(frame.as_str()),
                        "frame {i} ({frame:?}) repeats inside frame {j} ({other:?})"
                    );
                }
            }
        }
    }

    // Replay source

    #[test]
    fn replayed_failure_carries_wire_fields() {
        let wire = WireError::new(Some("NotApproved"), Some("request was denied"))
            .with_error_data(Some("{\"code\":42}"));
        let err = OperationError::from_kind(OperationErrorKind::Step(StepError::new(
            StepErrorKind::ExecutionFailed,
            Some(ReplayedFailure::source_from(wire)),
        )));
        // kind() is meaningful after a replay.
        let OperationErrorKind::Step(step_err) = err.kind() else {
            unreachable!("constructed as a step error");
        };
        assert!(matches!(step_err.kind(), StepErrorKind::ExecutionFailed));
        // The synthetic source carries the wire error_type and message.
        let source = Error::source(step_err).expect("replay attaches a source");
        let replayed = source
            .downcast_ref::<ReplayedFailure>()
            .expect("replay source must be a ReplayedFailure");
        assert_eq!(replayed.error_type(), Some("NotApproved"));
        assert_eq!(replayed.error_message(), Some("request was denied"));
        assert_eq!(replayed.wire().error_data(), Some("{\"code\":42}"));
    }

    // Wire derivation

    #[test]
    fn wire_error_for_flattens_chain_once_and_uses_fallback_type() {
        let err = step_error_with_user_source();
        let wire = wire_error_for(&err, "Error");
        // The message is the flattened chain (single flattening site).
        assert_eq!(
            wire.error_message(),
            Some("operation error: step: execution failed: user boom: flaky")
        );
        // No structured identity in the chain: falls back to the kind's
        // wire name because the top error is an OperationError.
        assert_eq!(wire.error_type(), Some("StepError"));
        // No link carries frames, and the SDK captures none.
        assert_eq!(wire.stack_trace(), [] as [String; 0]);
        // No error_data anywhere in the chain: none synthesized.
        assert_eq!(wire.error_data(), None);
    }

    #[test]
    fn wire_error_passes_through_recorded_frames() {
        let err = ContextualError::source_from(
            "ctx",
            ReplayedFailure::source_from(
                WireError::new(Some("T"), Some("m"))
                    .with_stack_trace(vec!["frame-a".into(), "frame-b".into()]),
            ),
        );
        let wire = wire_error_for(&*err, "Error");
        assert_eq!(
            wire.stack_trace(),
            &["frame-a".to_owned(), "frame-b".to_owned()]
        );
    }

    #[test]
    fn typed_error_error_data_precedence() {
        fn boom() -> UserBoom {
            UserBoom { detail: "x" }
        }
        fn replayed(d: &str) -> Source {
            ReplayedFailure::source_from(
                WireError::new(Some("Inner"), Some("inner")).with_error_data(Some(d)),
            )
        }
        fn row1() -> Source {
            Box::new(TypedError::with_type("PaymentError", boom()).with_error_data("data-a"))
        }
        fn layered(layers: usize) -> Source {
            let mut inner = row1();
            for i in 0..layers {
                inner = ContextualError::source_from(format!("layer {i}"), inner);
            }
            inner
        }

        let rows: Vec<(usize, Source, Option<&str>)> = vec![
            (1, row1(), Some("data-a")),
            (
                2,
                Box::new(TypedError::with_type("P", replayed("data-b")).with_error_data("data-a")),
                Some("data-a"),
            ),
            (
                3,
                Box::new(TypedError::with_type("P", replayed("data-b"))),
                Some("data-b"),
            ),
            (4, layered(1), Some("data-a")),
            (5, Box::new(TypedError::with_type("P", boom())), None),
            // The `TypedError` is link 10.
            (6, layered(9), Some("data-a")),
            // The `TypedError` is link 11, the last error the walk reads.
            (7, layered(10), Some("data-a")),
            // The `TypedError` is link 12, past the walk.
            (8, layered(11), None),
        ];
        for (row, err, expected) in &rows {
            let wire = wire_error_for(&**err, "Error");
            assert_eq!(wire.error_data(), *expected, "row {row}");
            if *row == 1 {
                assert_eq!(wire.error_type(), Some("PaymentError"));
                assert!(
                    !wire.error_message().unwrap_or_default().contains("data-a"),
                    "the data never appears in the message: {:?}",
                    wire.error_message()
                );
            }
        }
    }

    #[test]
    fn step_error_constructors_build_strategy_inputs() {
        let failed = StepError::execution_failed("throttled");
        assert!(matches!(failed.kind(), StepErrorKind::ExecutionFailed));
        assert_eq!(
            failed.source().map(ToString::to_string).as_deref(),
            Some("throttled")
        );

        let interrupted = StepError::interrupted();
        assert!(matches!(interrupted.kind(), StepErrorKind::Interrupted));
        assert_eq!(
            interrupted.source().map(ToString::to_string).as_deref(),
            Some(
                "The step execution process was initiated but failed to reach completion due to an interruption."
            )
        );
    }

    #[test]
    fn wire_error_for_plain_user_error_uses_fallback() {
        let err = UserBoom { detail: "plain" };
        let wire = wire_error_for(&err, "Error");
        assert_eq!(wire.error_type(), Some("Error"));
        assert_eq!(wire.error_message(), Some("user boom: plain"));
    }

    #[test]
    fn error_data_survives_child_boundary_via_cause_chain() {
        // An inner failure that carries wire data (e.g. an external
        // callback failure read back from the wire)...
        let inner_wire = WireError::new(Some("VendorError"), Some("denied"))
            .with_error_data(Some("opaque-payload"));
        let inner = OperationError::from_kind(OperationErrorKind::Callback(CallbackError::new(
            CallbackErrorKind::ExternalFailure,
            Some(ReplayedFailure::source_from(inner_wire.clone())),
        )))
        .with_wire(inner_wire);

        // ...escapes through a child-context boundary.
        let child_fn = ChildFnError::from(inner);
        let wire = child_fn.failure_wire();

        // The opaque payload survives the boundary via the cause chain.
        assert_eq!(wire.error_data(), Some("opaque-payload"));
        // It is passed through, never parsed: the value is byte-identical.
        assert_eq!(wire.error_data(), Some("opaque-payload"));
    }

    #[test]
    fn wire_error_re_records_replayed_failure_type() {
        // Re-recording a replayed failure directly preserves its type...
        let recorded = WireError::new(Some("MyDomainError"), Some("原因"));
        let replayed = ReplayedFailure::new(recorded.clone());
        let wire = wire_error_for(&replayed, "Error");
        assert_eq!(wire.error_type(), Some("MyDomainError"));

        // ...and an operation error wrapping it re-records its attached
        // wire identity: the explicitly supplied type survives the
        // boundary instead of degrading to the kind's registry name.
        let err = OperationError::from_kind(OperationErrorKind::Step(StepError::new(
            StepErrorKind::ExecutionFailed,
            Some(ReplayedFailure::source_from(recorded.clone())),
        )))
        .with_wire(recorded);
        let wire = wire_error_for(&err, "Error");
        assert_eq!(wire.error_type(), Some("MyDomainError"));
        assert_eq!(
            err.wire().and_then(WireError::error_type),
            Some("MyDomainError")
        );

        // An operation error with no attached wire and no typed identity
        // in its chain still falls back to the kind's registry name.
        let bare = OperationError::from_kind(OperationErrorKind::Step(StepError::new(
            StepErrorKind::ExecutionFailed,
            Some(Source::from("plain failure")),
        )));
        let wire = wire_error_for(&bare, "Error");
        assert_eq!(wire.error_type(), Some("StepError"));
    }

    // Structural facts behind accessors

    #[test]
    fn step_error_kind_accessor() {
        let err = StepError::new(StepErrorKind::ExecutionFailed, Some(Source::from("fail")));
        match err.kind() {
            StepErrorKind::ExecutionFailed => {}
            other => unreachable!("unexpected kind: {other:?}"),
        }
    }

    #[test]
    fn operation_mismatch_accessors() {
        let details = OperationMismatch::new("abc123", "Step/Step", "Wait/Wait");
        assert_eq!(details.wire_id(), "abc123");
        assert_eq!(details.expected(), "Step/Step");
        assert_eq!(details.actual(), "Wait/Wait");
        let err = NonDeterministicExecutionError::from_kind(
            NonDeterministicExecutionErrorKind::OperationMismatch(details),
        );
        // The mismatch report is the error: no source to carry.
        assert!(Error::source(&err).is_none());
        assert!(err.to_string().contains("abc123"));
    }

    // Combinators keep every loser

    #[test]
    fn combinator_all_failed_keeps_every_loser() {
        let losers: Vec<Source> = vec![
            Box::new(UserBoom { detail: "a" }),
            Box::new(UserBoom { detail: "b" }),
        ];
        let err = CombinatorError::new(CombinatorErrorKind::AllFailed, losers);
        assert_eq!(err.failures().len(), 2);
        // source() returns the first loser.
        let first = Error::source(&err).expect("has a source");
        assert!(first.downcast_ref::<UserBoom>().is_some());
        // Every loser is reachable, as an error, not a string.
        let details: Vec<&str> = err
            .failures()
            .iter()
            .filter_map(|l| l.downcast_ref::<UserBoom>().map(|u| u.detail))
            .collect();
        assert_eq!(details, vec!["a", "b"]);
    }

    #[test]
    fn combinator_join_failed_keeps_loser_and_index() {
        let err = CombinatorError::new(
            CombinatorErrorKind::JoinFailed(JoinFailed::new(2)),
            vec![Box::new(UserBoom { detail: "loser" })],
        );
        match err.kind() {
            CombinatorErrorKind::JoinFailed(details) => assert_eq!(details.failed_index(), 2),
            other => unreachable!("unexpected kind: {other:?}"),
        }
        let source = Error::source(&err).expect("loser preserved");
        assert!(source.downcast_ref::<UserBoom>().is_some());
    }

    // ChildFnError carries the error

    #[test]
    fn child_fn_error_preserves_operation_error() {
        let op = step_error_with_user_source();
        let child_err = ChildFnError::from(op);
        let source = Error::source(&child_err).expect("carries the error");
        assert!(source.downcast_ref::<OperationError>().is_some());
        // Frame stays clean; the chain is reachable via {:#}.
        assert_eq!(child_err.to_string(), "child function error");
        assert!(format!("{child_err:#}").contains("user boom: flaky"));
    }

    // Display conventions across variants

    #[test]
    fn every_operation_family_displays_its_frame() {
        let cases: Vec<(OperationError, &str)> = vec![
            (
                OperationError::from_kind(OperationErrorKind::Step(StepError::new(
                    StepErrorKind::ExecutionFailed,
                    None,
                ))),
                "step",
            ),
            (
                OperationError::from_kind(OperationErrorKind::Wait(WaitError::new(
                    WaitErrorKind::UnexpectedStatus(UnexpectedStatus::new("Failed")),
                    None,
                ))),
                "wait",
            ),
            (
                OperationError::from_kind(OperationErrorKind::Invoke(InvokeError::new(
                    InvokeErrorKind::FunctionFailed,
                    None,
                ))),
                "invoke",
            ),
            (
                OperationError::from_kind(OperationErrorKind::Callback(CallbackError::new(
                    CallbackErrorKind::TimedOut,
                    None,
                ))),
                "callback",
            ),
            (
                OperationError::from_kind(OperationErrorKind::WaitForCondition(
                    WaitForConditionError::new(
                        WaitForConditionErrorKind::MaxChecksExceeded(MaxChecksExceeded::new(2)),
                        None,
                    ),
                )),
                "wait_for_condition",
            ),
            (
                OperationError::from_kind(OperationErrorKind::ChildContext(
                    ChildContextError::new(ChildContextErrorKind::ChildFailed, None),
                )),
                "child_context",
            ),
            (
                OperationError::from_kind(OperationErrorKind::Combinator(CombinatorError::new(
                    CombinatorErrorKind::Internal,
                    vec![Box::new(UserBoom { detail: "x" })],
                ))),
                "combinator",
            ),
            (
                OperationError::from_kind(OperationErrorKind::NonDeterministicExecution(
                    NonDeterministicExecutionError::from_kind(
                        NonDeterministicExecutionErrorKind::OperationMismatch(
                            OperationMismatch::new("abc123", "Step/Step", "Wait/Wait"),
                        ),
                    ),
                )),
                "non_deterministic_execution",
            ),
        ];
        for (err, family) in &cases {
            assert_eq!(format!("{err}"), format!("operation error: {family}"));
            // The chain never repeats text across frames.
            let chain = causal_chain(err);
            for (i, frame) in chain.iter().enumerate() {
                for (j, other) in chain.iter().enumerate() {
                    if i != j {
                        assert!(
                            !other.contains(frame.as_str()),
                            "family {family}: frame {i} repeats in frame {j}: {chain:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn callback_submitter_failed_displays_its_kind() {
        let err = CallbackError::new(
            CallbackErrorKind::SubmitterFailed,
            Some(Source::from("submission failed")),
        );
        assert_eq!(err.to_string(), "submitter failed");
        assert_eq!(format!("{err:#}"), "submitter failed: submission failed");
    }

    #[test]
    fn callback_error_graded_split() {
        let timed_out = CallbackError::new(CallbackErrorKind::TimedOut, None);
        assert!(matches!(timed_out.kind(), CallbackErrorKind::TimedOut));

        let heartbeat = CallbackError::new(CallbackErrorKind::HeartbeatTimedOut, None);
        assert!(matches!(
            heartbeat.kind(),
            CallbackErrorKind::HeartbeatTimedOut
        ));

        let wire = WireError::new(Some("UserError"), Some("denied"));
        let external = CallbackError::new(
            CallbackErrorKind::ExternalFailure,
            Some(ReplayedFailure::source_from(wire)),
        );
        assert!(matches!(
            external.kind(),
            CallbackErrorKind::ExternalFailure
        ));
        // The wire fields the external caller reported are on the source.
        let source = Error::source(&external).expect("external carries wire source");
        let replayed = source.downcast_ref::<ReplayedFailure>().expect("replayed");
        assert_eq!(replayed.error_type(), Some("UserError"));

        let internal = CallbackError::new(CallbackErrorKind::Internal, Some(Source::from("oops")));
        assert!(matches!(internal.kind(), CallbackErrorKind::Internal));
    }

    #[test]
    fn operation_context_is_reachable() {
        let wire = WireError::new(Some("StepError"), Some("execution failed: boom"));
        let err = step_error_with_user_source()
            .with_operation("abc123", "FAILED")
            .with_wire(wire);
        assert_eq!(err.operation_id(), Some("abc123"));
        assert_eq!(err.status(), Some("FAILED"));
        assert_eq!(
            err.wire().and_then(WireError::error_type),
            Some("StepError")
        );
    }

    #[test]
    fn typed_error_names_the_users_type_on_the_wire() {
        let err = TypedError::new(UserBoom { detail: "typed" });
        assert_eq!(err.error_type(), "UserBoom");

        // The wire record derives the user's type from the wrapper...
        let wire = wire_error_for(&err, "Error");
        assert_eq!(wire.error_type(), Some("UserBoom"));
        assert_eq!(wire.error_message(), Some("user boom: typed"));

        // ...including through intermediate carriers (a child boundary).
        let child =
            ChildFnError::new(Box::new(TypedError::new(UserBoom { detail: "deep" })) as Source);
        let wire = child.failure_wire();
        assert_eq!(wire.error_type(), Some("UserBoom"));
    }

    #[test]
    fn typed_error_keeps_concrete_error_downcastable() {
        let err = TypedError::with_type("TransientError", UserBoom { detail: "x" });
        // The wrapped error is the next chain link: downcast reaches it.
        let source = Error::source(&err).expect("wraps the error");
        assert!(source.downcast_ref::<UserBoom>().is_some());
        // `Display` writes the type name alone, and the alternate form
        // names the type once, then the error's own frame.
        assert_eq!(err.to_string(), "TransientError");
        assert_eq!(format!("{err:#}"), "TransientError: user boom: x");
    }

    #[test]
    fn short_type_name_strips_module_paths() {
        assert_eq!(
            short_type_name("my_crate::errors::TransientError"),
            "TransientError"
        );
        assert_eq!(short_type_name("TransientError"), "TransientError");
        assert_eq!(
            short_type_name("wrapper::Holder<inner::Thing, other::T>"),
            "Holder<Thing, T>"
        );
    }

    #[test]
    fn contextual_error_adds_frame_without_flattening() {
        let source = ContextualError::source_from("checkpoint succeed", UserBoom { detail: "io" });
        assert_eq!(source.to_string(), "checkpoint succeed");
        let inner = source.source().expect("keeps cause");
        assert_eq!(inner.to_string(), "user boom: io");
    }

    /// The recorded step of the `wire_message` tests: message `inner`.
    fn recorded_step() -> OperationError {
        recorded_step_error(WireError::new(Some("InnerType"), Some("inner")))
    }

    /// The flattened chain of [`recorded_step`].
    const RECORDED_STEP_CHAIN: &str = "operation error: step: execution failed: inner";

    #[test]
    fn recorded_step_flattens_to_its_frames() {
        assert_eq!(chain_string(&recorded_step()), RECORDED_STEP_CHAIN);
    }

    #[test]
    fn wire_message_uses_the_first_record() {
        assert_eq!(wire_message(&recorded_step()), "inner");

        let contextual = ContextualError::source_from(
            "ctx",
            ReplayedFailure::source_from(WireError::new(Some("T"), Some("m"))),
        );
        assert_eq!(wire_message(&*contextual), "m");

        let outer_with_message =
            OperationError::from_kind(OperationErrorKind::ChildContext(ChildContextError::new(
                ChildContextErrorKind::ChildFailed,
                Some(Box::new(recorded_step())),
            )))
            .with_wire(WireError::new(Some("OuterType"), Some("outer")));
        assert_eq!(wire_message(&outer_with_message), "outer");

        // A record without a message stops the walk: the deeper record's
        // message is not used.
        let outer_without_message =
            OperationError::from_kind(OperationErrorKind::ChildContext(ChildContextError::new(
                ChildContextErrorKind::ChildFailed,
                Some(Box::new(recorded_step())),
            )))
            .with_wire(WireError::new(Some("OuterType"), None::<String>));
        assert_eq!(
            wire_message(&outer_without_message),
            "operation error: child_context: child failed: operation error: step: execution failed: inner"
        );

        let replayed_without_message =
            ReplayedFailure::new(WireError::new(Some("T"), None::<String>));
        assert_eq!(wire_message(&replayed_without_message), "T");

        let empty = recorded_step_error(WireError::new(Some("T"), Some("")));
        assert_eq!(wire_message(&empty), "");
    }

    /// A test wrapper of another crate's kind: not a propagation carrier.
    #[derive(Debug)]
    struct Wrapper(Source);
    impl fmt::Display for Wrapper {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "wrapper")
        }
    }
    impl Error for Wrapper {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&*self.0 as &(dyn Error + 'static))
        }
    }

    #[test]
    #[expect(clippy::too_many_lines)] // reason: one row per carrier and per stopping case
    fn wire_message_walks_only_transparent_carriers() {
        let boxed = || -> Source { Box::new(recorded_step()) };
        let carriers: Vec<(&str, Box<dyn Error + 'static>)> = vec![
            (
                "OperationError without a record",
                Box::new(OperationError::from_kind(OperationErrorKind::ChildContext(
                    ChildContextError::new(ChildContextErrorKind::ChildFailed, Some(boxed())),
                ))),
            ),
            (
                "StepError",
                Box::new(StepError::new(
                    StepErrorKind::ExecutionFailed,
                    Some(boxed()),
                )),
            ),
            (
                "WaitError",
                Box::new(WaitError::new(
                    WaitErrorKind::UnexpectedStatus(UnexpectedStatus::new("FAILED")),
                    Some(boxed()),
                )),
            ),
            (
                "InvokeError",
                Box::new(InvokeError::new(
                    InvokeErrorKind::FunctionFailed,
                    Some(boxed()),
                )),
            ),
            (
                "CallbackError",
                Box::new(CallbackError::new(
                    CallbackErrorKind::SubmitterFailed,
                    Some(boxed()),
                )),
            ),
            (
                "WaitForConditionError",
                Box::new(WaitForConditionError::new(
                    WaitForConditionErrorKind::CheckFailed,
                    Some(boxed()),
                )),
            ),
            (
                "ChildContextError",
                Box::new(ChildContextError::new(
                    ChildContextErrorKind::ChildFailed,
                    Some(boxed()),
                )),
            ),
            (
                "CombinatorError",
                Box::new(CombinatorError::new(
                    CombinatorErrorKind::FirstSettledFailed,
                    vec![boxed()],
                )),
            ),
            ("ChildFnError", Box::new(ChildFnError::new(boxed()))),
            (
                "ContextualError",
                ContextualError::source_from("ctx", boxed()),
            ),
        ];
        for (name, carrier) in &carriers {
            assert_eq!(wire_message(&**carrier), "inner", "{name}");
        }

        // A carrier without a source ends the walk.
        let sourceless = StepError::new(StepErrorKind::ExecutionFailed, None);
        assert_eq!(wire_message(&sourceless), "execution failed");

        // A `TypedError` is a carrier too: the walk passes through it.
        let typed = TypedError::with_type("OuterType", recorded_step());
        assert_eq!(wire_message(&typed), "inner");

        // Any other error stops the walk, and the message is the
        // flattened chain.
        let wrapper = Wrapper(boxed());
        assert_eq!(
            wire_message(&wrapper),
            format!("wrapper: {RECORDED_STEP_CHAIN}")
        );
        let client = crate::client::ExecutionClientError::with_source(
            crate::client::ExecutionClientErrorScope::Invocation,
            "checkpoint failed",
            recorded_step(),
        );
        assert_eq!(
            wire_message(&client),
            format!("durable: client: checkpoint failed: {RECORDED_STEP_CHAIN}")
        );
        let serde_error = match serde_json::from_str::<u32>("x") {
            Err(e) => e,
            Ok(v) => unreachable!("`x` is not a u32: {v}"),
        };
        let serialization = StepError::new(
            StepErrorKind::SerializationFailed,
            Some(Box::new(serde_error)),
        );
        assert_eq!(
            wire_message(&serialization),
            "serialization failed: expected value at line 1 column 1"
        );

        // The walk examines at most `CHAIN_WALK_LIMIT` errors.
        let layered = |layers: usize| -> Source {
            (0..layers).fold(boxed(), |source, _| {
                ContextualError::source_from("ctx", source)
            })
        };
        assert_eq!(wire_message(&*layered(10)), "inner");
        let past_the_limit = layered(11);
        assert_eq!(
            wire_message(&*past_the_limit),
            chain_string(&*past_the_limit)
        );
        assert_ne!(wire_message(&*past_the_limit), "inner");
    }

    /// A `TypedError` is one examined link of the recorded-message walk:
    /// nine contextual layers and a `TypedError` reach the record at the
    /// eleventh link, and ten layers and a `TypedError` do not.
    #[test]
    fn wire_message_counts_a_typed_error_as_one_link() {
        let typed_over = |layers: usize| -> Source {
            let typed: Source = Box::new(TypedError::with_type("T", recorded_step()));
            (0..layers).fold(typed, |source, _| {
                ContextualError::source_from("ctx", source)
            })
        };
        assert_eq!(wire_message(&*typed_over(9)), "inner");
        assert_eq!(
            wire_message(&*typed_over(10)),
            "ctx: ctx: ctx: ctx: ctx: ctx: ctx: ctx: ctx: ctx: \
             operation error: step: execution failed: inner"
        );
    }

    /// A `TypedError` around a record without a message: the walk stops
    /// at that record and the message is the original error's flattened
    /// chain, without the type name.
    #[test]
    fn wire_message_typed_record_without_message_flattens_the_chain() {
        let typed = TypedError::with_type(
            "Typed",
            recorded_step_error(WireError::new(Some("RecordType"), None::<String>)),
        );
        assert_eq!(
            wire_message(&typed),
            "operation error: step: execution failed: RecordType"
        );
        let empty = TypedError::with_type(
            "Typed",
            recorded_step_error(WireError::new(Some("RecordType"), Some(""))),
        );
        assert_eq!(wire_message(&empty), "");
    }

    /// A test error with one frame and an optional source.
    #[derive(Debug)]
    struct Frame(&'static str, Option<Source>);
    impl fmt::Display for Frame {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.0)
        }
    }
    impl Error for Frame {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            self.1.as_deref().map(|s| s as &(dyn Error + 'static))
        }
    }

    #[derive(Debug)]
    struct PaymentDeclined;
    impl fmt::Display for PaymentDeclined {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "payment declined")
        }
    }
    impl Error for PaymentDeclined {}

    /// Each row of the issue's table: the recorded type and message of a
    /// `TypedError` chain, and its flattened chain without type names.
    #[test]
    fn chain_string_omits_typed_error_frames() {
        let failed_step = || recorded_step_error(WireError::new(Some("StepType"), Some("boom")));
        let rows: Vec<(Box<dyn Error + 'static>, &str, &str, &str)> = vec![
            (
                Box::new(TypedError::with_type("PaymentError", "declined")),
                "PaymentError",
                "declined",
                "declined",
            ),
            (
                Box::new(TypedError::new(PaymentDeclined)),
                "PaymentDeclined",
                "payment declined",
                "payment declined",
            ),
            (
                Box::new(TypedError::with_type("PaymentError", failed_step())),
                "PaymentError",
                "boom",
                "operation error: step: execution failed: boom",
            ),
            (
                Box::new(Frame(
                    "charging",
                    Some(Box::new(TypedError::with_type("PaymentError", "declined"))),
                )),
                "PaymentError",
                "charging: declined",
                "charging: declined",
            ),
            (
                Box::new(TypedError::with_type("A", TypedError::with_type("B", "x"))),
                "A",
                "x",
                "x",
            ),
            (
                Box::new(TypedError::with_type(
                    "Typed",
                    Frame("a", Some(Box::new(Frame("b", None)))),
                )),
                "Typed",
                "a: b",
                "a: b",
            ),
        ];
        for (err, error_type, message, chain) in &rows {
            let wire = wire_error_for(&**err, "Error");
            assert_eq!(wire.error_type(), Some(*error_type), "{err:#}");
            assert_eq!(wire.error_message(), Some(*message), "{err:#}");
            assert_eq!(chain_string(&**err), *chain, "{err:#}");
        }
    }

    #[test]
    fn wire_message_preserves_non_message_fields() {
        let inner_wire = || {
            WireError::new(Some("InnerType"), Some("inner"))
                .with_error_data(Some("inner-data"))
                .with_stack_trace(vec!["inner-frame".to_owned()])
        };
        let child =
            OperationError::from_kind(OperationErrorKind::ChildContext(ChildContextError::new(
                ChildContextErrorKind::ChildFailed,
                Some(Box::new(recorded_step_error(inner_wire()))),
            )));
        let wire = wire_error_for(&child, "Error");
        assert_eq!(wire.error_type(), Some("ChildContextError"));
        assert_eq!(wire.error_message(), Some("inner"));
        assert_eq!(wire.error_data(), Some("inner-data"));
        assert_eq!(wire.stack_trace(), ["inner-frame"]);

        let contextual =
            ContextualError::source_from("serialize", recorded_step_error(inner_wire()));
        let wire = serialization_failure_wire(&*contextual);
        assert_eq!(wire.error_type(), Some("SerializationError"));
        assert_eq!(wire.error_message(), Some("inner"));
        assert_eq!(wire.error_data(), Some("inner-data"));
        assert_eq!(wire.stack_trace(), ["inner-frame"]);

        // A `TypedError` names the type, and the record below it still
        // supplies the message, data and stack.
        let typed = TypedError::with_type("Typed", recorded_step_error(inner_wire()));
        let wire = wire_error_for(&typed, "Error");
        assert_eq!(wire.error_type(), Some("Typed"));
        assert_eq!(wire.error_message(), Some("inner"));
        assert_eq!(wire.error_data(), Some("inner-data"));
        assert_eq!(wire.stack_trace(), ["inner-frame"]);

        // Its own data wins over the record's.
        let typed = TypedError::with_type("Typed", recorded_step_error(inner_wire()))
            .with_error_data("typed-data");
        let wire = wire_error_for(&typed, "Error");
        assert_eq!(wire.error_type(), Some("Typed"));
        assert_eq!(wire.error_message(), Some("inner"));
        assert_eq!(wire.error_data(), Some("typed-data"));
        assert_eq!(wire.stack_trace(), ["inner-frame"]);
    }
}
