//! Serialization/deserialization abstraction.
//!
//! The [`Serdes`] trait is generic over the operation's Rust type and
//! provides the extension point for custom serialization formats. The
//! default implementation, [`JsonSerdes`], renders compact JSON with
//! `serde_json`.
//!
//! # Configuration model
//!
//! Serdes are configured **per operation**: every serdes-bearing builder
//! carries its serdes implementation as a generic type parameter defaulting
//! to [`JsonSerdes`], and its `.serdes(...)` method swaps that parameter.
//! The one exception is the result serdes of a map or parallel, set with
//! `.result_serdes(...)`. It is a `Serdes<String>` over the batch record's
//! JSON text, and it defaults to [`PassthroughSerdes`], which stores that
//! text unchanged. The item serdes of a map or parallel defaults to
//! [`JsonSerdes`], as every other serdes does.
//! There is no execution-wide serdes slot: a single trait-object slot
//! cannot represent `Serdes<T>` for every operation output type without
//! erasing the value again. To share one instance across a handler, create
//! an `Arc<S>` and clone it into each operation; `Arc<S>` forwards to `S`
//! through a blanket implementation.
//!
//! # Scheduling contract
//!
//! The SDK awaits the future a serdes returns **directly on the executor
//! thread**: it never wraps the call in another blocking task. Each
//! implementation therefore decides where its work runs:
//!
//! - [`JsonSerdes`] (and other cheap in-memory codecs) perform their work
//!   inline in the returned future, paying no scheduling hop.
//! - [`FileSystemSerdes`] moves its complete serialization or
//!   deserialization path into one [`tokio::task::spawn_blocking`] call per
//!   invocation.
//!
//! Custom implementations must follow the same rule: do not perform
//! blocking filesystem calls or long-running synchronous work on the
//! executor thread: move that work into a blocking task instead.
//!
//! [`FileSystemSerdes`] stores values on a durable filesystem (EFS or S3
//! Files mounted to Lambda), keeping checkpoint payloads small regardless
//! of value size.
//!
//! # Failures
//!
//! A serdes error is permanent by default:
//!
//! - A permanent serialize failure after the body ran records a terminal
//!   failure, and the body does not run again.
//! - A permanent failure of the live round trip that runs before the
//!   outcome is recorded (`wait_for_condition` state, a `Flat` batch item)
//!   is treated the same way.
//! - A permanent deserialize failure of a recorded value returns an error
//!   to the handler and records nothing.
//!
//! An error marked with [`RetryableSerdesError`] ends the Lambda
//! invocation and records nothing. The service then invokes the function
//! again. After a marked serialize failure the body runs again, except
//! that an [`AtMostOnce`](crate::StepSemantics::AtMostOnce)
//! step takes its interrupted path. After a marked deserialize failure the
//! next invocation decodes the recorded value again. The SDK finds the
//! marker anywhere in the error's [`source()`](std::error::Error::source)
//! chain.
//!
//! [`FileSystemSerdes`] marks the failures of its filesystem calls.

use std::future::Future;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::BoxError;

mod preview;

pub use preview::{PreviewConfig, PreviewConfigBuilder, PreviewField, PreviewMode, build_preview};

/// Typed, asynchronous serialization/deserialization extension point.
///
/// Implement this trait to provide custom serialization formats for
/// operation values. The trait is generic over `T`, the operation's actual
/// Rust type: `serialize` receives the owned value and `deserialize`
/// returns it, so a custom format sees the real type: struct field
/// declaration order, `i128` values outside the `i64`/`u64` ranges, and
/// anything else a lossy intermediate representation would drop.
///
/// # Ownership
///
/// Both methods take owned inputs. Taking `value: T` (rather than `&T`)
/// lets an implementation move the complete operation into a `'static`
/// [`tokio::task::spawn_blocking`] closure, which is what preserves the
/// SDK's `T: Send` output bound: a `Send` future that retained `&T` would
/// require `T: Sync` instead. Operations round-trip successful values
/// through the configured wire format before returning them, so the
/// handler never needs the value back from `serialize`; see the live round
/// trip section below.
///
/// # Live round trip
///
/// On a live run, an operation that records a value returns
/// `deserialize(serialize(value))`, not the value the body produced. This
/// holds for step results, child context and `with_retry` results, map and
/// parallel item results, and `wait_for_condition` state.
///
/// Invoke results and callback payloads come from outside the SDK, so
/// they are only deserialized.
///
/// On replay, the operation returns `deserialize(stored)`. So live and
/// replay return the same value.
///
/// A serdes that changes the value is supported on the paths listed above.
/// The decoded value is the one the handler sees.
///
/// The one requirement: `deserialize` returns the same value for the same
/// wire string. `serialize` may change the value.
///
/// None of this applies to the `result_serdes` of a map, parallel or
/// `parallel_mixed` batch. That serdes transforms the SDK's batch-record
/// JSON text, not a value the handler receives, and the SDK does not
/// deserialize the whole record on the live return path. So its
/// `deserialize` must reconstruct the exact `String` its `serialize`
/// received.
///
/// # Scheduling
///
/// The SDK awaits the returned future without wrapping it in another
/// blocking task. Implementations must not perform blocking filesystem
/// calls or long-running synchronous work on the executor thread; move
/// such work into [`tokio::task::spawn_blocking`] (see
/// [`FileSystemSerdes`], which does exactly this). Cheap transformations
/// should run inline in the returned future (see [`JsonSerdes`]).
///
/// # Type pairing
///
/// A type-specific format implements `Serdes<ConcreteType>` directly and
/// can only be attached to an operation producing that type: attaching it
/// elsewhere fails at compile time. A type-agnostic format (a wire-format
/// swap such as CBOR, or storage indirection such as
/// [`FileSystemSerdes`]) implements `Serdes<T>` for all supported `T`
/// through a blanket `impl`.
///
/// ```compile_fail,E0277
/// use aws_durable_execution_sdk as durable;
/// use aws_durable_execution_sdk::serdes::{Serdes, SerdesContext};
///
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct Order { id: u64 }
///
/// struct OrderSerdes;
///
/// impl Serdes<Order> for OrderSerdes {
///     async fn serialize(
///         &self,
///         value: Order,
///         _context: SerdesContext,
///     ) -> Result<String, durable::BoxError> {
///         Ok(value.id.to_string())
///     }
///
///     async fn deserialize(
///         &self,
///         wire: String,
///         _context: SerdesContext,
///     ) -> Result<Order, durable::BoxError> {
///         Ok(Order { id: wire.parse()? })
///     }
/// }
///
/// async fn handler(
///     _event: serde_json::Value,
///     ctx: durable::DurableContext,
/// ) -> Result<String, durable::BoxError> {
///     // ERROR: OrderSerdes implements `Serdes<Order>`, not `Serdes<String>`.
///     let result: String = ctx
///         .step(|_| async { Ok("not an order".to_owned()) })
///         .serdes(OrderSerdes)
///         .await?;
///     Ok(result)
/// }
/// ```
///
/// # Examples
///
/// A custom wire format over one concrete type. `async fn` in the trait
/// implementation satisfies the `impl Future` return type:
///
/// ```
/// use aws_durable_execution_sdk::BoxError;
/// use aws_durable_execution_sdk::serdes::{Serdes, SerdesContext};
///
/// struct UppercaseSerdes;
///
/// impl Serdes<String> for UppercaseSerdes {
///     async fn serialize(
///         &self,
///         value: String,
///         _context: SerdesContext,
///     ) -> Result<String, BoxError> {
///         Ok(value.to_uppercase())
///     }
///
///     async fn deserialize(
///         &self,
///         wire: String,
///         _context: SerdesContext,
///     ) -> Result<String, BoxError> {
///         Ok(wire.to_lowercase())
///     }
/// }
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let context = SerdesContext::new("step-1", "arn:test");
/// let wire = UppercaseSerdes
///     .serialize("hello".to_owned(), context.clone())
///     .await?;
/// assert_eq!(wire, "HELLO");
/// assert_eq!(UppercaseSerdes.deserialize(wire, context).await?, "hello");
/// # Ok::<(), BoxError>(())
/// # }).unwrap();
/// ```
pub trait Serdes<T>: Send + Sync + 'static {
    /// Serializes an owned value to the string stored on the wire.
    ///
    /// `context` carries the operation's wire ID and the execution ARN.
    /// Implementations that store data externally (e.g.
    /// [`FileSystemSerdes`]) use it for deterministic path resolution;
    /// implementations that do not need it can ignore it.
    ///
    /// The returned future resolves to an error if the transformation
    /// fails. The SDK awaits the future on the executor thread, so the
    /// implementation must not block it (see the trait-level scheduling
    /// contract). An error is permanent unless it is marked with
    /// [`RetryableSerdesError`]; see [Failures](self#failures).
    fn serialize(
        &self,
        value: T,
        context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send;

    /// Deserializes a wire string back into the operation's value.
    ///
    /// `wire` is the string a previous [`serialize`](Serdes::serialize)
    /// call returned (or, for callbacks, the payload an external caller
    /// delivered).
    ///
    /// The returned future resolves to an error if the transformation
    /// fails. The SDK awaits the future on the executor thread, so the
    /// implementation must not block it (see the trait-level scheduling
    /// contract). An error is permanent unless it is marked with
    /// [`RetryableSerdesError`]; see [Failures](self#failures).
    fn deserialize(
        &self,
        wire: String,
        context: SerdesContext,
    ) -> impl Future<Output = Result<T, BoxError>> + Send;
}

/// Forwards to the inner implementation, so one instance can be shared
/// across operations (and output types) without erasing `T`.
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use aws_durable_execution_sdk as durable;
/// use aws_durable_execution_sdk::serdes::FileSystemSerdes;
///
/// async fn handler(
///     _event: serde_json::Value,
///     ctx: durable::DurableContext,
/// ) -> Result<u32, durable::BoxError> {
///     let shared = Arc::new(FileSystemSerdes::new("/mnt/efs"));
///     let a: String = ctx
///         .step(|_| async { Ok("large".to_owned()) })
///         .serdes(Arc::clone(&shared))
///         .await?;
///     let b: u32 = ctx
///         .step(|_| async { Ok(42_u32) })
///         .serdes(shared)
///         .await?;
///     let _ = a;
///     Ok(b)
/// }
/// ```
impl<T, S> Serdes<T> for std::sync::Arc<S>
where
    S: Serdes<T> + ?Sized,
{
    fn serialize(
        &self,
        value: T,
        context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send {
        self.as_ref().serialize(value, context)
    }

    fn deserialize(
        &self,
        wire: String,
        context: SerdesContext,
    ) -> impl Future<Output = Result<T, BoxError>> + Send {
        self.as_ref().deserialize(wire, context)
    }
}

/// The default serdes: compact JSON via `serde_json`.
///
/// It is the default of every serdes, including the item serdes of a map
/// or parallel, except the result serdes of a map or parallel. That one
/// defaults to [`PassthroughSerdes`], because the batch record is already
/// JSON text. `.result_serdes(JsonSerdes)` stores the record as a quoted
/// JSON string.
///
/// Implements [`Serdes<T>`] for every `T` that is `Serialize +
/// DeserializeOwned + Send + 'static`, so a builder that never calls
/// `.serdes(...)` needs no configuration and no type annotation.
///
/// Serialization and deserialization run **inline** in the returned
/// future: an in-memory JSON transform is cheap, so it pays no
/// `spawn_blocking` scheduling hop.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::BoxError;
/// use aws_durable_execution_sdk::serdes::{JsonSerdes, Serdes, SerdesContext};
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let context = SerdesContext::new("step-1", "arn:test");
/// let wire = JsonSerdes.serialize(vec![1_u32, 2, 3], context.clone()).await?;
/// assert_eq!(wire, "[1,2,3]");
/// let back: Vec<u32> = JsonSerdes.deserialize(wire, context).await?;
/// assert_eq!(back, vec![1, 2, 3]);
/// # Ok::<(), BoxError>(())
/// # }).unwrap();
/// ```
// `#[non_exhaustive]` exemption: a stateless marker constructed by value in
// user code (`JsonSerdes.serialize(...)`, `.serdes(JsonSerdes)`) and the
// default for every builder's serdes type parameter except the result serdes
// of map and parallel, whose default is `PassthroughSerdes`. The attribute would
// remove that bare-name construction path, and the type's whole contract is
// to carry no configuration: a configurable JSON serdes would be a new
// type, not a field here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JsonSerdes;

impl<T> Serdes<T> for JsonSerdes
where
    T: Serialize + DeserializeOwned + Send + 'static,
{
    fn serialize(
        &self,
        value: T,
        _context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send {
        std::future::ready(serde_json::to_string(&value).map_err(Into::into))
    }

    fn deserialize(
        &self,
        wire: String,
        _context: SerdesContext,
    ) -> impl Future<Output = Result<T, BoxError>> + Send {
        std::future::ready(serde_json::from_str(&wire).map_err(Into::into))
    }
}

/// Serializes the input of an invoke, the payload its target receives.
///
/// [`InvokeBuilder::payload_serdes`](crate::builders::InvokeBuilder::payload_serdes)
/// takes a `PayloadSerializer`. The SDK only serializes an invoke input, so
/// the trait has one method and no deserializer. [`DurableContext::invoke`](crate::DurableContext::invoke)
/// names only the output type, so the builder it returns does not name the
/// input's type, and a payload serializer receives the input as any
/// `T: Serialize + Send + 'static`. An encoding specific to one input type
/// is that type's [`Serialize`] impl. A `Box<serde_json::value::RawValue>`
/// input sends the JSON text it holds unchanged.
///
/// [`JsonSerdes`], the default, writes `serde_json::to_string(&value)`, the
/// bytes its [`Serdes::serialize`] writes. `Arc<S>` forwards to `S`.
/// [`PassthroughSerdes`] and [`FileSystemSerdes`] do not implement the
/// trait: the first handles only strings, and the target does not resolve
/// the second's storage envelope.
///
/// The SDK awaits the returned future on the executor thread, as it does a
/// [`Serdes`] future, so the implementation must not block it. An error is
/// permanent unless it is marked with [`RetryableSerdesError`]; see
/// [Failures](self#failures).
///
/// # Examples
///
/// A serializer that uppercases the JSON of its input. `async fn` in the
/// implementation satisfies the `impl Future` return type:
///
/// ```no_run
/// use aws_durable_execution_sdk as durable;
/// use durable::serdes::SerdesContext;
/// use durable::{BoxError, PayloadSerializer};
///
/// struct UppercaseJson;
///
/// impl PayloadSerializer for UppercaseJson {
///     async fn serialize_payload<T>(
///         &self,
///         value: T,
///         _context: SerdesContext,
///     ) -> Result<String, BoxError>
///     where
///         T: serde::Serialize + Send + 'static,
///     {
///         Ok(serde_json::to_string(&value)?.to_uppercase())
///     }
/// }
///
/// async fn handler(
///     _event: serde_json::Value,
///     ctx: durable::DurableContext,
/// ) -> Result<String, BoxError> {
///     let echoed = ctx
///         .invoke::<String>("echo-fn", "hello")
///         .payload_serdes(UppercaseJson)
///         .await?;
///     Ok(echoed)
/// }
/// ```
///
/// A `Box<RawValue>` input reaches the target as the JSON value it holds:
///
/// ```no_run
/// use aws_durable_execution_sdk as durable;
/// use serde_json::value::RawValue;
///
/// async fn handler(
///     _event: serde_json::Value,
///     ctx: durable::DurableContext,
/// ) -> Result<serde_json::Value, durable::BoxError> {
///     let input: Box<RawValue> = RawValue::from_string(r#"{"amount":100}"#.to_owned())?;
///     let echoed = ctx.invoke::<serde_json::Value>("echo-fn", input).await?;
///     Ok(echoed)
/// }
/// ```
pub trait PayloadSerializer: Send + Sync + 'static {
    /// Serializes an owned invoke input to the payload the target receives.
    ///
    /// `context` carries the invoke's wire ID and the execution ARN.
    fn serialize_payload<T>(
        &self,
        value: T,
        context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send
    where
        T: Serialize + Send + 'static;
}

impl PayloadSerializer for JsonSerdes {
    fn serialize_payload<T>(
        &self,
        value: T,
        _context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send
    where
        T: Serialize + Send + 'static,
    {
        std::future::ready(serde_json::to_string(&value).map_err(Into::into))
    }
}

/// Forwards to the inner payload serializer, so one instance can be shared
/// across invokes.
impl<S> PayloadSerializer for std::sync::Arc<S>
where
    S: PayloadSerializer + ?Sized,
{
    fn serialize_payload<T>(
        &self,
        value: T,
        context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send
    where
        T: Serialize + Send + 'static,
    {
        self.as_ref().serialize_payload(value, context)
    }
}

/// Passes a payload string through unchanged in both directions.
///
/// Implements [`Serdes<String>`]. It is the default result serdes of
/// [`MapBuilder`](crate::builders::MapBuilder) and
/// [`ParallelBuilder`](crate::builders::ParallelBuilder): the batch record
/// is already JSON text, so the default stores that text unchanged.
/// [`JsonSerdes`] stays the default of every other serdes, including the
/// item serdes of a map or parallel.
///
/// Use it to read a callback payload as the raw string the external
/// caller sent, which is the JS SDK's default callback decoding:
/// `.serdes(PassthroughSerdes)` on `create_callback::<String>()` or
/// `wait_for_callback::<String>(..)`.
///
/// An operation whose record has no payload passes `"null"` to every
/// serdes, so `PassthroughSerdes` returns the string `"null"` for a
/// callback that succeeded without a payload. It cannot tell that case
/// from a payload that is the literal `null`. JS's pass-through returns
/// `undefined` there.
///
/// Both methods run inline in the returned future.
///
/// `PassthroughSerdes` is not a [`PayloadSerializer`], so
/// [`InvokeBuilder::payload_serdes`](crate::builders::InvokeBuilder::payload_serdes)
/// does not accept it: an invoke input can be any `Serialize` type, and
/// `PassthroughSerdes` handles only strings. A
/// `Box<serde_json::value::RawValue>` input sends JSON text unchanged.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::BoxError;
/// use aws_durable_execution_sdk::serdes::{PassthroughSerdes, Serdes, SerdesContext};
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let context = SerdesContext::new("map-1", "arn:test");
/// let wire = PassthroughSerdes
///     .serialize(r#"{"all":[]}"#.to_owned(), context.clone())
///     .await?;
/// assert_eq!(wire, r#"{"all":[]}"#);
/// let back = PassthroughSerdes.deserialize(wire, context).await?;
/// assert_eq!(back, r#"{"all":[]}"#);
/// # Ok::<(), BoxError>(())
/// # }).unwrap();
/// ```
// `#[non_exhaustive]` exemption: a stateless marker that user code
// constructs by its bare name (`.result_serdes(PassthroughSerdes)`,
// `.serdes(PassthroughSerdes)`), and
// the default for the result serdes type parameter of the map and parallel
// builders. The attribute would remove that bare-name construction path,
// and the type's whole contract is to carry no configuration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PassthroughSerdes;

impl Serdes<String> for PassthroughSerdes {
    fn serialize(
        &self,
        value: String,
        _context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send {
        std::future::ready(Ok(value))
    }

    fn deserialize(
        &self,
        wire: String,
        _context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send {
        std::future::ready(Ok(wire))
    }
}

/// Where the wire string handed to [`Serdes::deserialize`] came from.
///
/// An SDK-written record is a payload a previous [`Serdes::serialize`]
/// call produced and the SDK checkpointed. An external payload was
/// delivered by a caller outside the execution (a callback completion)
/// and never went through the SDK's serialize path, so storage
/// indirection recorded in it, such as a [`FileSystemSerdes`] file
/// reference, must not be honored.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::{PayloadOrigin, SerdesContext};
///
/// let ctx = SerdesContext::new("step-1", "arn:test");
/// assert_eq!(ctx.origin(), PayloadOrigin::SdkRecord);
///
/// let external = ctx.with_origin(PayloadOrigin::External);
/// assert_eq!(external.origin(), PayloadOrigin::External);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PayloadOrigin {
    /// The wire string was written by this SDK's serialize path and read
    /// back from a checkpoint record. Envelope metadata in it (including
    /// file references) is trusted.
    SdkRecord,
    /// The wire string was delivered by an external caller (a callback
    /// completion). It is opaque application data: [`FileSystemSerdes`]
    /// deserializes it directly as the value and never resolves file
    /// references from it.
    External,
}

/// Context information passed to [`FileSystemSerdes`] for file path
/// resolution.
///
/// Provides the operation identity and execution ARN so that on-disk
/// directories are deterministic across replays, plus the
/// [`PayloadOrigin`] of the wire string being deserialized.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::SerdesContext;
///
/// let ctx = SerdesContext::new("step-1", "arn:aws:lambda:us-east-1:123:function:my-fn:1/durable-execution/exec-1/inv-1");
/// assert_eq!(ctx.operation_id(), "step-1");
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SerdesContext {
    /// Unique identifier for the operation being serialized.
    operation_id: String,
    /// ARN of the durable execution (stable across replays of the same
    /// execution).
    durable_execution_arn: String,
    /// Where the payload being deserialized came from.
    origin: PayloadOrigin,
}

impl SerdesContext {
    /// Creates a new serdes context with [`PayloadOrigin::SdkRecord`].
    #[must_use]
    pub fn new(operation_id: impl Into<String>, durable_execution_arn: impl Into<String>) -> Self {
        Self {
            operation_id: operation_id.into(),
            durable_execution_arn: durable_execution_arn.into(),
            origin: PayloadOrigin::SdkRecord,
        }
    }

    /// Returns the operation ID.
    pub fn operation_id(&self) -> &str {
        &self.operation_id
    }

    /// Returns the durable execution ARN.
    pub fn durable_execution_arn(&self) -> &str {
        &self.durable_execution_arn
    }

    /// Returns where the payload being deserialized came from.
    pub fn origin(&self) -> PayloadOrigin {
        self.origin
    }

    /// Returns this context with the payload origin replaced.
    ///
    /// The SDK marks callback payloads [`PayloadOrigin::External`] before
    /// handing them to [`Serdes::deserialize`]; custom serdes tests can
    /// use this to exercise the same path.
    #[must_use]
    pub fn with_origin(mut self, origin: PayloadOrigin) -> Self {
        self.origin = origin;
        self
    }
}

/// Controls when data is written to the filesystem.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::FileSystemSerdesMode;
///
/// let mode = FileSystemSerdesMode::Overflow;
/// assert!(matches!(mode, FileSystemSerdesMode::Overflow));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileSystemSerdesMode {
    /// Every value is written to a file; the checkpoint stores only a
    /// file pointer. Best for consistently large payloads or when you
    /// want predictable checkpoint sizes.
    Always,
    /// Data is written inline (as JSON) unless it exceeds the overflow
    /// threshold (~255 KB), in which case it overflows to a file.
    /// Best for mixed workloads where most payloads are small.
    Overflow,
}

/// Controls how the execution ARN and operation ID are turned into
/// on-disk directory and file names.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::FileSystemPathEncoding;
///
/// let enc = FileSystemPathEncoding::Hash;
/// assert!(matches!(enc, FileSystemPathEncoding::Hash));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileSystemPathEncoding {
    /// Human-readable percent-encoded paths. The per-execution directory
    /// is derived from the ARN's function name, execution name, and
    /// invocation ID when the ARN matches the durable-execution shape.
    Uri,
    /// SHA-256 hex digest for both directory and file names. Fixed
    /// length (64 chars), always filesystem-safe.
    Hash,
}

/// Configuration for [`FileSystemSerdes`].
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::{FileSystemSerdesConfig, FileSystemSerdesMode, FileSystemPathEncoding};
///
/// let config = FileSystemSerdesConfig::builder()
///     .storage_mode(FileSystemSerdesMode::Overflow)
///     .path_encoding(FileSystemPathEncoding::Hash)
///     .build();
/// # drop(config);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FileSystemSerdesConfig {
    /// Storage mode. Default: [`FileSystemSerdesMode::Always`].
    pub storage_mode: FileSystemSerdesMode,
    /// Path encoding. Default: [`FileSystemPathEncoding::Uri`].
    pub path_encoding: FileSystemPathEncoding,
    /// Overflow threshold in bytes. Default: 255 KB (256 KB checkpoint
    /// limit minus 1 KB headroom for envelope metadata).
    pub overflow_threshold_bytes: usize,
    /// The function that builds the preview of a file-stored value, set
    /// with [`FileSystemSerdesConfigBuilder::preview`]. Default: none.
    preview: Option<PreviewFn>,
}

/// The function type [`FileSystemSerdesConfigBuilder::preview`] stores.
type PreviewHook = dyn Fn(&str) -> Result<Option<String>, BoxError> + Send + Sync;

/// A shared preview function, with a `Debug` impl that names only the type.
#[derive(Clone)]
struct PreviewFn(std::sync::Arc<PreviewHook>);

impl std::fmt::Debug for PreviewFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PreviewFn")
    }
}

impl Default for FileSystemSerdesConfig {
    fn default() -> Self {
        Self {
            storage_mode: FileSystemSerdesMode::Always,
            path_encoding: FileSystemPathEncoding::Uri,
            // 256KB checkpoint limit - 1KB headroom for envelope wrapper
            overflow_threshold_bytes: (256 * 1024) - 1024,
            preview: None,
        }
    }
}

impl FileSystemSerdesConfig {
    /// Creates a new builder for `FileSystemSerdesConfig`.
    pub fn builder() -> FileSystemSerdesConfigBuilder {
        FileSystemSerdesConfigBuilder::default()
    }
}

/// Builder for [`FileSystemSerdesConfig`].
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::{FileSystemSerdesConfig, FileSystemSerdesMode};
///
/// let config = FileSystemSerdesConfig::builder()
///     .storage_mode(FileSystemSerdesMode::Overflow)
///     .build();
/// # drop(config);
/// ```
#[derive(Debug, Default)]
#[must_use = "builders do nothing unless .build() is called"]
#[non_exhaustive]
pub struct FileSystemSerdesConfigBuilder {
    storage_mode: Option<FileSystemSerdesMode>,
    path_encoding: Option<FileSystemPathEncoding>,
    overflow_threshold_bytes: Option<usize>,
    preview: Option<PreviewFn>,
}

impl FileSystemSerdesConfigBuilder {
    /// Sets the storage mode.
    pub fn storage_mode(mut self, mode: FileSystemSerdesMode) -> Self {
        self.storage_mode = Some(mode);
        self
    }

    /// Sets the path encoding.
    pub fn path_encoding(mut self, encoding: FileSystemPathEncoding) -> Self {
        self.path_encoding = Some(encoding);
        self
    }

    /// Sets the overflow threshold in bytes.
    ///
    /// In [`FileSystemSerdesMode::Overflow`] mode, values whose serialized
    /// envelope exceeds this threshold are written to a file instead of
    /// being stored inline.
    pub fn overflow_threshold_bytes(mut self, bytes: usize) -> Self {
        self.overflow_threshold_bytes = Some(bytes);
        self
    }

    /// Sets a function that builds an inline preview of a value stored in a
    /// file. It receives the value's JSON text and returns a JSON object as
    /// text, or `None` for no preview.
    ///
    /// The preview lands under the `preview` key of the file envelope, so
    /// the checkpoint shows the selected fields without reading the file.
    /// The function runs only when the value goes to a file: always in
    /// [`FileSystemSerdesMode::Always`], and above the threshold in
    /// [`FileSystemSerdesMode::Overflow`]. It runs before the file is
    /// written. Reading ignores the preview.
    ///
    /// An `Err` from the function fails the serialize with the error
    /// `preview function failed` and writes no file. The error stays in
    /// the [`source()`](std::error::Error::source) chain, so an error
    /// marked with [`RetryableSerdesError`] ends the invocation, and any
    /// other error is a permanent failure. Text that is not a JSON object
    /// fails the serialize permanently with `preview must be a JSON
    /// object`.
    ///
    /// The function runs inside the serdes' blocking task, which is why it
    /// must be `Send + Sync + 'static`.
    ///
    /// # Examples
    ///
    /// ```
    /// use aws_durable_execution_sdk::serdes::{
    ///     FileSystemSerdes, FileSystemSerdesConfig, PreviewConfig, PreviewMode, build_preview,
    /// };
    ///
    /// let config = PreviewConfig::builder(PreviewMode::ExcludeAll)
    ///     .include("id")
    ///     .mask("email")
    ///     .build();
    /// let serdes = FileSystemSerdes::with_config(
    ///     "/mnt/efs",
    ///     FileSystemSerdesConfig::builder()
    ///         .preview(move |json| Ok(build_preview(json, &config)))
    ///         .build(),
    /// );
    /// # drop(serdes);
    /// ```
    pub fn preview<F>(mut self, f: F) -> Self
    where
        F: Fn(&str) -> Result<Option<String>, BoxError> + Send + Sync + 'static,
    {
        self.preview = Some(PreviewFn(std::sync::Arc::new(f)));
        self
    }

    /// Builds the config.
    #[must_use]
    pub fn build(self) -> FileSystemSerdesConfig {
        let defaults = FileSystemSerdesConfig::default();
        FileSystemSerdesConfig {
            storage_mode: self.storage_mode.unwrap_or(defaults.storage_mode),
            path_encoding: self.path_encoding.unwrap_or(defaults.path_encoding),
            overflow_threshold_bytes: self
                .overflow_threshold_bytes
                .unwrap_or(defaults.overflow_threshold_bytes),
            preview: self.preview,
        }
    }
}

/// Filesystem-backed serialization for durable functions.
///
/// Stores serialized values on a durable filesystem (Amazon EFS or S3
/// Files mounted to Lambda). The checkpoint stores a lightweight JSON
/// envelope pointing to the file, keeping checkpoint payloads small.
///
/// # Warning
///
/// Do NOT use with Lambda's ephemeral `/tmp` storage. `/tmp` is local to
/// a single execution environment and is not shared across invocations.
/// On replay, a different environment may be used and the file will not
/// be found. Use only with a durable, shared filesystem (EFS or S3 Files).
///
/// # Blocking I/O and Tokio runtime requirement
///
/// Each [`serialize`](Serdes::serialize) or [`deserialize`](Serdes::deserialize)
/// call moves its **entire** implementation, JSON rendering or parsing,
/// hashing, path validation and canonicalization, directory creation, and
/// the file read or write, into one [`tokio::task::spawn_blocking`] task,
/// so no blocking filesystem operation ever runs on the executor thread
/// and each call pays exactly one blocking-pool hop. Related filesystem
/// operations are deliberately batched into that single task rather than
/// issued through individual `tokio::fs` helpers (each of which would
/// spawn its own blocking task).
///
/// Because of this, the returned futures must be awaited **inside a Tokio
/// runtime**; awaited elsewhere, they return an error. A panic in the
/// blocking work resumes unwinding with its original payload.
///
/// The blocking work is counted on the invocation that started it, so an
/// invocation returns only after every write it started has finished, even
/// when the operation that started it was cancelled.
///
/// # Envelope format
///
/// The checkpoint stores a versioned envelope carrying a
/// `"__aws_durable_serdes"` marker, one of:
///
/// - `{"__aws_durable_serdes":{"version":1,"kind":"inline"},"value":<JSON>}`
///   stores the value inline (OVERFLOW mode, under threshold)
/// - `{"__aws_durable_serdes":{"version":1,"kind":"file"},"file":"<relative path>"}`
///   stores the value in a file under `base_path`
/// - `{"__aws_durable_serdes":{"version":1,"kind":"file"},"file":"<relative path>","preview":{...}}`
///   is the file envelope with a preview of selected fields, written when a
///   [`preview`](FileSystemSerdesConfigBuilder::preview) function is set
///   and returns one. Reading ignores `preview`.
///
/// The marker key is reserved, so an inline value that itself contains a
/// `"file"` key can never be misread as a file reference. The unversioned
/// envelopes that the JS and Python SDKs write, `{"file":"<path>"}` and
/// `{"data":"<serialized JSON>"}`, are readable too. A `file` path is read
/// only from under `base_path`.
///
/// # Write and read guarantees
///
/// Every `serialize` call writes a **new, unique** file (staged to a
/// temporary name and atomically renamed into place), so a retried
/// attempt never mutates a file that an already-accepted checkpoint
/// references: committed history stays immutable, and a failed
/// checkpoint leaves prior files untouched. The checkpoint repoints to
/// the new file only when the checkpoint itself succeeds.
///
/// File references are honored only for payloads the SDK itself wrote
/// ([`PayloadOrigin::SdkRecord`]) and are resolved strictly under
/// `base_path` (symlinks followed and containment re-verified). An
/// externally delivered payload ([`PayloadOrigin::External`], e.g. a
/// callback completion) is deserialized directly as the value: it can
/// never name a local file to read.
///
/// # Failures
///
/// These failures are marked with [`RetryableSerdesError`], so they end
/// the invocation and the service invokes the function again (see
/// [Failures](self#failures)):
///
/// - every [`std::io::Error`] from creating the directory, canonicalizing
///   a path, opening, writing, publishing (`hard_link`) or reading a
///   payload file;
/// - running out of unique payload file names, because a later invocation
///   draws new names.
///
/// Every other failure is permanent: JSON rendering and parsing, an
/// invalid envelope, an unsupported envelope version or kind, a missing
/// envelope field, every `base_path` containment check, and a call made
/// while no Tokio runtime is running. A containment check guards against path
/// traversal, so a retry must never turn its rejection into a different
/// outcome.
///
/// # Invoke payloads
///
/// `FileSystemSerdes` is not a [`PayloadSerializer`], so
/// [`InvokeBuilder::payload_serdes`](crate::builders::InvokeBuilder::payload_serdes)
/// does not accept it. The invoke sends the payload serializer's output as
/// the target's input, and the target parses that input as the event
/// itself, so it would receive the envelope in place of the value.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::{FileSystemSerdes, FileSystemSerdesConfig, FileSystemSerdesMode};
///
/// // Always write to filesystem (default)
/// let serdes = FileSystemSerdes::new("/mnt/efs");
///
/// // Overflow mode: inline if small, file if large
/// let serdes = FileSystemSerdes::with_config(
///     "/mnt/s3",
///     FileSystemSerdesConfig::builder()
///         .storage_mode(FileSystemSerdesMode::Overflow)
///         .build(),
/// );
/// # drop(serdes);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FileSystemSerdes {
    base_path: String,
    config: FileSystemSerdesConfig,
}

impl FileSystemSerdes {
    /// Creates a new `FileSystemSerdes` with default configuration
    /// ([`FileSystemSerdesMode::Always`], [`FileSystemPathEncoding::Uri`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use aws_durable_execution_sdk::serdes::FileSystemSerdes;
    ///
    /// let serdes = FileSystemSerdes::new("/mnt/efs");
    /// # drop(serdes);
    /// ```
    #[must_use]
    pub fn new(base_path: impl Into<String>) -> Self {
        Self {
            base_path: base_path.into(),
            config: FileSystemSerdesConfig::default(),
        }
    }

    /// Creates a new `FileSystemSerdes` with custom configuration.
    ///
    /// # Examples
    ///
    /// ```
    /// use aws_durable_execution_sdk::serdes::{FileSystemSerdes, FileSystemSerdesConfig, FileSystemSerdesMode};
    ///
    /// let serdes = FileSystemSerdes::with_config(
    ///     "/mnt/s3",
    ///     FileSystemSerdesConfig::builder()
    ///         .storage_mode(FileSystemSerdesMode::Overflow)
    ///         .build(),
    /// );
    /// # drop(serdes);
    /// ```
    #[must_use]
    pub fn with_config(base_path: impl Into<String>, config: FileSystemSerdesConfig) -> Self {
        Self {
            base_path: base_path.into(),
            config,
        }
    }

    /// Serializes a value to the filesystem envelope format (synchronous).
    ///
    /// This is the complete serialization path: JSON rendering, path
    /// resolution, directory creation, and the file write. The
    /// [`Serdes`] implementation runs it inside one
    /// [`tokio::task::spawn_blocking`] task.
    fn serialize_sync<T: Serialize>(
        &self,
        value: &T,
        context: &SerdesContext,
    ) -> Result<String, BoxError> {
        let json_str = serde_json::to_string(value).map_err(|e| -> BoxError {
            Box::new(FileSystemSerdesError::with_source(
                "failed to render value as JSON",
                e,
            ))
        })?;
        match self.config.storage_mode {
            FileSystemSerdesMode::Always => self.write_file_envelope(&json_str, context),
            FileSystemSerdesMode::Overflow => {
                // `json_str` is valid JSON (it came straight from
                // `serde_json::to_string`), so it can be embedded directly
                // under the envelope's `"value"` key. The reserved
                // `"__aws_durable_serdes"` marker is what distinguishes the
                // envelope from the value, so inline data containing a
                // `"file"` key cannot collide with a file reference.
                let inline = inline_envelope(&json_str);
                if inline.len() > self.config.overflow_threshold_bytes {
                    self.write_file_envelope(&json_str, context)
                } else {
                    Ok(inline)
                }
            }
        }
    }

    /// Builds the preview of `json_str`, writes the value to a file, and
    /// returns the file envelope.
    ///
    /// The preview comes first, so a failing or invalid preview leaves no
    /// payload file behind.
    fn write_file_envelope(
        &self,
        json_str: &str,
        context: &SerdesContext,
    ) -> Result<String, BoxError> {
        let preview = match &self.config.preview {
            Some(PreviewFn(hook)) => match hook(json_str) {
                Ok(Some(text)) => match preview::parse_ordered(&text) {
                    Some(node @ preview::Node::Object(_)) => Some(preview::render_compact(&node)),
                    _ => {
                        return Err(Box::new(FileSystemSerdesError::new(
                            "preview must be a JSON object",
                        )));
                    }
                },
                Ok(None) => None,
                Err(e) => {
                    return Err(Box::new(FileSystemSerdesError::with_source(
                        "preview function failed",
                        e,
                    )));
                }
            },
            None => None,
        };
        let relative_path = self.write_to_file(json_str, context)?;
        Ok(file_envelope(&relative_path, preview.as_deref()))
    }

    /// Deserializes from the filesystem envelope format (synchronous).
    ///
    /// This is the complete deserialization path: envelope parsing, the
    /// file read, and JSON parsing into `T`. The [`Serdes`] implementation
    /// runs it inside one [`tokio::task::spawn_blocking`] task.
    ///
    /// An externally delivered payload ([`PayloadOrigin::External`]) is
    /// parsed directly as `T`: it never went through
    /// [`serialize_sync`](Self::serialize_sync), so it carries no envelope
    /// and can never name a file to read. SDK-written records are parsed
    /// as envelopes; their file references are resolved strictly under
    /// `base_path`.
    fn deserialize_sync<T: DeserializeOwned>(
        &self,
        envelope: &str,
        context: &SerdesContext,
    ) -> Result<T, BoxError> {
        /// The versioned envelope marker: `{"version":1,"kind":"inline"|"file"}`.
        #[derive(serde::Deserialize)]
        struct EnvelopeMarker {
            version: u64,
            kind: String,
        }

        /// Envelope shape. Versioned envelopes carry the
        /// `"__aws_durable_serdes"` marker with `value` (inline) or `file`
        /// (relative path). The unversioned envelopes that the JS and
        /// Python SDKs write carry no marker: `{"file":"<path>"}`, or
        /// `{"data":"<serialized JSON>"}`, whose `data` is a JSON string
        /// holding the value's serialized JSON. `RawValue` keeps a
        /// versioned inline value as unparsed JSON text so `T` is parsed
        /// straight from the wire bytes with no intermediate DOM.
        #[derive(serde::Deserialize)]
        struct Envelope<'a> {
            #[serde(rename = "__aws_durable_serdes")]
            marker: Option<EnvelopeMarker>,
            #[serde(borrow)]
            value: Option<&'a serde_json::value::RawValue>,
            #[serde(borrow)]
            file: Option<std::borrow::Cow<'a, str>>,
            #[serde(borrow)]
            data: Option<std::borrow::Cow<'a, str>>,
        }

        // External payloads (callback completions) are opaque application
        // data: parse them directly as the value. Honoring envelope
        // metadata from them would let an external caller name arbitrary
        // local files, and a realistic inline payload containing a "file"
        // key would be misparsed as a file reference.
        if context.origin() == PayloadOrigin::External {
            return serde_json::from_str(envelope).map_err(|e| -> BoxError {
                Box::new(FileSystemSerdesError::with_source(
                    "invalid external payload JSON",
                    e,
                ))
            });
        }

        let parsed: Envelope<'_> = serde_json::from_str(envelope).map_err(|e| -> BoxError {
            Box::new(FileSystemSerdesError::with_source(
                "invalid envelope JSON",
                e,
            ))
        })?;

        if let Some(marker) = parsed.marker {
            // Versioned envelope.
            if marker.version != ENVELOPE_VERSION {
                return Err(Box::new(FileSystemSerdesError::new(format!(
                    "unsupported envelope version {} (this SDK reads version {ENVELOPE_VERSION})",
                    marker.version
                ))));
            }
            return match marker.kind.as_str() {
                "inline" => {
                    let value = parsed.value.ok_or_else(|| -> BoxError {
                        Box::new(FileSystemSerdesError::new(
                            "inline envelope is missing its 'value' field".to_owned(),
                        ))
                    })?;
                    serde_json::from_str(value.get()).map_err(|e| -> BoxError {
                        Box::new(FileSystemSerdesError::with_source(
                            "invalid inline data in envelope",
                            e,
                        ))
                    })
                }
                "file" => {
                    let relative = parsed.file.ok_or_else(|| -> BoxError {
                        Box::new(FileSystemSerdesError::new(
                            "file envelope is missing its 'file' field".to_owned(),
                        ))
                    })?;
                    self.read_relative_file(&relative)
                }
                other => Err(Box::new(FileSystemSerdesError::new(format!(
                    "unsupported envelope kind '{other}'"
                )))),
            };
        }

        // No marker: an unversioned envelope, the form the JS and Python
        // SDKs write.
        if let Some(file_path) = parsed.file.as_deref() {
            // Unversioned file pointer (stored as the resolved path). It
            // came from an SDK-written record, but resolution is still
            // strict: the file must physically live under `base_path`.
            self.read_contained_file(std::path::Path::new(file_path), file_path)
        } else if let Some(data) = parsed.data {
            // Unversioned inline data: the "data" field is a JSON string
            // whose content is the value's serialized JSON.
            serde_json::from_str(&data).map_err(|e| -> BoxError {
                Box::new(FileSystemSerdesError::with_source(
                    "invalid inline data in envelope",
                    e,
                ))
            })
        } else {
            Err(Box::new(FileSystemSerdesError::new(
                "envelope carries no '__aws_durable_serdes' marker and no unversioned 'file' or 'data' field"
                    .to_owned(),
            )))
        }
    }

    /// Reads a payload file named by a **relative** path from a versioned
    /// envelope, resolving it strictly under `base_path`.
    ///
    /// Rejects absolute paths and any path that lexically escapes the base
    /// directory, then follows symlinks (canonicalization of the full file
    /// path) and re-verifies physical containment before reading.
    fn read_relative_file<T: DeserializeOwned>(&self, relative: &str) -> Result<T, BoxError> {
        let rel = std::path::Path::new(relative);
        if rel.is_absolute() {
            return Err(Box::new(FileSystemSerdesError::new(format!(
                "file reference '{relative}' must be relative to base_path"
            ))));
        }
        let joined = format!("{}/{relative}", self.base_path);
        // Lexical containment first: a ".." component must not climb out of
        // the base directory even before the filesystem is consulted.
        let cleaned_base = path_clean(&self.base_path);
        let cleaned_joined = path_clean(&joined);
        if !std::path::Path::new(&cleaned_joined).starts_with(std::path::Path::new(&cleaned_base)) {
            return Err(Box::new(FileSystemSerdesError::new(format!(
                "file reference '{relative}' escapes base_path '{}'",
                self.base_path
            ))));
        }
        self.read_contained_file(std::path::Path::new(&joined), relative)
    }

    /// Reads a payload file after verifying it physically resolves under
    /// `base_path` (symlinks followed on both sides), then parses `T` from
    /// its contents. `display_path` is the path to name in errors.
    fn read_contained_file<T: DeserializeOwned>(
        &self,
        path: &std::path::Path,
        display_path: &str,
    ) -> Result<T, BoxError> {
        let canonical_base = std::fs::canonicalize(&self.base_path).map_err(|e| {
            filesystem_call_failure(
                format!("failed to canonicalize base_path '{}'", self.base_path),
                e,
            )
        })?;
        // Canonicalizing the full file path resolves every symlink,
        // including one at the final component, so the containment check
        // below judges the file's real location.
        let canonical_file = std::fs::canonicalize(path).map_err(|e| {
            filesystem_call_failure(format!("failed to resolve file '{display_path}'"), e)
        })?;
        if !canonical_file.starts_with(&canonical_base) {
            return Err(Box::new(FileSystemSerdesError::new(format!(
                "file reference '{display_path}' escapes base_path '{}'",
                self.base_path
            ))));
        }
        let contents = std::fs::read_to_string(&canonical_file).map_err(|e| {
            filesystem_call_failure(format!("failed to read file '{display_path}'"), e)
        })?;
        serde_json::from_str(&contents).map_err(|e| -> BoxError {
            Box::new(FileSystemSerdesError::with_source(
                format!("invalid JSON in file '{display_path}'"),
                e,
            ))
        })
    }

    /// Writes the JSON string to a new, unique payload file and returns
    /// its path **relative to `base_path`**.
    ///
    /// The payload is staged to a temporary name in the destination
    /// directory and atomically published into place with no-clobber
    /// semantics, so no reader ever observes a partially written file and
    /// no writer ever replaces an existing one. Every call produces a
    /// distinct file name, even across Lambda execution environments
    /// sharing the same EFS or S3 Files mount, where PIDs, counters, and
    /// clock readings can coincide, so a retried attempt never overwrites
    /// a file that an already-accepted checkpoint references. The
    /// checkpoint repoints to the new file only if the checkpoint itself
    /// succeeds, and a failed checkpoint leaves prior files untouched.
    fn write_to_file(
        &self,
        json_str: &str,
        context: &SerdesContext,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let relative_dir = self.resolve_execution_dir(context)?;
        let dir_path = format!("{}/{relative_dir}", self.base_path);
        std::fs::create_dir_all(&dir_path).map_err(|e| {
            filesystem_call_failure(format!("failed to create directory '{dir_path}'"), e)
        })?;

        // Defense-in-depth (physical): `resolve_execution_dir` checks only the
        // lexically-cleaned path, so a pre-existing symlink beneath `base_path`
        // can still redirect `create_dir_all` outside the base directory.
        // Canonicalize both sides (resolving symlinks) and verify real
        // containment before writing anything.
        self.assert_canonical_containment(&dir_path)?;

        let encoded_op = encode_segment(&context.operation_id, self.config.path_encoding);
        let file_name =
            publish_unique_payload_file(&dir_path, &encoded_op, json_str, unique_file_suffix)?;

        Ok(format!("{relative_dir}/{file_name}"))
    }

    /// Resolves the per-execution directory as a path **relative to
    /// `base_path`**.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory joined onto `base_path` lexically
    /// escapes it (defense-in-depth).
    fn resolve_execution_dir(
        &self,
        context: &SerdesContext,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let relative_dir = match self.config.path_encoding {
            FileSystemPathEncoding::Uri => {
                // Try to parse as a durable execution ARN for human-readable paths.
                if let Some(parts) = parse_durable_execution_arn(&context.durable_execution_arn) {
                    let enc_fn = encode_segment(&parts.function_name, self.config.path_encoding);
                    let enc_exec = encode_segment(&parts.execution_name, self.config.path_encoding);
                    let enc_inv = encode_segment(&parts.invocation_id, self.config.path_encoding);
                    format!("{enc_fn}/{enc_exec}/{enc_inv}")
                } else {
                    // Fallback: percent-encode the whole ARN.
                    percent_encode(&context.durable_execution_arn)
                }
            }
            FileSystemPathEncoding::Hash => sha256_hex(&context.durable_execution_arn),
        };

        // Defense-in-depth: verify the joined path is within base_path.
        // Compare lexically-cleaned paths using Path::starts_with (which checks
        // component-by-component, not as a string prefix).
        let cleaned_base = path_clean(&self.base_path);
        let cleaned_dir = path_clean(&format!("{}/{relative_dir}", self.base_path));
        if !std::path::Path::new(&cleaned_dir).starts_with(std::path::Path::new(&cleaned_base)) {
            return Err(Box::new(FileSystemSerdesError::new(format!(
                "resolved path '{}' escapes base_path '{}'",
                cleaned_dir, self.base_path
            ))));
        }

        Ok(relative_dir)
    }

    /// Verifies that `dir_path` physically resolves to a location inside
    /// `base_path`, following symlinks on both sides.
    ///
    /// The lexical check in [`resolve_execution_dir`](Self::resolve_execution_dir)
    /// cannot see symlinks, so a pre-existing symlink under the base directory
    /// could redirect the resolved directory elsewhere. Both paths must exist
    /// when this is called (the caller creates `dir_path` first).
    ///
    /// # Errors
    ///
    /// Returns an error if either path cannot be canonicalized or if the
    /// canonical directory is not contained within the canonical base path.
    fn assert_canonical_containment(
        &self,
        dir_path: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let canonical_dir = std::fs::canonicalize(dir_path).map_err(|e| {
            filesystem_call_failure(format!("failed to canonicalize directory '{dir_path}'"), e)
        })?;
        let canonical_base = std::fs::canonicalize(&self.base_path).map_err(|e| {
            filesystem_call_failure(
                format!("failed to canonicalize base_path '{}'", self.base_path),
                e,
            )
        })?;
        if !canonical_dir.starts_with(&canonical_base) {
            return Err(Box::new(FileSystemSerdesError::new(format!(
                "canonical path '{}' escapes base_path '{}' (symlink redirection)",
                canonical_dir.display(),
                canonical_base.display()
            ))));
        }
        Ok(())
    }
}

/// One blocking-pool hop per call, containing the entire implementation.
///
/// The engine calls [`Serdes::serialize`] and [`Serdes::deserialize`] at
/// every serialization point, passing a [`SerdesContext`] with the
/// operation's wire ID and execution ARN for deterministic file-path
/// resolution. Each call moves the complete synchronous path, including
/// JSON rendering or parsing, into a single
/// [`tokio::task::spawn_blocking`] task, so the executor thread never
/// touches the filesystem. A panic in the blocking work resumes unwinding
/// with its original payload.
///
/// There is no context-free fallback: both trait methods carry the
/// context, so there is no path on which `FileSystemSerdes` silently
/// declines to persist.
impl<T> Serdes<T> for FileSystemSerdes
where
    T: Serialize + DeserializeOwned + Send + 'static,
{
    fn serialize(
        &self,
        value: T,
        context: SerdesContext,
    ) -> impl Future<Output = Result<String, BoxError>> + Send {
        let this = self.clone();
        async move {
            crate::task::run_blocking(move || this.serialize_sync(&value, &context))
                .await?
                .into_value()
        }
    }

    fn deserialize(
        &self,
        wire: String,
        context: SerdesContext,
    ) -> impl Future<Output = Result<T, BoxError>> + Send {
        let this = self.clone();
        async move {
            crate::task::run_blocking(move || this.deserialize_sync(&wire, &context))
                .await?
                .into_value()
        }
    }
}

/// Error from filesystem serialization/deserialization operations.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::serdes::FileSystemSerdesError;
///
/// let err = FileSystemSerdesError::new("file not found: /mnt/data.json");
/// assert!(err.to_string().contains("file not found"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct FileSystemSerdesError {
    context: String,
    source: Option<crate::error::Source>,
}

impl FileSystemSerdesError {
    /// Creates a new filesystem serdes error from a description alone.
    #[must_use]
    pub fn new(context: impl Into<String>) -> Self {
        Self {
            context: context.into(),
            source: None,
        }
    }

    /// Creates a filesystem serdes error carrying the underlying failure
    /// as its source (internal). The context describes the operation that
    /// failed; the cause stays reachable through
    /// [`source()`](std::error::Error::source) rather than being
    /// formatted into the message.
    pub(crate) fn with_source(
        context: impl Into<String>,
        source: impl Into<crate::error::Source>,
    ) -> Self {
        Self {
            context: context.into(),
            source: Some(source.into()),
        }
    }
}

impl std::fmt::Display for FileSystemSerdesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        struct Frame<'a>(&'a str);
        impl std::fmt::Display for Frame<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "filesystem serdes error: {}", self.0)
            }
        }
        if f.alternate() {
            crate::error::write_chain(f, &Frame(&self.context), std::error::Error::source(self))
        } else {
            write!(f, "{}", Frame(&self.context))
        }
    }
}

impl std::error::Error for FileSystemSerdesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|s| s as &(dyn std::error::Error + 'static))
    }
}

/// Marks a serdes failure as transient.
///
/// A serdes returns this error to mark a failure as transient. The SDK
/// then ends the Lambda invocation, records nothing, and the service
/// invokes the function again. Any other serdes error is permanent (see
/// [Failures](self#failures)).
///
/// The SDK finds the marker anywhere in the returned error's
/// [`source()`](std::error::Error::source) chain, so a serdes may wrap it
/// in its own error type.
///
/// # Examples
///
/// ```
/// use aws_durable_execution_sdk::BoxError;
/// use aws_durable_execution_sdk::serdes::RetryableSerdesError;
///
/// fn read_blob() -> Result<String, BoxError> {
///     let io = std::io::Error::new(std::io::ErrorKind::TimedOut, "mount timed out");
///     Err(RetryableSerdesError::new(io).into())
/// }
///
/// let err = read_blob().unwrap_err();
/// assert_eq!(err.to_string(), "retryable serdes failure");
/// assert_eq!(format!("{err:#}"), "retryable serdes failure: mount timed out");
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct RetryableSerdesError {
    source: BoxError,
}

impl RetryableSerdesError {
    /// Wraps `source` as a transient serdes failure.
    #[must_use]
    pub fn new(source: impl Into<BoxError>) -> Self {
        Self {
            source: source.into(),
        }
    }
}

impl std::fmt::Display for RetryableSerdesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const FRAME: &str = "retryable serdes failure";
        if f.alternate() {
            crate::error::write_chain(f, &FRAME, std::error::Error::source(self))
        } else {
            f.write_str(FRAME)
        }
    }
}

impl std::error::Error for RetryableSerdesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.source)
    }
}

/// Returns `true` when `err` or any error in its `source()` chain is a
/// [`RetryableSerdesError`].
pub(crate) fn is_retryable_serdes_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(e) = current {
        if e.downcast_ref::<RetryableSerdesError>().is_some() {
            return true;
        }
        current = e.source();
    }
    false
}

/// Builds the error for a failed filesystem call of [`FileSystemSerdes`].
///
/// A filesystem call can fail for a transient reason, such as a full or
/// briefly unreachable mount, and a later invocation can succeed. So the
/// [`FileSystemSerdesError`] is marked with [`RetryableSerdesError`].
fn filesystem_call_failure(context: String, source: impl Into<crate::error::Source>) -> BoxError {
    Box::new(RetryableSerdesError::new(
        FileSystemSerdesError::with_source(context, source),
    ))
}

/// The envelope version this SDK writes and reads.
const ENVELOPE_VERSION: u64 = 1;

/// Builds the versioned inline envelope. `json_str` must be valid JSON
/// (it comes straight from `serde_json::to_string`).
fn inline_envelope(json_str: &str) -> String {
    format!(
        r#"{{"__aws_durable_serdes":{{"version":{ENVELOPE_VERSION},"kind":"inline"}},"value":{json_str}}}"#
    )
}

/// Builds the versioned file envelope around a path relative to
/// `base_path`, with `preview` (compact JSON object text) under the
/// `preview` key when it is given.
fn file_envelope(relative_path: &str, preview: Option<&str>) -> String {
    let escaped = json_escape_string(relative_path);
    match preview {
        Some(preview) => format!(
            r#"{{"__aws_durable_serdes":{{"version":{ENVELOPE_VERSION},"kind":"file"}},"file":"{escaped}","preview":{preview}}}"#
        ),
        None => format!(
            r#"{{"__aws_durable_serdes":{{"version":{ENVELOPE_VERSION},"kind":"file"}},"file":"{escaped}"}}"#
        ),
    }
}

/// Returns a filename suffix unique across concurrent writers: wall-clock
/// nanoseconds, the process ID, and a per-process counter.
///
/// Uniqueness of the payload file name is what makes committed files
/// immutable, no later `serialize` call can target the same path.
/// Upper bound on candidate-name collisions tolerated when publishing a
/// payload file. Each retry draws a fresh candidate name, so in practice
/// one retry resolves a collision; the bound only guards against a broken
/// suffix source producing the same name forever.
const MAX_PUBLISH_ATTEMPTS: u32 = 16;

/// Publishes `json_str` under `dir_path` as a new, unique, immutable file
/// and returns its file name.
///
/// [`unique_file_suffix`] alone cannot guarantee uniqueness across Lambda
/// execution environments sharing one EFS or S3 Files mount: distinct
/// processes can share a PID and counter value and can observe the same
/// clock reading. Uniqueness is therefore *enforced* by the filesystem,
/// not assumed from the name:
///
/// - the staging file is opened with `create_new`, so a colliding staging
///   path fails instead of truncating another writer's bytes in flight;
/// - the finished staging file is published via [`std::fs::hard_link`],
///   which, unlike `rename`, fails with `AlreadyExists` rather than
///   replacing an existing destination.
///
/// On either collision the attempt is discarded and retried with a fresh
/// candidate name, so a file an accepted checkpoint references is never
/// corrupted or overwritten.
fn publish_unique_payload_file(
    dir_path: &str,
    encoded_op: &str,
    json_str: &str,
    mut candidate_suffix: impl FnMut() -> String,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    use std::io::Write as _;

    for _ in 0..MAX_PUBLISH_ATTEMPTS {
        let file_name = format!("{encoded_op}-{}.json", candidate_suffix());
        let file_path = format!("{dir_path}/{file_name}");
        // The staging name carries its own independent suffix so writers
        // that collide on the candidate name still stage separately;
        // `create_new` backstops even that.
        let staging_path = format!("{file_path}.{}.tmp", unique_file_suffix());

        let mut staging = match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staging_path)
        {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(filesystem_call_failure(
                    format!("failed to write file '{staging_path}'"),
                    e,
                ));
            }
        };
        if let Err(e) = staging.write_all(json_str.as_bytes()) {
            drop(staging);
            let _ = std::fs::remove_file(&staging_path);
            return Err(filesystem_call_failure(
                format!("failed to write file '{staging_path}'"),
                e,
            ));
        }
        drop(staging);

        // No-clobber atomic publish. Whatever the outcome, the staging
        // file is no longer needed: the envelope never referenced it, so
        // leaving it behind is only clutter.
        let linked = std::fs::hard_link(&staging_path, &file_path);
        let _ = std::fs::remove_file(&staging_path);
        match linked {
            Ok(()) => return Ok(file_name),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => {
                return Err(filesystem_call_failure(
                    format!("failed to move file into place at '{file_path}'"),
                    e,
                ));
            }
        }
    }

    // A later invocation draws new candidate names, so it can succeed.
    Err(Box::new(RetryableSerdesError::new(
        FileSystemSerdesError::new(format!(
            "failed to publish a unique payload file under '{dir_path}' after {MAX_PUBLISH_ATTEMPTS} attempts"
        )),
    )))
}

fn unique_file_suffix() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{nanos:x}-{:x}-{count:x}", std::process::id())
}

/// Parsed components of a durable execution ARN.
struct DurableExecutionArnParts {
    function_name: String,
    execution_name: String,
    invocation_id: String,
}

/// Parses a durable execution ARN into its components.
///
/// Expected format:
/// `arn:<partition>:lambda:<region>:<account>:function:<fn>:<ver>/durable-execution/<exec>/<inv>`
fn parse_durable_execution_arn(arn: &str) -> Option<DurableExecutionArnParts> {
    // Split on the durable-execution marker.
    let (prefix, exec_suffix) = arn.split_once("/durable-execution/")?;

    // Extract function name from the ARN prefix.
    // Format: arn:...:function:<name>:<version>
    let function_name = prefix.rsplit(':').nth(1)?;
    if function_name.is_empty() {
        return None;
    }

    // Split the execution part: <executionName>/<invocationId>
    let (execution_name, invocation_id) = exec_suffix.split_once('/')?;

    Some(DurableExecutionArnParts {
        function_name: function_name.to_owned(),
        execution_name: execution_name.to_owned(),
        invocation_id: invocation_id.to_owned(),
    })
}

/// Percent-encodes a string for filesystem-safe use (all non-unreserved
/// characters).
fn percent_encode(input: &str) -> String {
    let mut encoded = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

/// Encodes a path segment using the specified encoding.
///
/// For [`FileSystemPathEncoding::Uri`], this additionally ensures that the
/// result is never `.` or `..`: those survive standard percent-encoding
/// because `.` is in the unreserved set, but they form traversal components
/// when used as path segments.
fn encode_segment(value: &str, encoding: FileSystemPathEncoding) -> String {
    match encoding {
        FileSystemPathEncoding::Hash => sha256_hex(value),
        FileSystemPathEncoding::Uri => {
            let encoded = percent_encode(value);
            // A segment that resolves to "." or ".." is unsafe as a directory
            // component: encode the leading dot to neutralize it.
            if encoded == "." || encoded == ".." {
                format!("%2E{}", &encoded[1..])
            } else {
                encoded
            }
        }
    }
}

/// Computes the SHA-256 hex digest of a string.
fn sha256_hex(input: &str) -> String {
    use sha2::Digest;
    let hash = sha2::Sha256::digest(input.as_bytes());
    // Convert to hex string manually (no hex crate dependency).
    let mut hex = String::with_capacity(64);
    for byte in hash {
        use std::fmt::Write;
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Escapes a string for embedding as a JSON string value (without
/// surrounding quotes). Escapes backslash and double-quote characters
/// to produce valid JSON when interpolated into `"..."`.
fn json_escape_string(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            c => escaped.push(c),
        }
    }
    escaped
}

/// Lexically resolves `.` and `..` in a path, collapsing traversals without
/// touching the filesystem. This is used for the defense-in-depth check before
/// the directory is actually created.
fn path_clean(path: &str) -> String {
    use std::path::{Component, Path};
    let mut components: Vec<&std::ffi::OsStr> = Vec::new();
    let p = Path::new(path);
    let mut has_root = false;
    for component in p.components() {
        match component {
            Component::RootDir => {
                has_root = true;
                components.clear();
            }
            Component::CurDir => {}
            Component::ParentDir => {
                components.pop();
            }
            Component::Normal(c) => {
                components.push(c);
            }
            Component::Prefix(prefix) => {
                // Windows prefix handling: unlikely but safe.
                components.clear();
                components.push(prefix.as_os_str());
            }
        }
    }
    let joined: std::path::PathBuf = components.iter().collect();
    if has_root {
        format!("/{}", joined.to_string_lossy())
    } else {
        joined.to_string_lossy().to_string()
    }
}

/// Test-only serdes shared by the operation-path equivalence tests in
/// `step`, `callback`, and `map_parallel`.
///
/// The point of the shared types is that ONE `Serdes` implementation must
/// behave identically on every operation path, step results, invoke payloads,
/// callback payloads, child results, and map/parallel item and batch results,
/// now that all of them hand the serdes the operation's typed value directly.
#[cfg(test)]
pub(crate) mod test_support {
    use super::{PayloadSerializer, Serdes, SerdesContext};
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use std::sync::{Arc, Mutex};

    type BoxError = Box<dyn std::error::Error + Send + Sync>;

    /// A serdes whose wire form is deliberately NOT JSON: the compact JSON
    /// rendering of the value is hex-encoded behind a `HEX1:` marker.
    ///
    /// Two properties make this useful as a probe:
    ///
    /// 1. It receives the operation's typed value directly, so it exercises
    ///    the generic (blanket-`impl`) shape a type-agnostic custom serdes
    ///    uses.
    /// 2. Plain `serde_json` cannot parse a `HEX1:`-prefixed payload, so a
    ///    successful round-trip proves the transform was actually applied and
    ///    reversed rather than incidentally bypassed by a JSON-only path.
    #[derive(Debug)]
    pub(crate) struct HexEnvelopeSerdes;

    impl<T> Serdes<T> for HexEnvelopeSerdes
    where
        T: Serialize + DeserializeOwned + Send + 'static,
    {
        // reason: exercises the async-fn impl form user code writes
        #[expect(clippy::unused_async_trait_impl)]
        async fn serialize(&self, value: T, _context: SerdesContext) -> Result<String, BoxError> {
            Ok(hex_envelope(&serde_json::to_string(&value)?))
        }

        // reason: exercises the async-fn impl form user code writes
        #[expect(clippy::unused_async_trait_impl)]
        async fn deserialize(&self, wire: String, _context: SerdesContext) -> Result<T, BoxError> {
            Ok(serde_json::from_str(&hex_decode(&wire)?)?)
        }
    }

    /// Returns the exact wire form `HexEnvelopeSerdes` produces for a JSON
    /// string, so tests can assert on the stored payload.
    pub(crate) fn hex_envelope(json_str: &str) -> String {
        use std::fmt::Write;
        let mut out = String::with_capacity(5 + json_str.len() * 2);
        out.push_str("HEX1:");
        for byte in json_str.as_bytes() {
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    /// Returns the wire form `HexEnvelopeSerdes` produces for a value, i.e.
    /// the hex envelope of the value's compact JSON rendering.
    pub(crate) fn hex_envelope_of(value: &serde_json::Value) -> String {
        hex_envelope(&value.to_string())
    }

    /// Reverses [`hex_envelope`], erroring on anything that did not go
    /// through the transform.
    fn hex_decode(payload: &str) -> Result<String, BoxError> {
        let hex = payload
            .strip_prefix("HEX1:")
            .ok_or_else(|| -> BoxError { "missing HEX1: marker".into() })?;
        if hex.len() % 2 != 0 {
            return Err("odd-length hex body".into());
        }
        let mut bytes = Vec::with_capacity(hex.len() / 2);
        for pair in hex.as_bytes().chunks(2) {
            let s = std::str::from_utf8(pair)?;
            bytes.push(u8::from_str_radix(s, 16)?);
        }
        Ok(String::from_utf8(bytes)?)
    }

    /// A `HexEnvelopeSerdes` that also records every value the engine hands it.
    ///
    /// Where `HexEnvelopeSerdes` pins the wire form a path *produces*, this
    /// pins the shape a path *provides*: the JSON rendering of the typed value
    /// passed to [`Serdes::serialize`] and of the value returned from
    /// [`Serdes::deserialize`] (recorded as parsed [`serde_json::Value`]s for
    /// order-insensitive assertions). It keeps the non-JSON hex wire form, so
    /// a path that bypassed the transform would fail rather than quietly pass.
    ///
    /// Cloning shares the recording buffers, so a clone can be attached to an
    /// operation while the original is inspected.
    #[derive(Debug, Clone, Default)]
    pub(crate) struct RecordingSerdes {
        serialize_inputs: Arc<Mutex<Vec<serde_json::Value>>>,
        deserialize_outputs: Arc<Mutex<Vec<serde_json::Value>>>,
    }

    impl RecordingSerdes {
        pub(crate) fn new() -> Self {
            Self::default()
        }

        /// Every value handed to [`Serdes::serialize`], in call order.
        pub(crate) fn serialize_inputs(&self) -> Vec<serde_json::Value> {
            self.serialize_inputs
                .lock()
                .map(|seen| seen.clone())
                .unwrap_or_default()
        }

        /// The distinct values handed to [`Serdes::serialize`], first-seen
        /// order preserved (`serde_json::Value` is not `Ord`, so this cannot
        /// sort-then-dedup).
        pub(crate) fn distinct_serialize_inputs(&self) -> Vec<serde_json::Value> {
            let mut distinct: Vec<serde_json::Value> = Vec::new();
            for value in self.serialize_inputs() {
                if !distinct.contains(&value) {
                    distinct.push(value);
                }
            }
            distinct
        }

        /// Every value returned from [`Serdes::deserialize`], in call order.
        pub(crate) fn deserialize_outputs(&self) -> Vec<serde_json::Value> {
            self.deserialize_outputs
                .lock()
                .map(|seen| seen.clone())
                .unwrap_or_default()
        }
    }

    impl<T> Serdes<T> for RecordingSerdes
    where
        T: Serialize + DeserializeOwned + Send + 'static,
    {
        // reason: exercises the async-fn impl form user code writes
        #[expect(clippy::unused_async_trait_impl)]
        async fn serialize(&self, value: T, _context: SerdesContext) -> Result<String, BoxError> {
            let json = serde_json::to_string(&value)?;
            if let Ok(mut seen) = self.serialize_inputs.lock() {
                seen.push(serde_json::from_str(&json)?);
            }
            Ok(hex_envelope(&json))
        }

        // reason: exercises the async-fn impl form user code writes
        #[expect(clippy::unused_async_trait_impl)]
        async fn deserialize(&self, wire: String, _context: SerdesContext) -> Result<T, BoxError> {
            let json = hex_decode(&wire)?;
            if let Ok(mut seen) = self.deserialize_outputs.lock() {
                seen.push(serde_json::from_str(&json)?);
            }
            Ok(serde_json::from_str(&json)?)
        }
    }

    impl PayloadSerializer for RecordingSerdes {
        // reason: exercises the async-fn impl form user code writes
        #[expect(clippy::unused_async_trait_impl)]
        async fn serialize_payload<T>(
            &self,
            value: T,
            _context: SerdesContext,
        ) -> Result<String, BoxError>
        where
            T: Serialize + Send + 'static,
        {
            let json = serde_json::to_string(&value)?;
            if let Ok(mut seen) = self.serialize_inputs.lock() {
                seen.push(serde_json::from_str(&json)?);
            }
            Ok(hex_envelope(&json))
        }
    }
}

#[cfg(test)]
#[expect(clippy::indexing_slicing)] // reason: test code with known-good structures
mod tests {
    use super::*;

    /// A type that implements `Serialize` and no `Deserialize`.
    #[derive(Serialize)]
    struct SerializeOnly {
        amount: u32,
    }

    /// `JsonSerdes`'s payload serializer writes the bytes its
    /// `Serdes::serialize` writes, and encodes a value whose type implements
    /// only `Serialize`.
    #[tokio::test]
    async fn json_payload_serializer_matches_json_serdes() {
        let context = SerdesContext::new("invoke-1", "arn:test");
        let value = serde_json::json!({"b": [1, 2], "a": "x"});
        let payload = JsonSerdes
            .serialize_payload(value.clone(), context.clone())
            .await
            .unwrap();
        let serdes = Serdes::serialize(&JsonSerdes, value, context.clone())
            .await
            .unwrap();
        assert_eq!(payload, serdes);

        let only = JsonSerdes
            .serialize_payload(SerializeOnly { amount: 100 }, context)
            .await
            .unwrap();
        assert_eq!(only, r#"{"amount":100}"#);
    }

    /// `Arc<S>` forwards `serialize_payload` to `S`.
    #[tokio::test]
    async fn arc_forwards_payload_serializer() {
        let context = SerdesContext::new("invoke-1", "arn:test");
        let shared = std::sync::Arc::new(JsonSerdes);
        let forwarded = shared
            .serialize_payload(SerializeOnly { amount: 7 }, context.clone())
            .await
            .unwrap();
        let direct = JsonSerdes
            .serialize_payload(SerializeOnly { amount: 7 }, context)
            .await
            .unwrap();
        assert_eq!(forwarded, direct);
    }

    #[test]
    fn percent_encode_basic() {
        assert_eq!(percent_encode("hello"), "hello");
        assert_eq!(percent_encode("a/b:c"), "a%2Fb%3Ac");
        assert_eq!(percent_encode("step-1"), "step-1");
    }

    #[test]
    fn sha256_hex_known_answer() {
        // SHA-256("hello") = 2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824
        assert_eq!(
            sha256_hex("hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn parse_valid_durable_execution_arn() {
        let arn = "arn:aws:lambda:us-east-1:123456789012:function:my-fn:1/durable-execution/exec-abc/inv-123";
        let parts = parse_durable_execution_arn(arn).expect("should parse");
        assert_eq!(parts.function_name, "my-fn");
        assert_eq!(parts.execution_name, "exec-abc");
        assert_eq!(parts.invocation_id, "inv-123");
    }

    #[test]
    fn parse_invalid_arn_returns_none() {
        assert!(parse_durable_execution_arn("not-an-arn").is_none());
        assert!(
            parse_durable_execution_arn("arn:aws:lambda:us-east-1:123:function:fn:1").is_none()
        );
    }

    /// Counts the regular files under `dir`, recursively.
    fn count_files(dir: &std::path::Path) -> usize {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        entries
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() { count_files(&path) } else { 1 }
            })
            .sum()
    }

    /// A context whose ARN `FileSystemSerdes` resolves to a directory.
    fn fs_context() -> SerdesContext {
        SerdesContext::new(
            "step-1".to_owned(),
            "arn:aws:lambda:us-east-1:123:function:my-fn:1/durable-execution/exec-1/inv-1"
                .to_owned(),
        )
    }

    /// A write that an aborted operation started is counted on the
    /// invocation, so the invocation's wait for idle returns only once the
    /// payload file exists.
    #[test]
    // reason: the test occupies the only blocking thread on purpose, so the
    // write it starts stays queued.
    #[expect(clippy::disallowed_methods)]
    fn dropped_filesystem_serdes_write_finishes_before_idle() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_dropped_write");
        let _ = std::fs::remove_dir_all(&tmp);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let (release, wait_for_release) = std::sync::mpsc::channel::<()>();
            let occupier = tokio::task::spawn_blocking(move || {
                let _ = wait_for_release.recv();
            });
            let coordinator = crate::coordinator::InvocationCoordinator::new();
            let tasks = std::sync::Arc::clone(coordinator.tasks());
            let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
            let mut write = Box::pin(Serdes::<serde_json::Value>::serialize(
                &serdes,
                serde_json::json!({"value": 1}),
                fs_context(),
            ));
            let polled = crate::task::test_support::with_current_coordinator(&coordinator, || {
                write
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            });
            assert!(
                polled.is_pending(),
                "the write waits for the blocking thread"
            );
            drop(write);
            assert_eq!(tasks.live(), 1, "the queued write is counted");
            release.send(()).expect("the occupier waits");
            occupier.await.expect("the occupier returns");
            tasks.wait_idle().await;
            assert_eq!(tasks.live(), 0);
        });
        assert_eq!(count_files(&tmp), 1, "the payload file was written");
        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// Without a Tokio runtime, `FileSystemSerdes` returns an error that
    /// is not marked retryable, and does not panic.
    #[test]
    fn filesystem_serdes_without_runtime_is_unmarked() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_no_runtime");
        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let polled = crate::task::test_support::poll_once_without_runtime(move || async move {
            Serdes::<serde_json::Value>::serialize(&serdes, serde_json::json!(1), fs_context())
                .await
        });
        let std::task::Poll::Ready(Err(err)) = polled else {
            unreachable!("expected an immediate error, got {polled:?}");
        };
        assert!(
            !is_retryable_serdes_error(err.as_ref()),
            "a missing runtime is not a transient failure: {err}"
        );
        assert_eq!(err.to_string(), crate::task::NO_RUNTIME_MESSAGE);
    }

    /// A panic in the blocking work resumes on the awaiting task with its
    /// original payload, and writes no file.
    #[tokio::test]
    // reason: the test awaits the serdes on its own task so the resumed
    // panic is observable as that task's `JoinError`.
    #[expect(clippy::disallowed_methods)]
    async fn filesystem_serdes_blocking_panic_resumes_payload() {
        #[derive(serde::Deserialize)]
        struct PanicsOnSerialize;
        impl Serialize for PanicsOnSerialize {
            #[expect(clippy::panic)] // reason: the panic under test
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                panic!("blocking boom")
            }
        }

        let tmp = std::env::temp_dir().join("fs_serdes_test_blocking_panic");
        let _ = std::fs::remove_dir_all(&tmp);
        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let join_err = tokio::spawn(async move {
            Serdes::<PanicsOnSerialize>::serialize(&serdes, PanicsOnSerialize, fs_context()).await
        })
        .await
        .expect_err("the blocking panic resumes on the awaiting task");
        assert!(join_err.is_panic(), "a panic, not a cancellation");
        let payload = join_err.into_panic();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"blocking boom"));
        assert_eq!(count_files(&tmp), 0, "no payload file was written");
    }

    #[test]
    fn filesystem_serdes_always_mode_round_trip() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_always");
        let _ = std::fs::remove_dir_all(&tmp);

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1".to_owned(),
            "arn:aws:lambda:us-east-1:123:function:my-fn:1/durable-execution/exec-1/inv-1"
                .to_owned(),
        );

        let input = serde_json::json!({"value": 42, "name": "test"});
        let envelope = serdes
            .serialize_sync(&input, &ctx)
            .expect("serialize should succeed");

        // Envelope should be a file pointer
        assert!(envelope.contains(r#""file""#), "envelope: {envelope}");
        assert!(!envelope.contains(r#""data""#), "envelope: {envelope}");

        // Deserialize should return the original value
        let output = serdes
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .expect("deserialize should succeed");
        assert_eq!(output, input);

        // Clean up
        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// ISSUE #46: candidate file names are not trusted to be unique:
    /// across Lambda environments sharing EFS/S3 Files, two writers can
    /// draw the same PID, counter, and clock reading. When their candidate
    /// names collide, publication must not clobber the already-published
    /// file (which an accepted checkpoint may reference); the loser must
    /// retry under a fresh name.
    #[test]
    fn publish_never_clobbers_on_candidate_name_collision() {
        let tmp = std::env::temp_dir().join(format!(
            "fs_serdes_publish_collision_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos()
        ));
        std::fs::create_dir_all(&tmp).expect("create temp dir");
        let dir = tmp.to_string_lossy().into_owned();

        // Writer A publishes under candidate suffix "dup".
        let name_a = publish_unique_payload_file(&dir, "op", r#""writer-a""#, || "dup".to_owned())
            .expect("writer A publishes");
        assert_eq!(name_a, "op-dup.json");

        // Writer B draws the SAME candidate suffix first, then a fresh one.
        let mut draws = vec!["fresh".to_owned(), "dup".to_owned()];
        let name_b = publish_unique_payload_file(&dir, "op", r#""writer-b""#, move || {
            draws.pop().expect("enough draws")
        })
        .expect("writer B retries under a fresh name");
        assert_eq!(name_b, "op-fresh.json");

        // The collision did not corrupt or replace writer A's file.
        assert_eq!(
            std::fs::read_to_string(tmp.join("op-dup.json")).expect("read A"),
            r#""writer-a""#,
            "an existing published file must never be overwritten"
        );
        assert_eq!(
            std::fs::read_to_string(tmp.join("op-fresh.json")).expect("read B"),
            r#""writer-b""#
        );

        // A suffix source stuck on a taken name errors out instead of
        // clobbering, and leaves the published file untouched.
        let err = publish_unique_payload_file(&dir, "op", r#""writer-c""#, || "dup".to_owned())
            .expect_err("exhausted retries must fail");
        // A later invocation draws new names, so the failure is marked
        // transient; the message is in the chain below the marker.
        assert!(is_retryable_serdes_error(&*err), "got: {err:#}");
        let message = crate::error::chain_string(&*err);
        assert!(message.contains("attempts"), "got: {message}");
        assert_eq!(
            std::fs::read_to_string(tmp.join("op-dup.json")).expect("read A again"),
            r#""writer-a""#
        );

        // No staging litter left behind.
        let leftovers: Vec<_> = std::fs::read_dir(&tmp)
            .expect("list dir")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "staging files leaked: {leftovers:?}");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn filesystem_serdes_overflow_mode_small_inline() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_overflow_small");
        let _ = std::fs::remove_dir_all(&tmp);

        let config = FileSystemSerdesConfig::builder()
            .storage_mode(FileSystemSerdesMode::Overflow)
            .overflow_threshold_bytes(1024)
            .build();
        let serdes = FileSystemSerdes::with_config(tmp.to_string_lossy().to_string(), config);
        let ctx = SerdesContext::new(
            "step-2".to_owned(),
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e/i".to_owned(),
        );

        let small = serde_json::json!({"x": 1});
        let envelope = serdes
            .serialize_sync(&small, &ctx)
            .expect("serialize should succeed");

        // Small value should be inline, under the versioned marker
        assert!(
            envelope.contains(r#""__aws_durable_serdes""#),
            "envelope: {envelope}"
        );
        assert!(envelope.contains(r#""value""#), "envelope: {envelope}");
        assert!(!envelope.contains(r#""file""#), "envelope: {envelope}");

        // Deserialize returns the original
        let output = serdes
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .expect("deserialize should succeed");
        assert_eq!(output, small);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn filesystem_serdes_overflow_mode_large_to_file() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_overflow_large");
        let _ = std::fs::remove_dir_all(&tmp);

        let config = FileSystemSerdesConfig::builder()
            .storage_mode(FileSystemSerdesMode::Overflow)
            .overflow_threshold_bytes(50) // Low threshold for testing
            .build();
        let serdes = FileSystemSerdes::with_config(tmp.to_string_lossy().to_string(), config);
        let ctx = SerdesContext::new(
            "step-3".to_owned(),
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e/i".to_owned(),
        );

        // This will exceed the 50-byte threshold once wrapped in the versioned inline envelope.
        let large =
            serde_json::json!({"big": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"});
        let envelope = serdes
            .serialize_sync(&large, &ctx)
            .expect("serialize should succeed");

        // Large value should overflow to file
        assert!(envelope.contains(r#""file""#), "envelope: {envelope}");

        // Deserialize reads from file
        let output = serdes
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .expect("deserialize should succeed");
        assert_eq!(output, large);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn filesystem_serdes_hash_encoding() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_hash");
        let _ = std::fs::remove_dir_all(&tmp);

        let config = FileSystemSerdesConfig::builder()
            .path_encoding(FileSystemPathEncoding::Hash)
            .build();
        let serdes = FileSystemSerdes::with_config(tmp.to_string_lossy().to_string(), config);
        let ctx = SerdesContext::new(
            "step/with:special".to_owned(),
            "some-weird-arn/with/slashes".to_owned(),
        );

        let value = serde_json::json!("hello");
        let envelope = serdes
            .serialize_sync(&value, &ctx)
            .expect("serialize should succeed");

        // File path should use SHA-256 hashes (64 hex chars)
        let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
        let file_path = parsed.get("file").and_then(|v| v.as_str()).unwrap();
        // The directory segment should be a 64-char hex hash
        let segments: Vec<&str> = file_path.split('/').collect();
        let dir_segment = segments.get(segments.len() - 2).unwrap();
        assert_eq!(dir_segment.len(), 64, "dir hash: {dir_segment}");

        // Round-trip
        let output = serdes
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .expect("deserialize should succeed");
        assert_eq!(output, value);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn filesystem_serdes_error_on_missing_file() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_missing_file");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new("x".to_owned(), "y".to_owned());

        // Versioned envelope naming a file that does not exist under base.
        let envelope = file_envelope("does-not-exist.json", None);
        let result = serdes.deserialize_sync::<serde_json::Value>(&envelope, &ctx);
        assert!(result.is_err());
        let err_msg = crate::error::chain_string(&*result.unwrap_err());
        assert!(err_msg.contains("failed to resolve file"), "err: {err_msg}");

        // An unversioned envelope naming a missing file under base fails
        // the same way.
        let unversioned = format!(
            r#"{{"file":"{}/does-not-exist.json"}}"#,
            tmp.to_string_lossy()
        );
        let result = serdes.deserialize_sync::<serde_json::Value>(&unversioned, &ctx);
        assert!(result.is_err());
        let err_msg = crate::error::chain_string(&*result.unwrap_err());
        assert!(err_msg.contains("failed to resolve file"), "err: {err_msg}");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn filesystem_serdes_pointer_format_stability() {
        // Verify the envelope format is stable for wire compatibility
        let tmp = std::env::temp_dir().join("fs_serdes_test_format");
        let _ = std::fs::remove_dir_all(&tmp);

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "op-1".to_owned(),
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/exec/inv".to_owned(),
        );

        let envelope = serdes
            .serialize_sync(&serde_json::json!(42), &ctx)
            .expect("serialize");

        // Parse the envelope and verify its structure
        let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
        assert!(parsed.is_object());
        assert!(parsed.get("file").is_some());
        assert!(parsed.get("file").unwrap().is_string());
        // Path should end with .json (we control the extension, always lowercase)
        let path = parsed.get("file").and_then(|v| v.as_str()).unwrap();
        #[expect(clippy::case_sensitive_file_extension_comparisons)]
        // reason: we generate the extension; always lowercase
        let has_json_ext = path.ends_with(".json");
        assert!(has_json_ext, "path: {path}");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn filesystem_serdes_uri_encoding_dir_structure() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_uri_dir");
        let _ = std::fs::remove_dir_all(&tmp);

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1".to_owned(),
            "arn:aws:lambda:us-west-2:999:function:my-function:42/durable-execution/my-exec/my-inv"
                .to_owned(),
        );

        let envelope = serdes
            .serialize_sync(&serde_json::json!("data"), &ctx)
            .expect("serialize");
        let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
        let path = parsed.get("file").and_then(|v| v.as_str()).unwrap();

        // URI mode: functionName/executionName/invocationId/opId-<unique>.json,
        // relative to base_path.
        assert!(
            !std::path::Path::new(path).is_absolute(),
            "path must be relative to base_path: {path}"
        );
        assert!(path.starts_with("my-function/"), "path: {path}");
        assert!(path.contains("my-exec"), "path: {path}");
        assert!(path.contains("my-inv"), "path: {path}");
        // The file name keeps the operation ID prefix but carries a unique
        // suffix, so a retried attempt never reuses the same path.
        let file_name = path.rsplit('/').next().unwrap();
        assert!(file_name.starts_with("step-1-"), "file name: {file_name}");
        #[expect(clippy::case_sensitive_file_extension_comparisons)]
        // reason: we generate the extension; always lowercase
        let correct_suffix = file_name.ends_with(".json");
        assert!(correct_suffix, "file name: {file_name}");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// The JS and Python SDKs write `{"data":"<serialized JSON>"}`: the
    /// `data` field is a JSON string holding the value's serialized JSON.
    #[test]
    fn deserialize_reads_js_python_inline_data_envelopes() {
        let serdes = FileSystemSerdes::new("/unused");
        let ctx = SerdesContext::new("op", "arn:test");

        let object = serdes
            .deserialize_sync::<serde_json::Value>(r#"{"data":"{\"value\":42}"}"#, &ctx)
            .expect("an object in a data envelope decodes");
        assert_eq!(object, serde_json::json!({"value": 42}));

        let string = serdes
            .deserialize_sync::<serde_json::Value>(r#"{"data":"\"hello\""}"#, &ctx)
            .expect("a string in a data envelope decodes");
        assert_eq!(string, serde_json::json!("hello"));
    }

    /// No SDK writes an unquoted `{"data":<JSON>}` or a `{"raw":...}`
    /// envelope, so both are rejected, as is an object with neither
    /// `file` nor `data`.
    #[test]
    fn deserialize_rejects_rust_only_inline_envelopes() {
        let serdes = FileSystemSerdes::new("/unused");
        let ctx = SerdesContext::new("op", "arn:test");

        let unquoted = serdes
            .deserialize_sync::<serde_json::Value>(r#"{"data":{"value":42}}"#, &ctx)
            .expect_err("an unquoted data envelope is rejected");
        assert!(
            crate::error::chain_string(&*unquoted).contains("invalid envelope JSON"),
            "{unquoted}"
        );

        for envelope in [r#"{"raw":"not json at all"}"#, r#"{"value":42}"#] {
            let err = serdes
                .deserialize_sync::<serde_json::Value>(envelope, &ctx)
                .expect_err("the envelope is rejected");
            assert!(
                crate::error::chain_string(&*err).contains(
                    "envelope carries no '__aws_durable_serdes' marker and no unversioned 'file' or 'data' field"
                ),
                "{envelope}: {err}"
            );
        }
    }

    /// Overflow mode writes a bare string as a versioned inline envelope,
    /// and reads it back.
    #[test]
    fn overflow_mode_never_writes_raw_envelope() {
        let tmp = std::env::temp_dir().join("fs_serdes_test_no_raw");
        let _ = std::fs::remove_dir_all(&tmp);

        let config = FileSystemSerdesConfig::builder()
            .storage_mode(FileSystemSerdesMode::Overflow)
            .overflow_threshold_bytes(4096)
            .build();
        let serdes = FileSystemSerdes::with_config(tmp.to_string_lossy().to_string(), config);
        let ctx = SerdesContext::new("op", "arn:test");

        // A bare string is stored inline under the versioned marker.
        let value = serde_json::json!("plain text");
        let envelope = serdes.serialize_sync(&value, &ctx).expect("serialize");
        assert_eq!(
            envelope,
            r#"{"__aws_durable_serdes":{"version":1,"kind":"inline"},"value":"plain text"}"#
        );
        assert_eq!(
            serdes
                .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
                .expect("deserialize"),
            value
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn filesystem_serdes_replay_reads_back() {
        // Simulate the full replay scenario: serialize, then deserialize
        // from a fresh instance (as if in a new Lambda invocation).
        let tmp = std::env::temp_dir().join("fs_serdes_test_replay");
        let _ = std::fs::remove_dir_all(&tmp);
        let base = tmp.to_string_lossy().to_string();

        let ctx = SerdesContext::new(
            "replay-op".to_owned(),
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e1/i1".to_owned(),
        );

        // First invocation: serialize
        let serdes1 = FileSystemSerdes::new(base.clone());
        let input = serde_json::json!({"items": [1, 2, 3]});
        let envelope = serdes1.serialize_sync(&input, &ctx).expect("serialize");

        // Second invocation (replay): deserialize from a fresh instance
        let serdes2 = FileSystemSerdes::new(base);
        let output = serdes2
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .expect("deserialize on replay");
        assert_eq!(output, input);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn json_escape_string_handles_special_chars() {
        // Verify the helper escapes backslash, quote, and control chars
        assert_eq!(json_escape_string(r#"a\b"c"#), r#"a\\b\"c"#);
        assert_eq!(json_escape_string("line\nnewline"), r"line\nnewline");
        assert_eq!(json_escape_string("tab\there"), r"tab\there");
        // No special chars: unchanged
        assert_eq!(
            json_escape_string("/mnt/efs/data.json"),
            "/mnt/efs/data.json"
        );
    }

    #[test]
    fn filesystem_serdes_envelope_with_special_path_chars() {
        // Verify envelopes with paths containing characters that need
        // JSON escaping produce valid JSON that round-trips correctly.
        let tmp = std::env::temp_dir().join("fs_serdes_test_escape");
        let _ = std::fs::remove_dir_all(&tmp);

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1".to_owned(),
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/exec/inv".to_owned(),
        );

        let input = serde_json::json!({"value": "test"});
        let envelope = serdes
            .serialize_sync(&input, &ctx)
            .expect("serialize should succeed");

        // The envelope must be valid JSON
        let parsed: serde_json::Value =
            serde_json::from_str(&envelope).expect("envelope must be valid JSON");
        assert!(parsed.get("file").is_some());

        // And round-trips back
        let output = serdes
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .expect("deserialize should succeed");
        assert_eq!(output, input);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    // Engine-wiring tests: the generic async trait drives the file path

    /// `Serdes::serialize` on `FileSystemSerdes` activates the context-aware
    /// file-writing path (the engine code path) through one blocking task.
    #[tokio::test]
    async fn serialize_via_trait_writes_file() {
        let tmp = std::env::temp_dir().join("fs_serdes_trait_ctx_ser");
        let _ = std::fs::remove_dir_all(&tmp);
        let base = tmp.to_string_lossy().to_string();

        let serdes = FileSystemSerdes::new(base.clone());
        let ctx = SerdesContext::new(
            "step-result-1",
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/exec-1/inv-1",
        );

        let input = serde_json::json!({"total": 42});
        let envelope = serdes
            .serialize(input, ctx)
            .await
            .expect("Serdes::serialize should succeed");

        // The envelope must be a file pointer.
        assert!(
            envelope.contains("\"file\""),
            "envelope should be a file pointer: {envelope}"
        );
        assert!(
            !envelope.contains("\"data\""),
            "ALWAYS mode should write to file"
        );

        // The file must exist at the expected path.
        let expected_dir = format!("{base}/fn/exec-1/inv-1");
        assert!(
            std::path::Path::new(&expected_dir).exists(),
            "execution dir should be created: {expected_dir}"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// `Serdes::deserialize` on `FileSystemSerdes` reads back what
    /// `Serdes::serialize` wrote, through the same generic trait surface.
    #[tokio::test]
    async fn deserialize_via_trait_reads_file() {
        let tmp = std::env::temp_dir().join("fs_serdes_trait_ctx_deser");
        let _ = std::fs::remove_dir_all(&tmp);
        let base = tmp.to_string_lossy().to_string();

        let serdes = FileSystemSerdes::new(base.clone());
        let ctx = SerdesContext::new(
            "op-deser-1",
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/exec-1/inv-1",
        );

        // Write via the trait.
        let input = serde_json::json!({"key": "value"});
        let envelope = serdes
            .serialize(input.clone(), ctx.clone())
            .await
            .expect("serialize");

        // Read back via the trait (same instance).
        let output: serde_json::Value = serdes
            .deserialize(envelope, ctx)
            .await
            .expect("Serdes::deserialize should succeed");
        assert_eq!(output, input);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// The shared probe serdes must be a valid `Serdes` while implementing
    /// only the two value methods, and its transform must be exactly
    /// reversible. It is the fixture the operation-path equivalence tests
    /// depend on, so it gets its own round-trip check.
    #[tokio::test]
    async fn hex_envelope_probe_serdes_round_trips() {
        use super::test_support::{HexEnvelopeSerdes, hex_envelope_of};

        let ctx = SerdesContext::new("op-1", "arn:test");

        let value = serde_json::json!({"label": "a\"b\\c\nd ☃", "nested": [[1, -2], []]});
        let wire = HexEnvelopeSerdes
            .serialize(value.clone(), ctx.clone())
            .await
            .expect("serialize");
        assert_eq!(wire, hex_envelope_of(&value));
        // The wire form must not be parseable as JSON; that is what makes it
        // a useful probe for "was the transform actually applied?".
        assert!(serde_json::from_str::<serde_json::Value>(&wire).is_err());

        let back: serde_json::Value = HexEnvelopeSerdes
            .deserialize(wire, ctx.clone())
            .await
            .expect("deserialize");
        assert_eq!(back, value);

        // A payload that never went through the transform must be rejected
        // rather than silently passed through.
        assert!(
            Serdes::<serde_json::Value>::deserialize(&HexEnvelopeSerdes, value.to_string(), ctx)
                .await
                .is_err()
        );
    }

    /// `PassthroughSerdes` returns its input unchanged in both directions,
    /// also when the input is not JSON.
    #[tokio::test]
    async fn passthrough_serdes_is_identity() {
        let ctx = SerdesContext::new("op-1", "arn:test");
        let wire = PassthroughSerdes
            .serialize("approved".to_owned(), ctx.clone())
            .await
            .expect("serialize");
        assert_eq!(wire, "approved");
        let back = PassthroughSerdes
            .deserialize("not json {".to_owned(), ctx)
            .await
            .expect("deserialize");
        assert_eq!(back, "not json {");
    }

    /// `JsonSerdes` behaves exactly like plain `serde_json`: compact
    /// rendering out, JSON parse in.
    #[tokio::test]
    async fn json_serdes_is_plain_json() {
        let ctx = SerdesContext::new("op-1", "arn:test");

        let value = serde_json::json!({"a": [1, "two"], "b": null});
        let wire = JsonSerdes
            .serialize(value.clone(), ctx.clone())
            .await
            .expect("serialize");
        assert_eq!(wire, value.to_string());
        let back: serde_json::Value = JsonSerdes
            .deserialize(wire, ctx)
            .await
            .expect("deserialize");
        assert_eq!(back, value);
    }

    /// A custom `Serdes` receives the operation's actual typed value: a
    /// `String` value arrives as `String`, with no JSON quoting to strip.
    #[tokio::test]
    async fn custom_serdes_receives_the_typed_value() {
        struct UpperSerdes;

        impl Serdes<String> for UpperSerdes {
            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn serialize(
                &self,
                value: String,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(value.to_uppercase())
            }

            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn deserialize(
                &self,
                wire: String,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(wire.to_lowercase())
            }
        }

        let ctx = SerdesContext::new("op-1", "arn:test");

        let wire = UpperSerdes
            .serialize("hello".to_owned(), ctx.clone())
            .await
            .expect("serialize");
        assert_eq!(wire, "HELLO");

        let back = UpperSerdes
            .deserialize("WORLD".to_owned(), ctx)
            .await
            .expect("deserialize");
        assert_eq!(back, "world");
    }

    /// `7i128 << 100` survives a custom-serdes round trip: the serdes
    /// receives the real `i128`, a value no `serde_json::Value` intermediary
    /// could represent (it exceeds both the `i64` and `u64` ranges).
    #[tokio::test]
    async fn i128_survives_custom_serdes_round_trip() {
        struct DecimalSerdes;

        impl Serdes<i128> for DecimalSerdes {
            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn serialize(
                &self,
                value: i128,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(value.to_string())
            }

            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn deserialize(
                &self,
                wire: String,
                _context: SerdesContext,
            ) -> Result<i128, BoxError> {
                Ok(wire.parse()?)
            }
        }

        let ctx = SerdesContext::new("op-1", "arn:test");
        let value = 7_i128 << 100;

        let wire = DecimalSerdes
            .serialize(value, ctx.clone())
            .await
            .expect("serialize");
        let back = DecimalSerdes
            .deserialize(wire, ctx)
            .await
            .expect("deserialize");
        assert_eq!(back, value);
    }

    /// Struct field declaration order survives a custom-serdes round trip:
    /// the serdes sees the typed value's own `Serialize` output, not a
    /// key-sorted DOM.
    #[tokio::test]
    async fn struct_field_declaration_order_survives_custom_serdes() {
        // Deliberately anti-alphabetical declaration order.
        #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
        struct Ordered {
            zebra: u8,
            mango: u8,
            apple: u8,
        }

        /// A pass-through custom serdes: renders the typed value itself.
        struct PassThrough;

        impl Serdes<Ordered> for PassThrough {
            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn serialize(
                &self,
                value: Ordered,
                _context: SerdesContext,
            ) -> Result<String, BoxError> {
                Ok(serde_json::to_string(&value)?)
            }

            // reason: exercises the async-fn impl form user code writes
            #[expect(clippy::unused_async_trait_impl)]
            async fn deserialize(
                &self,
                wire: String,
                _context: SerdesContext,
            ) -> Result<Ordered, BoxError> {
                Ok(serde_json::from_str(&wire)?)
            }
        }

        let ctx = SerdesContext::new("op-1", "arn:test");
        let value = Ordered {
            zebra: 1,
            mango: 2,
            apple: 3,
        };

        let wire = PassThrough
            .serialize(value, ctx.clone())
            .await
            .expect("serialize");
        // Declaration order, not alphabetical order.
        assert_eq!(wire, r#"{"zebra":1,"mango":2,"apple":3}"#);

        let back = PassThrough
            .deserialize(wire, ctx)
            .await
            .expect("deserialize");
        assert_eq!(
            back,
            Ordered {
                zebra: 1,
                mango: 2,
                apple: 3
            }
        );
    }

    /// One `Arc<S>` instance works across output types supported by `S`,
    /// through the forwarding `impl<T, S> Serdes<T> for Arc<S>`.
    #[tokio::test]
    async fn arc_serdes_shared_across_output_types() {
        let shared = std::sync::Arc::new(JsonSerdes);
        let ctx = SerdesContext::new("op-1", "arn:test");

        let s = Serdes::<String>::serialize(&shared, "x".to_owned(), ctx.clone())
            .await
            .expect("string serialize");
        assert_eq!(s, "\"x\"");

        let n = Serdes::<u32>::serialize(&shared, 7_u32, ctx.clone())
            .await
            .expect("u32 serialize");
        assert_eq!(n, "7");

        let back: u32 = shared
            .deserialize("7".to_owned(), ctx)
            .await
            .expect("u32 deserialize");
        assert_eq!(back, 7);
    }

    /// A `Send` but non-`Sync` value round-trips through `FileSystemSerdes`:
    /// owned inputs let the whole operation move into the blocking task, so
    /// the returned future is `Send` without requiring `T: Sync`.
    #[tokio::test]
    async fn send_not_sync_value_round_trips_through_filesystem() {
        // `Cell` is `Send` but not `Sync`.
        #[derive(Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
        struct NotSync {
            value: String,
            #[serde(skip)]
            cell: std::cell::Cell<u8>,
        }

        fn assert_send<F: Send>(f: F) -> F {
            f
        }

        let tmp = std::env::temp_dir().join("fs_serdes_not_sync");
        let _ = std::fs::remove_dir_all(&tmp);

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "op-1",
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e/i",
        );

        let input = NotSync {
            value: "send-not-sync".to_owned(),
            cell: std::cell::Cell::new(3),
        };
        let envelope = assert_send(serdes.serialize(input, ctx.clone()))
            .await
            .expect("serialize");
        let back: NotSync = assert_send(serdes.deserialize(envelope, ctx))
            .await
            .expect("deserialize");
        assert_eq!(back.value, "send-not-sync");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// Helper to build an ARN with custom components for traversal tests.
    fn traversal_arn(function_name: &str, execution_name: &str, invocation_id: &str) -> String {
        format!(
            "arn:aws:lambda:us-east-1:123456789012:function:{function_name}:1/durable-execution/{execution_name}/{invocation_id}"
        )
    }

    #[test]
    fn traversal_in_function_name_is_contained() {
        let tmp = std::env::temp_dir().join("fs_serdes_traversal_fn");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let arn = traversal_arn("../../etc", "exec-1", "inv-1");
        let ctx = SerdesContext::new("step-1".to_owned(), arn);

        let input = serde_json::json!({"data": "test"});
        let result = serdes.serialize_sync(&input, &ctx);

        // Either serialize succeeds and writes inside base_path, or it errors.
        match result {
            Ok(envelope) => {
                // If it succeeded, the file MUST be inside base_path.
                let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
                let file_path = parsed["file"].as_str().unwrap();
                let canonical_file =
                    std::fs::canonicalize(tmp.join(file_path)).expect("file should exist");
                let canonical_base = std::fs::canonicalize(&tmp).unwrap();
                assert!(
                    canonical_file.starts_with(&canonical_base),
                    "file {canonical_file:?} is outside base {canonical_base:?}"
                );
            }
            Err(e) => {
                // Error is acceptable: the traversal was rejected.
                assert!(
                    e.to_string().contains("escapes base_path"),
                    "unexpected error: {e}"
                );
            }
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn traversal_in_execution_name_is_contained() {
        let tmp = std::env::temp_dir().join("fs_serdes_traversal_exec");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let arn = traversal_arn("my-fn", "../../etc", "inv-1");
        let ctx = SerdesContext::new("step-1".to_owned(), arn);

        let input = serde_json::json!({"data": "test"});
        let result = serdes.serialize_sync(&input, &ctx);

        match result {
            Ok(envelope) => {
                let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
                let file_path = parsed["file"].as_str().unwrap();
                let canonical_file =
                    std::fs::canonicalize(tmp.join(file_path)).expect("file should exist");
                let canonical_base = std::fs::canonicalize(&tmp).unwrap();
                assert!(
                    canonical_file.starts_with(&canonical_base),
                    "file {canonical_file:?} is outside base {canonical_base:?}"
                );
            }
            Err(e) => {
                assert!(
                    e.to_string().contains("escapes base_path"),
                    "unexpected error: {e}"
                );
            }
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn traversal_in_invocation_id_is_contained() {
        let tmp = std::env::temp_dir().join("fs_serdes_traversal_inv");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let arn = traversal_arn("my-fn", "exec-1", "../../etc");
        let ctx = SerdesContext::new("step-1".to_owned(), arn);

        let input = serde_json::json!({"data": "test"});
        let result = serdes.serialize_sync(&input, &ctx);

        match result {
            Ok(envelope) => {
                let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
                let file_path = parsed["file"].as_str().unwrap();
                let canonical_file =
                    std::fs::canonicalize(tmp.join(file_path)).expect("file should exist");
                let canonical_base = std::fs::canonicalize(&tmp).unwrap();
                assert!(
                    canonical_file.starts_with(&canonical_base),
                    "file {canonical_file:?} is outside base {canonical_base:?}"
                );
            }
            Err(e) => {
                assert!(
                    e.to_string().contains("escapes base_path"),
                    "unexpected error: {e}"
                );
            }
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn encoded_components_round_trip() {
        // Prove that after encoding, deserialize can still find what serialize
        // wrote: the envelope carries the resolved path, not the raw ARN.
        let tmp = std::env::temp_dir().join("fs_serdes_encoded_rt");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        // Use components with special chars that WILL be percent-encoded.
        let arn = traversal_arn("fn/special:chars", "exec name+here", "inv/id");
        let ctx = SerdesContext::new("step-1".to_owned(), arn);

        let input = serde_json::json!({"round": "trip", "value": 99});
        let envelope = serdes
            .serialize_sync(&input, &ctx)
            .expect("serialize should succeed with encoded components");

        let output = serdes
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .expect("deserialize should find the file written by serialize");

        assert_eq!(output, input);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn bare_dotdot_in_each_component_is_contained() {
        // A bare ".." (without "/") survives standard percent-encoding because
        // "." is unreserved. This test verifies that encode_segment neutralizes
        // it, and the defense-in-depth check catches any that slip through.
        let tmp = std::env::temp_dir().join("fs_serdes_bare_dotdot");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());

        // Test bare ".." in function_name
        let arn_fn = traversal_arn("..", "exec-1", "inv-1");
        let ctx_fn = SerdesContext::new("step-1".to_owned(), arn_fn);
        let input = serde_json::json!({"test": "bare_dotdot"});
        match serdes.serialize_sync(&input, &ctx_fn) {
            Ok(envelope) => {
                let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
                let file_path = parsed["file"].as_str().unwrap();
                let canonical_file =
                    std::fs::canonicalize(tmp.join(file_path)).expect("file should exist");
                let canonical_base = std::fs::canonicalize(&tmp).unwrap();
                assert!(
                    canonical_file.starts_with(&canonical_base),
                    "bare '..' in function_name: file {canonical_file:?} escapes base {canonical_base:?}"
                );
            }
            Err(e) => {
                assert!(
                    e.to_string().contains("escapes base_path"),
                    "unexpected error for bare '..' in function_name: {e}"
                );
            }
        }

        // Test bare ".." in execution_name
        let arn_exec = traversal_arn("my-fn", "..", "inv-1");
        let ctx_exec = SerdesContext::new("step-1".to_owned(), arn_exec);
        match serdes.serialize_sync(&input, &ctx_exec) {
            Ok(envelope) => {
                let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
                let file_path = parsed["file"].as_str().unwrap();
                let canonical_file =
                    std::fs::canonicalize(tmp.join(file_path)).expect("file should exist");
                let canonical_base = std::fs::canonicalize(&tmp).unwrap();
                assert!(
                    canonical_file.starts_with(&canonical_base),
                    "bare '..' in execution_name: file {canonical_file:?} escapes base {canonical_base:?}"
                );
            }
            Err(e) => {
                assert!(
                    e.to_string().contains("escapes base_path"),
                    "unexpected error for bare '..' in execution_name: {e}"
                );
            }
        }

        // Test bare ".." in invocation_id
        let arn_inv = traversal_arn("my-fn", "exec-1", "..");
        let ctx_inv = SerdesContext::new("step-1".to_owned(), arn_inv);
        match serdes.serialize_sync(&input, &ctx_inv) {
            Ok(envelope) => {
                let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
                let file_path = parsed["file"].as_str().unwrap();
                let canonical_file =
                    std::fs::canonicalize(tmp.join(file_path)).expect("file should exist");
                let canonical_base = std::fs::canonicalize(&tmp).unwrap();
                assert!(
                    canonical_file.starts_with(&canonical_base),
                    "bare '..' in invocation_id: file {canonical_file:?} escapes base {canonical_base:?}"
                );
            }
            Err(e) => {
                assert!(
                    e.to_string().contains("escapes base_path"),
                    "unexpected error for bare '..' in invocation_id: {e}"
                );
            }
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// A pre-existing symlink beneath `base_path` must not let a write escape
    /// the base directory: lexical cleaning cannot see symlinks, so the
    /// canonical containment assertion has to reject the redirection.
    #[cfg(unix)]
    #[test]
    fn symlink_under_base_path_rejected() {
        let root = std::env::temp_dir().join("fs_serdes_symlink_escape");
        let _ = std::fs::remove_dir_all(&root);
        let base = root.join("base");
        let outside = root.join("outside");
        std::fs::create_dir_all(&base).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        // Plant a symlink where the encoded function-name segment will land:
        // base/<fn> -> outside. "my-fn" percent-encodes to itself.
        std::os::unix::fs::symlink(&outside, base.join("my-fn")).unwrap();

        let serdes = FileSystemSerdes::new(base.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1".to_owned(),
            traversal_arn("my-fn", "exec-1", "inv-1"),
        );

        let result = serdes.serialize_sync(&serde_json::json!({"data": "test"}), &ctx);
        let err = result.expect_err("symlink escape must be rejected");
        assert!(
            err.to_string().contains("escapes base_path"),
            "unexpected error: {err}"
        );

        // The directory skeleton may exist (create_dir_all runs before the
        // canonical check), but no payload file may be written through the
        // symlink.
        let redirected = outside.join("exec-1").join("inv-1");
        if redirected.exists() {
            let files: Vec<_> = std::fs::read_dir(&redirected)
                .unwrap()
                .filter_map(Result::ok)
                .filter(|e| e.path().is_file())
                .collect();
            assert!(
                files.is_empty(),
                "no file may be written outside base_path: {files:?}"
            );
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    /// A benign symlink as the base path itself (e.g. macOS `/tmp` ->
    /// `/private/tmp`) must still work: canonicalization applies to both
    /// sides, so containment holds.
    #[cfg(unix)]
    #[test]
    fn symlinked_base_path_itself_still_works() {
        let root = std::env::temp_dir().join("fs_serdes_symlink_base");
        let _ = std::fs::remove_dir_all(&root);
        let real_base = root.join("real-base");
        std::fs::create_dir_all(&real_base).unwrap();
        let link_base = root.join("link-base");
        std::os::unix::fs::symlink(&real_base, &link_base).unwrap();

        let serdes = FileSystemSerdes::new(link_base.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1".to_owned(),
            traversal_arn("my-fn", "exec-1", "inv-1"),
        );

        let envelope = serdes
            .serialize_sync(&serde_json::json!({"data": "test"}), &ctx)
            .expect("write through a symlinked base path must succeed");
        let parsed: serde_json::Value = serde_json::from_str(&envelope).unwrap();
        let file_path = parsed["file"].as_str().unwrap();
        let canonical_file =
            std::fs::canonicalize(link_base.join(file_path)).expect("file should exist");
        let canonical_base = std::fs::canonicalize(&real_base).unwrap();
        assert!(
            canonical_file.starts_with(&canonical_base),
            "file {canonical_file:?} must be inside base {canonical_base:?}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    /// Every serialize call must write a NEW file: a retried attempt must
    /// never mutate the file an already-accepted checkpoint references.
    #[test]
    fn serialize_writes_unique_immutable_files() {
        let tmp = std::env::temp_dir().join("fs_serdes_unique_files");
        let _ = std::fs::remove_dir_all(&tmp);

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        // Same operation, same context: models a retry of the same op.
        let ctx = SerdesContext::new(
            "step-1",
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e/i",
        );

        let first = serdes
            .serialize_sync(&serde_json::json!(1), &ctx)
            .expect("first serialize");
        let second = serdes
            .serialize_sync(&serde_json::json!(2), &ctx)
            .expect("second serialize");

        let first_path = serde_json::from_str::<serde_json::Value>(&first).unwrap()["file"]
            .as_str()
            .unwrap()
            .to_owned();
        let second_path = serde_json::from_str::<serde_json::Value>(&second).unwrap()["file"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(
            first_path, second_path,
            "a second serialize of the same operation must not reuse the path"
        );

        // The first envelope still reads the ORIGINAL value: the second
        // write did not touch the file the first envelope references.
        let replayed: serde_json::Value = serdes
            .deserialize_sync(&first, &ctx)
            .expect("first envelope must stay readable");
        assert_eq!(replayed, serde_json::json!(1));
        let second_read: serde_json::Value =
            serdes.deserialize_sync(&second, &ctx).expect("second");
        assert_eq!(second_read, serde_json::json!(2));

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// The atomic-rename staging file must not survive a successful write.
    #[test]
    fn serialize_leaves_no_staging_files_behind() {
        fn assert_no_tmp(dir: &std::path::Path) {
            for entry in std::fs::read_dir(dir).unwrap().filter_map(Result::ok) {
                let path = entry.path();
                if path.is_dir() {
                    assert_no_tmp(&path);
                } else {
                    assert!(
                        path.extension().is_none_or(|ext| ext != "tmp"),
                        "staging file left behind: {path:?}"
                    );
                }
            }
        }

        let tmp = std::env::temp_dir().join("fs_serdes_no_staging");
        let _ = std::fs::remove_dir_all(&tmp);

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1",
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e/i",
        );
        serdes
            .serialize_sync(&serde_json::json!({"k": "v"}), &ctx)
            .expect("serialize");

        assert_no_tmp(&tmp);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// An externally delivered payload must NEVER be honored as a file
    /// reference: neither as an unversioned file pointer nor with a spoofed
    /// versioned marker. It parses directly as the value.
    #[test]
    fn external_origin_never_resolves_file_references() {
        let tmp = std::env::temp_dir().join("fs_serdes_external_no_file");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        // Plant a real, readable file under base_path: even a reference an
        // SDK record COULD legitimately resolve must not resolve when the
        // payload came from an external caller.
        let secret = tmp.join("secret.json");
        std::fs::write(&secret, r#""the file contents""#).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new("cb-1", "arn:test").with_origin(PayloadOrigin::External);

        // An unversioned file pointer.
        let unversioned = format!(r#"{{"file":"{}"}}"#, secret.to_string_lossy());
        let out: serde_json::Value = serdes
            .deserialize_sync(&unversioned, &ctx)
            .expect("external payload parses as its own JSON");
        assert_eq!(
            out,
            serde_json::json!({"file": secret.to_string_lossy()}),
            "the payload must come back as data, not as the file's contents"
        );

        // Spoofed versioned marker.
        let spoofed = file_envelope("secret.json", None);
        let out: serde_json::Value = serdes
            .deserialize_sync(&spoofed, &ctx)
            .expect("external payload parses as its own JSON");
        assert!(
            out.get("__aws_durable_serdes").is_some(),
            "spoofed marker must come back as plain data: {out}"
        );
        assert_ne!(out, serde_json::json!("the file contents"));

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// A realistic external payload that happens to contain a `file` key
    /// (the misparse from the issue) deserializes as the full value.
    #[test]
    fn external_inline_payload_with_file_key_parses_as_value() {
        let serdes = FileSystemSerdes::new("/unused-base");
        let ctx = SerdesContext::new("cb-1", "arn:test").with_origin(PayloadOrigin::External);

        let payload = r#"{"file": "/tmp/result.json", "data": {"status": "ready"}}"#;
        let out: serde_json::Value = serdes
            .deserialize_sync(payload, &ctx)
            .expect("must parse as the value");
        assert_eq!(
            out,
            serde_json::json!({"file": "/tmp/result.json", "data": {"status": "ready"}})
        );
    }

    /// An SDK-written INLINE value containing `file`/`data` keys cannot
    /// collide with the envelope: the reserved marker key disambiguates.
    #[test]
    fn inline_value_containing_file_key_round_trips() {
        let tmp = std::env::temp_dir().join("fs_serdes_inline_file_key");
        let _ = std::fs::remove_dir_all(&tmp);

        let config = FileSystemSerdesConfig::builder()
            .storage_mode(FileSystemSerdesMode::Overflow)
            .overflow_threshold_bytes(4096)
            .build();
        let serdes = FileSystemSerdes::with_config(tmp.to_string_lossy().to_string(), config);
        let ctx = SerdesContext::new("op", "arn:test");

        let value = serde_json::json!({"file": "/tmp/result.json", "data": {"status": "ready"}});
        let envelope = serdes.serialize_sync(&value, &ctx).expect("serialize");
        assert!(
            envelope.contains(r#""__aws_durable_serdes""#),
            "inline envelope must carry the marker: {envelope}"
        );

        let out: serde_json::Value = serdes
            .deserialize_sync(&envelope, &ctx)
            .expect("deserialize");
        assert_eq!(
            out, value,
            "the value's own 'file' key must not be read as a file reference"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// Versioned file references must be relative and must stay under
    /// `base_path`: absolute paths and `..` escapes are rejected.
    #[test]
    fn file_reference_escaping_base_rejected() {
        let tmp = std::env::temp_dir().join("fs_serdes_ref_escape");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new("op", "arn:test");

        // Absolute path in a versioned envelope.
        let absolute = file_envelope("/etc/hostname", None);
        let err = serdes
            .deserialize_sync::<serde_json::Value>(&absolute, &ctx)
            .unwrap_err();
        assert!(
            err.to_string().contains("must be relative"),
            "unexpected error: {err}"
        );

        // Traversal escape in a versioned envelope.
        let escape = file_envelope("../outside.json", None);
        let err = serdes
            .deserialize_sync::<serde_json::Value>(&escape, &ctx)
            .unwrap_err();
        assert!(
            err.to_string().contains("escapes base_path"),
            "unexpected error: {err}"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// Unversioned (marker-less) file pointers, the form the JS and Python
    /// SDKs write, are read only from under `base_path`.
    #[test]
    fn unversioned_file_envelope_strictly_contained() {
        let tmp = std::env::temp_dir().join("fs_serdes_unversioned_containment");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new("op", "arn:test");

        // An unversioned record: absolute path under base_path.
        let inside = tmp.join("unversioned-op.json");
        std::fs::write(&inside, r#"{"unversioned": true}"#).unwrap();
        let unversioned_ok = format!(r#"{{"file":"{}"}}"#, inside.to_string_lossy());
        let out: serde_json::Value = serdes
            .deserialize_sync(&unversioned_ok, &ctx)
            .expect("an unversioned record under base_path is readable");
        assert_eq!(out, serde_json::json!({"unversioned": true}));

        // An unversioned record pointing outside base_path is rejected,
        // even though the file exists and is readable.
        let outside_dir = std::env::temp_dir().join("fs_serdes_unversioned_outside");
        let _ = std::fs::remove_dir_all(&outside_dir);
        std::fs::create_dir_all(&outside_dir).unwrap();
        let outside = outside_dir.join("outside.json");
        std::fs::write(&outside, r#""outside""#).unwrap();
        let unversioned_escape = format!(r#"{{"file":"{}"}}"#, outside.to_string_lossy());
        let err = serdes
            .deserialize_sync::<serde_json::Value>(&unversioned_escape, &ctx)
            .unwrap_err();
        assert!(
            err.to_string().contains("escapes base_path"),
            "unexpected error: {err}"
        );

        let _ = std::fs::remove_dir_all(&tmp);
        let _ = std::fs::remove_dir_all(&outside_dir);
    }

    /// A symlink under `base_path` must not let a FILE READ escape: the
    /// final component is canonicalized before containment is judged.
    #[cfg(unix)]
    #[test]
    fn file_read_through_symlink_escape_rejected() {
        let root = std::env::temp_dir().join("fs_serdes_read_symlink");
        let _ = std::fs::remove_dir_all(&root);
        let base = root.join("base");
        let outside = root.join("outside");
        std::fs::create_dir_all(&base).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("target.json"), r#""escaped""#).unwrap();
        std::os::unix::fs::symlink(outside.join("target.json"), base.join("link.json")).unwrap();

        let serdes = FileSystemSerdes::new(base.to_string_lossy().to_string());
        let ctx = SerdesContext::new("op", "arn:test");

        let envelope = file_envelope("link.json", None);
        let err = serdes
            .deserialize_sync::<serde_json::Value>(&envelope, &ctx)
            .unwrap_err();
        assert!(
            err.to_string().contains("escapes base_path"),
            "unexpected error: {err}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    /// An envelope from a FUTURE format version fails loudly instead of
    /// being misread.
    #[test]
    fn unknown_envelope_version_rejected() {
        let serdes = FileSystemSerdes::new("/unused-base");
        let ctx = SerdesContext::new("op", "arn:test");

        let future = r#"{"__aws_durable_serdes":{"version":2,"kind":"inline"},"value":1}"#;
        let err = serdes
            .deserialize_sync::<serde_json::Value>(future, &ctx)
            .unwrap_err();
        assert!(
            err.to_string().contains("unsupported envelope version 2"),
            "unexpected error: {err}"
        );
    }

    /// An unknown envelope kind fails loudly.
    #[test]
    fn unknown_envelope_kind_rejected() {
        let serdes = FileSystemSerdes::new("/unused-base");
        let ctx = SerdesContext::new("op", "arn:test");

        let chunked = r#"{"__aws_durable_serdes":{"version":1,"kind":"chunked"},"value":1}"#;
        let err = serdes
            .deserialize_sync::<serde_json::Value>(chunked, &ctx)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported envelope kind 'chunked'"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn retryable_serdes_error_displays_one_frame() {
        let err = RetryableSerdesError::new("boom");
        assert_eq!(err.to_string(), "retryable serdes failure");
        assert_eq!(format!("{err:#}"), "retryable serdes failure: boom");
        let source = std::error::Error::source(&err).expect("the marker has a source");
        assert_eq!(source.to_string(), "boom");
    }

    /// A user error whose `source()` is another error, for chain tests.
    #[derive(Debug)]
    struct Wrapping(BoxError);

    impl std::fmt::Display for Wrapping {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("wrapping")
        }
    }

    impl std::error::Error for Wrapping {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&*self.0)
        }
    }

    #[test]
    fn is_retryable_serdes_error_walks_the_chain() {
        let bare: BoxError = Box::new(RetryableSerdesError::new("boom"));
        assert!(is_retryable_serdes_error(&*bare));

        let nested: BoxError = Box::new(Wrapping(Box::new(Wrapping(Box::new(
            RetryableSerdesError::new("boom"),
        )))));
        assert!(is_retryable_serdes_error(&*nested));

        let plain: BoxError = "plain".into();
        assert!(!is_retryable_serdes_error(&*plain));
    }

    /// A unique scratch path under the temp dir.
    fn scratch_path(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "fs_serdes_test_{label}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos()
        ))
    }

    #[test]
    fn filesystem_io_failures_are_marked() {
        // A base_path that is a regular file makes `create_dir_all` fail.
        let file_base = scratch_path("io_file_base");
        std::fs::write(&file_base, "not a directory").expect("create the file");
        let serdes = FileSystemSerdes::with_config(
            file_base.to_string_lossy().into_owned(),
            FileSystemSerdesConfig::builder()
                .storage_mode(FileSystemSerdesMode::Always)
                .build(),
        );
        let ctx = SerdesContext::new("op", "arn:test");
        let err = serdes
            .serialize_sync(&"value", &ctx)
            .expect_err("create_dir_all under a file fails");
        assert!(is_retryable_serdes_error(&*err), "got: {err:#}");
        let _ = std::fs::remove_file(&file_base);

        // A file envelope naming a missing file under a real base_path.
        let dir_base = scratch_path("io_dir_base");
        std::fs::create_dir_all(&dir_base).expect("create the base dir");
        let serdes = FileSystemSerdes::new(dir_base.to_string_lossy().into_owned());
        let err = serdes
            .deserialize_sync::<serde_json::Value>(&file_envelope("missing.json", None), &ctx)
            .expect_err("reading a missing file fails");
        assert!(is_retryable_serdes_error(&*err), "got: {err:#}");
        let _ = std::fs::remove_dir_all(&dir_base);
    }

    #[test]
    fn filesystem_format_and_containment_failures_are_permanent() {
        let dir_base = scratch_path("permanent_base");
        std::fs::create_dir_all(&dir_base).expect("create the base dir");
        let serdes = FileSystemSerdes::new(dir_base.to_string_lossy().into_owned());
        let ctx = SerdesContext::new("op", "arn:test");

        let unsupported_version =
            r#"{"__aws_durable_serdes":{"version":2,"kind":"inline"},"value":1}"#;
        let escaping = file_envelope("../escape.json", None);
        for wire in ["{not json", unsupported_version, escaping.as_str()] {
            let err = serdes
                .deserialize_sync::<serde_json::Value>(wire, &ctx)
                .expect_err("the record is rejected");
            assert!(
                !is_retryable_serdes_error(&*err),
                "{wire} must fail permanently, got: {err:#}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir_base);
    }

    /// The preview config of the issue's tests: `ExcludeAll`, include `id`,
    /// mask `secret`.
    fn id_and_masked_secret() -> PreviewConfig {
        PreviewConfig::builder(PreviewMode::ExcludeAll)
            .include("id")
            .mask("secret")
            .build()
    }

    fn secret_value() -> serde_json::Value {
        serde_json::json!({"id": "abc", "secret": "s3cr3t", "other": "ignored"})
    }

    fn with_preview(
        base: &std::path::Path,
        builder: FileSystemSerdesConfigBuilder,
    ) -> FileSystemSerdes {
        FileSystemSerdes::with_config(base.to_string_lossy().into_owned(), builder.build())
    }

    fn envelope_json(envelope: &str) -> serde_json::Value {
        serde_json::from_str(envelope).expect("the envelope is JSON")
    }

    #[test]
    fn always_mode_writes_preview_beside_file() {
        let base = scratch_path("preview_always");
        let config = id_and_masked_secret();
        let serdes = with_preview(
            &base,
            FileSystemSerdesConfig::builder()
                .storage_mode(FileSystemSerdesMode::Always)
                .preview(move |json| Ok(build_preview(json, &config))),
        );
        let ctx = fs_context();

        let envelope = serdes
            .serialize_sync(&secret_value(), &ctx)
            .expect("serialize");
        let parsed = envelope_json(&envelope);
        assert_eq!(parsed["__aws_durable_serdes"]["kind"], "file", "{envelope}");
        assert_eq!(
            parsed["preview"],
            serde_json::json!({"id": "abc", "secret": "***"}),
            "{envelope}"
        );
        let output: serde_json::Value = serdes
            .deserialize_sync(&envelope, &ctx)
            .expect("deserialize");
        assert_eq!(output, secret_value());
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn overflow_mode_writes_preview_when_value_overflows() {
        let base = scratch_path("preview_overflow");
        let config = id_and_masked_secret();
        let serdes = with_preview(
            &base,
            FileSystemSerdesConfig::builder()
                .storage_mode(FileSystemSerdesMode::Overflow)
                .overflow_threshold_bytes(10)
                .preview(move |json| Ok(build_preview(json, &config))),
        );
        let ctx = fs_context();

        let envelope = serdes
            .serialize_sync(&secret_value(), &ctx)
            .expect("serialize");
        let parsed = envelope_json(&envelope);
        assert_eq!(parsed["__aws_durable_serdes"]["kind"], "file", "{envelope}");
        assert_eq!(
            parsed["preview"],
            serde_json::json!({"id": "abc", "secret": "***"}),
            "{envelope}"
        );
        assert_eq!(count_files(&base), 1);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn overflow_inline_value_has_no_preview_and_skips_the_hook() {
        let base = scratch_path("preview_inline");
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hook_calls = std::sync::Arc::clone(&calls);
        let serdes = with_preview(
            &base,
            FileSystemSerdesConfig::builder()
                .storage_mode(FileSystemSerdesMode::Overflow)
                .preview(move |_json| {
                    hook_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(Some(r#"{"id":"abc"}"#.to_owned()))
                }),
        );

        let envelope = serdes
            .serialize_sync(&secret_value(), &fs_context())
            .expect("serialize");
        let parsed = envelope_json(&envelope);
        assert_eq!(
            parsed["__aws_durable_serdes"]["kind"], "inline",
            "{envelope}"
        );
        assert!(parsed.get("preview").is_none(), "{envelope}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn preview_none_writes_envelope_without_preview() {
        let base = scratch_path("preview_none");
        let serdes = with_preview(
            &base,
            FileSystemSerdesConfig::builder().preview(|_json| Ok(None)),
        );

        let envelope = serdes
            .serialize_sync(&secret_value(), &fs_context())
            .expect("serialize");
        let parsed = envelope_json(&envelope);
        let file = parsed["file"].as_str().expect("the envelope names a file");
        assert_eq!(envelope, file_envelope(file, None));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn preview_that_is_not_an_object_fails_serialize() {
        for text in ["[1]", "nope"] {
            let base = scratch_path("preview_not_object");
            let serdes = with_preview(
                &base,
                FileSystemSerdesConfig::builder().preview(move |_json| Ok(Some(text.to_owned()))),
            );

            let err = serdes
                .serialize_sync(&secret_value(), &fs_context())
                .expect_err("the preview is rejected");
            assert!(
                err.to_string().contains("preview must be a JSON object"),
                "{text}: {err:#}"
            );
            assert!(!is_retryable_serdes_error(&*err), "{text}: {err:#}");
            assert_eq!(count_files(&base), 0, "{text}: no payload file");
            let _ = std::fs::remove_dir_all(&base);
        }
    }

    #[test]
    fn deserialize_ignores_preview() {
        let base = scratch_path("preview_read");
        std::fs::create_dir_all(&base).expect("create the base dir");
        let stored = base.join("stored.json");
        std::fs::write(&stored, r#"{"id":"abc","secret":"s3cr3t"}"#).expect("write the payload");
        let serdes = FileSystemSerdes::new(base.to_string_lossy().into_owned());
        let ctx = fs_context();
        let expected = serde_json::json!({"id": "abc", "secret": "s3cr3t"});

        let versioned = file_envelope("stored.json", Some(r#"{"id":"abc"}"#));
        let output: serde_json::Value = serdes
            .deserialize_sync(&versioned, &ctx)
            .expect("the versioned envelope reads");
        assert_eq!(output, expected);

        let unversioned = format!(
            r#"{{"file":"{}","preview":{{"id":"abc"}}}}"#,
            json_escape_string(&stored.to_string_lossy())
        );
        let output: serde_json::Value = serdes
            .deserialize_sync(&unversioned, &ctx)
            .expect("the JS and Python envelope reads");
        assert_eq!(output, expected);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn preview_error_is_permanent_serialize_failure() {
        let base = scratch_path("preview_error");
        let serdes = with_preview(
            &base,
            FileSystemSerdesConfig::builder().preview(|_json| Err("boom".into())),
        );

        let err = serdes
            .serialize_sync(&secret_value(), &fs_context())
            .expect_err("the hook fails");
        let message = format!("{err:#}");
        assert!(message.contains("preview function failed"), "{message}");
        assert!(message.contains("boom"), "{message}");
        assert!(!is_retryable_serdes_error(&*err), "{message}");
        assert_eq!(count_files(&base), 0, "no payload file");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn preview_hook_key_order_kept_in_envelope() {
        let base = scratch_path("preview_order");
        let serdes = with_preview(
            &base,
            FileSystemSerdesConfig::builder()
                .storage_mode(FileSystemSerdesMode::Always)
                .preview(|_json| Ok(Some("{ \"b\": 1, \"a\": 2 }".to_owned()))),
        );

        let envelope = serdes
            .serialize_sync(&secret_value(), &fs_context())
            .expect("serialize");
        assert!(
            envelope.contains(r#""preview":{"b":1,"a":2}"#),
            "{envelope}"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn preview_hook_receives_the_value_json() {
        let base = scratch_path("preview_input");
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let hook_seen = std::sync::Arc::clone(&seen);
        let serdes = with_preview(
            &base,
            FileSystemSerdesConfig::builder().preview(move |json| {
                hook_seen.lock().expect("lock").push(json.to_owned());
                Ok(None)
            }),
        );

        serdes
            .serialize_sync(&secret_value(), &fs_context())
            .expect("serialize");
        assert_eq!(
            *seen.lock().expect("lock"),
            vec![serde_json::to_string(&secret_value()).expect("render")]
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn preview_config_keeps_clone_debug_and_default() {
        assert!(FileSystemSerdesConfig::default().preview.is_none());
        assert!(FileSystemSerdesConfig::builder().build().preview.is_none());

        let config = FileSystemSerdesConfig::builder()
            .preview(|_json| Ok(None))
            .build();
        let copy = config.clone();
        assert!(copy.preview.is_some());
        let debug = format!("{copy:?}");
        assert!(debug.contains("preview: Some(PreviewFn)"), "{debug}");
    }

    const OWN_ARN: &str =
        "arn:aws:lambda:us-east-1:123:function:my-fn:1/durable-execution/exec-1/inv-1";
    const OTHER_ARN: &str =
        "arn:aws:lambda:us-east-1:123:function:my-fn:1/durable-execution/exec-2/inv-1";

    #[test]
    fn serialize_overwrites_same_operation_file() {
        let tmp = scratch_path("overwrite_same_operation");
        let serdes = FileSystemSerdes::new(tmp.to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1",
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e/i",
        );

        let first = serdes.serialize_sync(&serde_json::json!(1), &ctx).unwrap();
        let second = serdes.serialize_sync(&serde_json::json!(2), &ctx).unwrap();

        let first_path = envelope_json(&first)["file"].as_str().unwrap().to_owned();
        assert!(first_path.ends_with("/step-1.json"), "{first_path}");
        assert_eq!(envelope_json(&second)["file"], first_path.as_str());
        for envelope in [&first, &second] {
            let read: serde_json::Value = serdes.deserialize_sync(envelope, &ctx).unwrap();
            assert_eq!(read, serde_json::json!(2));
        }
        let leftovers = std::fs::read_dir(tmp.join("fn/e/i")).unwrap().count();
        assert_eq!(leftovers, 1);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[cfg(unix)]
    #[test]
    fn serialize_refuses_symlinked_payload_file() {
        let root = scratch_path("write_symlink");
        let outside = root.join("outside.json");
        let dir = root.join("base/fn/e/i");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&outside, r#""untouched""#).unwrap();
        std::os::unix::fs::symlink(&outside, dir.join("step-1.json")).unwrap();

        let serdes = FileSystemSerdes::new(root.join("base").to_string_lossy().to_string());
        let ctx = SerdesContext::new(
            "step-1",
            "arn:aws:lambda:us-east-1:123:function:fn:1/durable-execution/e/i",
        );
        let err = serdes
            .serialize_sync(&serde_json::json!(1), &ctx)
            .unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert!(!is_retryable_serdes_error(&*err), "got: {err:#}");
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), r#""untouched""#);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn deserialize_ignores_other_execution_path() {
        let base = scratch_path("rebuild_other_execution");
        let serdes = FileSystemSerdes::new(base.to_string_lossy().into_owned());
        let own = SerdesContext::new("step-1", OWN_ARN);
        let other = SerdesContext::new("step-1", OTHER_ARN);
        serdes.serialize_sync(&"own", &own).unwrap();
        let other_envelope = serdes.serialize_sync(&"other", &other).unwrap();
        let other_file = envelope_json(&other_envelope)["file"]
            .as_str()
            .unwrap()
            .to_owned();

        // The other execution's envelope reads this execution's own file.
        let out: String = serdes.deserialize_sync(&other_envelope, &own).unwrap();
        assert_eq!(out, "own");

        // The unversioned envelope reads this execution's own file too.
        let dir = base.join("my-fn/exec-1/inv-1");
        std::fs::write(dir.join("step-1.json"), r#""own unversioned""#).unwrap();
        let unversioned = format!(
            r#"{{"file":"{}"}}"#,
            json_escape_string(&base.join(&other_file).to_string_lossy())
        );
        let out: String = serdes.deserialize_sync(&unversioned, &own).unwrap();
        assert_eq!(out, "own unversioned");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn deserialize_does_not_read_other_operation_file() {
        let base = scratch_path("rebuild_other_entity");
        let serdes = FileSystemSerdes::new(base.to_string_lossy().into_owned());
        let own = SerdesContext::new("step", OWN_ARN);
        let sibling = SerdesContext::new("step-1", OWN_ARN);
        let sibling_envelope = serdes.serialize_sync(&"sibling", &sibling).unwrap();
        let err = serdes
            .deserialize_sync::<String>(&sibling_envelope, &own)
            .unwrap_err();
        let msg = crate::error::chain_string(&*err);
        assert!(msg.contains("failed to resolve file"), "{msg}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn deserialize_reads_own_file_for_outside_path() {
        // A decoy file with the same name outside base_path holds a different value.
        let base = scratch_path("rebuild_outside_base");
        let outside = scratch_path("rebuild_outside_target");
        std::fs::create_dir_all(&base).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let serdes = FileSystemSerdes::new(base.to_string_lossy().into_owned());
        let ctx = SerdesContext::new("step-1", OWN_ARN);

        let own_envelope = serdes.serialize_sync(&"own", &ctx).unwrap();
        let own_file = envelope_json(&own_envelope)["file"]
            .as_str()
            .unwrap()
            .to_owned();
        let own_name = own_file.rsplit('/').next().unwrap();
        std::fs::write(outside.join(own_name), r#""outside""#).unwrap();

        for file in [
            format!("{}/{own_name}", outside.to_string_lossy()),
            format!(
                "../../../../{}/{own_name}",
                outside.file_name().unwrap().to_string_lossy()
            ),
        ] {
            let out = serdes.deserialize_sync::<String>(&file_envelope(&file, None), &ctx);
            assert_eq!(out.as_deref().ok(), Some("own"), "{file}: {out:?}");
        }
        let _ = std::fs::remove_dir_all(&base);
        let _ = std::fs::remove_dir_all(&outside);
    }
}
