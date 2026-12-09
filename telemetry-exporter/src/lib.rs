//! Durable Execution Telemetry for the AWS Lambda Durable Functions Rust
//! SDK.
//!
//! The plugin builds one telemetry record per durable execution and hands
//! it to one or more exporters. A record is a complete snapshot: the
//! execution's identity, status, times, input, output, error and
//! operations. The schema matches the JavaScript, Python and Java
//! telemetry exporters, `recordType` `DurableExecutionTelemetry`,
//! `schemaVersion` `1.0`.
//!
//! Register [`DurableExecutionTelemetry`] as a plugin factory:
//!
//! ```no_run
//! use aws_durable_execution_sdk as durable;
//! use aws_durable_execution_sdk_telemetry_exporter::DurableExecutionTelemetry;
//!
//! async fn handler(event: u32, ctx: durable::DurableContext) -> Result<u32, durable::BoxError> {
//!     let next = ctx
//!         .step(move |_| async move { Ok(event + 1) })
//!         .name("increment")
//!         .await?;
//!     Ok(next)
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), durable::BoxError> {
//!     let options = durable::Options::builder()
//!         .plugin(DurableExecutionTelemetry::builder().build())
//!         .build()?;
//!     durable::run_with_options(handler, options).await
//! }
//! ```
//!
//! Without an exporter, the plugin writes each record to standard output
//! with the [`LambdaLogExporter`]. Implement [`TelemetryExporter`] for any
//! other destination.
//!
//! # Features
//!
//! No feature is on by default. An exporter that needs a service client or an
//! extra part of `tokio` is behind its own feature, so a build compiles only
//! the dependencies of the exporters it enables.
//!
//! | Feature | Enables |
//! | --- | --- |
//! | `aurora` | `AuroraExporter`, which upserts one row per execution through the RDS Data API |
//! | `cloudwatch-logs` | `CloudWatchLogsExporter`, which writes to a log group of your choice |
//! | `dynamodb` | `DynamoDbExporter`, which writes each record as an item of a table |
//! | `elastic` | `ElasticExporter`, which indexes each record in Elastic |
//! | `eventbridge` | `EventBridgeExporter`, which publishes each record as an event |
//! | `file` | `FileExporter`, which writes to files in a directory |
//! | `firehose` | `FirehoseExporter`, which sends each record to a Firehose delivery stream |
//! | `http` | `HttpExporter`, which sends each record to an HTTP endpoint |
//! | `opensearch` | `OpenSearchExporter`, which indexes each record in Amazon `OpenSearch` Service |
//! | `otel` | `OtelExporter`, which sends each record to an OTLP endpoint as a log record |
//! | `redshift` | `RedshiftExporter`, which upserts one row per execution into a Redshift table |
//! | `s3` | `S3Exporter`, which writes one object per execution to a bucket |
//! | `sqs` | `SqsExporter`, which sends each record to an SQS queue |

// Compiles the README's Rust examples as doctests, so a README example that
// stops compiling fails `cargo test`.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme_doctests {}

mod arn;
mod config;
mod contain;
mod exporter;
mod exporters;
#[cfg(any(
    feature = "elastic",
    feature = "http",
    feature = "opensearch",
    feature = "otel"
))]
mod http;
mod plugin;
mod record;
mod render;
mod scheduler;
mod timestamp;
mod truncation;

pub use config::{
    ContentConfig, ContentSetting, EmitMode, OperationDetail, OperationOverride, Transform,
};
pub use exporter::{ExportFuture, TelemetryExporter};
#[cfg(feature = "aurora")]
pub use exporters::{AuroraEngine, AuroraExporter, AuroraExporterBuilder};
#[cfg(feature = "cloudwatch-logs")]
pub use exporters::{CloudWatchLogsExporter, CloudWatchLogsExporterBuilder};
pub use exporters::{DEFAULT_MAX_RECORD_SIZE_BYTES, LambdaLogExporter};
#[cfg(feature = "dynamodb")]
pub use exporters::{DynamoDbExporter, DynamoDbExporterBuilder};
#[cfg(feature = "elastic")]
pub use exporters::{ElasticExporter, ElasticExporterBuilder};
#[cfg(feature = "eventbridge")]
pub use exporters::{EventBridgeExporter, EventBridgeExporterBuilder};
#[cfg(feature = "file")]
pub use exporters::{FileExporter, FileExporterBuilder, FileMode};
#[cfg(feature = "firehose")]
pub use exporters::{FirehoseExporter, FirehoseExporterBuilder};
#[cfg(feature = "http")]
pub use exporters::{HttpExporter, HttpExporterBuilder, HttpMethod};
#[cfg(feature = "opensearch")]
pub use exporters::{OpenSearchExporter, OpenSearchExporterBuilder};
#[cfg(feature = "otel")]
pub use exporters::{OtelExporter, OtelExporterBuilder, OtlpProtocol};
#[cfg(feature = "redshift")]
pub use exporters::{RedshiftExporter, RedshiftExporterBuilder};
#[cfg(feature = "s3")]
pub use exporters::{S3Exporter, S3ExporterBuilder, S3Partitioning};
#[cfg(feature = "sqs")]
pub use exporters::{SqsExporter, SqsExporterBuilder};
pub use plugin::{DurableExecutionTelemetry, DurableExecutionTelemetryBuilder};
pub use record::{
    ErrorRecord, ExecutionStatus, OperationRecord, RECORD_TYPE, SCHEMA_VERSION, TelemetryRecord,
};
pub use render::{
    OperationSummary, OperationsByName, OperationsFormat, build_operations_by_name, render_json,
    render_value,
};
pub use truncation::truncate_record;

// `CloudWatchLogsExporterBuilder::client` takes this type, which another
// crate defines. Without the re-export, a caller would need a direct
// dependency on `aws-sdk-cloudwatchlogs` to name it. The caller's version
// of that crate could then differ from this crate's version. The two
// `Client` types would not match.
#[cfg(feature = "cloudwatch-logs")]
pub use aws_sdk_cloudwatchlogs::Client as CloudWatchLogsClient;

// `AuroraExporterBuilder::client` takes this type, which another crate
// defines. The re-export has the same purpose as the one above.
#[cfg(feature = "aurora")]
pub use aws_sdk_rdsdata::Client as RdsDataClient;

// `DynamoDbExporterBuilder::client` takes this type. The re-export is there
// for the same reason as `CloudWatchLogsClient`: a caller needs no direct
// dependency on `aws-sdk-dynamodb`, and no second version of it.
#[cfg(feature = "dynamodb")]
pub use aws_sdk_dynamodb::Client as DynamoDbClient;

// `EventBridgeExporterBuilder::client` takes this type. The re-export is
// there for the same reason as `CloudWatchLogsClient`.
#[cfg(feature = "eventbridge")]
pub use aws_sdk_eventbridge::Client as EventBridgeClient;

// `FirehoseExporterBuilder::client` takes this type, which another crate
// defines. The re-export lets a caller name it without a direct dependency
// on `aws-sdk-firehose`, for the same reason as `CloudWatchLogsClient`.
#[cfg(feature = "firehose")]
pub use aws_sdk_firehose::Client as FirehoseClient;

// `RedshiftExporterBuilder::client` takes this type, which another crate
// defines. Without the re-export, a caller would need a direct dependency on
// `aws-sdk-redshiftdata` to name it. The caller's version of that crate could
// then differ from this crate's version. The two `Client` types would not
// match.
#[cfg(feature = "redshift")]
pub use aws_sdk_redshiftdata::Client as RedshiftDataClient;

// `S3ExporterBuilder::client` takes this type, which another crate defines.
// Without the re-export, a caller would need a direct dependency on
// `aws-sdk-s3`. The caller's version of that crate could then differ from
// this crate's version. The two `Client` types would not match.
#[cfg(feature = "s3")]
pub use aws_sdk_s3::Client as S3Client;

// `SqsExporterBuilder::client` takes this type, which another crate
// defines. Without the re-export, a caller would need a direct dependency
// on `aws-sdk-sqs` to name it, and the caller's version of that crate could
// differ from this crate's version.
#[cfg(feature = "sqs")]
pub use aws_sdk_sqs::Client as SqsClient;

/// The `tracing` target of every event this crate logs.
pub(crate) const TARGET: &str = "aws_durable_execution_sdk_telemetry_exporter";
