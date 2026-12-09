//! The exporters this crate ships.

#[cfg(feature = "aurora")]
mod aurora;
#[cfg(any(
    feature = "aurora",
    feature = "cloudwatch-logs",
    feature = "dynamodb",
    feature = "eventbridge",
    feature = "firehose",
    feature = "redshift",
    feature = "s3",
    feature = "sqs"
))]
mod call_error;
#[cfg(feature = "cloudwatch-logs")]
mod cloudwatch_logs;
#[cfg(feature = "dynamodb")]
mod dynamodb;
#[cfg(feature = "elastic")]
mod elastic;
#[cfg(feature = "eventbridge")]
mod eventbridge;
#[cfg(feature = "file")]
mod file;
#[cfg(feature = "firehose")]
mod firehose;
#[cfg(feature = "http")]
mod http;
mod lambda_log;
#[cfg(feature = "opensearch")]
mod opensearch;
#[cfg(feature = "otel")]
mod otel;
#[cfg(feature = "redshift")]
mod redshift;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "sqs")]
mod sqs;

#[cfg(feature = "aurora")]
pub use aurora::{AuroraEngine, AuroraExporter, AuroraExporterBuilder};
#[cfg(feature = "cloudwatch-logs")]
pub use cloudwatch_logs::{CloudWatchLogsExporter, CloudWatchLogsExporterBuilder};
#[cfg(feature = "dynamodb")]
pub use dynamodb::{DynamoDbExporter, DynamoDbExporterBuilder};
#[cfg(feature = "elastic")]
pub use elastic::{ElasticExporter, ElasticExporterBuilder};
#[cfg(feature = "eventbridge")]
pub use eventbridge::{EventBridgeExporter, EventBridgeExporterBuilder};
#[cfg(feature = "file")]
pub use file::{FileExporter, FileExporterBuilder, FileMode};
#[cfg(feature = "firehose")]
pub use firehose::{FirehoseExporter, FirehoseExporterBuilder};
#[cfg(feature = "http")]
pub use http::{HttpExporter, HttpExporterBuilder, HttpMethod};
pub use lambda_log::LambdaLogExporter;
#[cfg(feature = "opensearch")]
pub use opensearch::{OpenSearchExporter, OpenSearchExporterBuilder};
#[cfg(feature = "otel")]
pub use otel::{OtelExporter, OtelExporterBuilder, OtlpProtocol};
#[cfg(feature = "redshift")]
pub use redshift::{RedshiftExporter, RedshiftExporterBuilder};
#[cfg(feature = "s3")]
pub use s3::{S3Exporter, S3ExporterBuilder, S3Partitioning};
#[cfg(feature = "sqs")]
pub use sqs::{SqsExporter, SqsExporterBuilder};

/// The default record size limit of `LambdaLogExporter`,
/// `CloudWatchLogsExporter`, `EventBridgeExporter` and `SqsExporter`.
pub(crate) const DEFAULT_MAX_RECORD_SIZE_BYTES: usize = 256_000;
