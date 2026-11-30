//! The exporters this crate ships.

#[cfg(any(feature = "cloudwatch-logs", feature = "s3"))]
mod call_error;
#[cfg(feature = "cloudwatch-logs")]
mod cloudwatch_logs;
mod lambda_log;
#[cfg(feature = "s3")]
mod s3;

#[cfg(feature = "cloudwatch-logs")]
pub use cloudwatch_logs::{CloudWatchLogsExporter, CloudWatchLogsExporterBuilder};
pub use lambda_log::LambdaLogExporter;
#[cfg(feature = "s3")]
pub use s3::{S3Exporter, S3ExporterBuilder, S3Partitioning};

/// The default record size limit of [`LambdaLogExporter`] and
/// `CloudWatchLogsExporter`.
pub const DEFAULT_MAX_RECORD_SIZE_BYTES: usize = 256_000;
