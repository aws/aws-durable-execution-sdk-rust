//! The exporters this crate ships.

#[cfg(any(feature = "cloudwatch-logs", feature = "dynamodb", feature = "sqs"))]
mod call_error;
#[cfg(feature = "cloudwatch-logs")]
mod cloudwatch_logs;
#[cfg(feature = "dynamodb")]
mod dynamodb;
mod lambda_log;
#[cfg(feature = "sqs")]
mod sqs;

#[cfg(feature = "cloudwatch-logs")]
pub use cloudwatch_logs::{CloudWatchLogsExporter, CloudWatchLogsExporterBuilder};
#[cfg(feature = "dynamodb")]
pub use dynamodb::{DynamoDbExporter, DynamoDbExporterBuilder};
pub use lambda_log::LambdaLogExporter;
#[cfg(feature = "sqs")]
pub use sqs::{SqsExporter, SqsExporterBuilder};

/// The default record size limit of `LambdaLogExporter`,
/// `CloudWatchLogsExporter` and `SqsExporter`.
pub const DEFAULT_MAX_RECORD_SIZE_BYTES: usize = 256_000;
