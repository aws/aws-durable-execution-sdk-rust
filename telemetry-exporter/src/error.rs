//! The error of an exporter builder.

use std::error::Error;
use std::fmt;

/// An exporter builder's `build` rejected its configuration.
///
/// `build` checks only the values that the builder holds. It makes no
/// network call. So this error means a value is missing or malformed, for
/// example a URL that does not parse. The `Display` text names the exporter
/// and the value.
///
/// # Examples
///
/// A function passes the error up with `?`, the same way as the error of
/// `Options::builder().build()`:
///
/// ```no_run
/// # #[cfg(feature = "http")]
/// # fn main() -> Result<(), aws_durable_execution_sdk::BoxError> {
/// use aws_durable_execution_sdk_telemetry_exporter::HttpExporter;
///
/// let exporter = HttpExporter::builder("https://example.com/telemetry").build()?;
/// # drop(exporter);
/// # Ok(())
/// # }
/// # #[cfg(not(feature = "http"))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ExporterConfigError {
    exporter: &'static str,
    message: String,
}

impl ExporterConfigError {
    /// An error of the builder of `exporter`. `exporter` is the type name
    /// of the exporter. The `Display` text names it, then gives `message`.
    #[cfg_attr(
        not(any(
            test,
            feature = "aurora",
            feature = "http",
            feature = "opensearch",
            feature = "otel",
            feature = "redshift"
        )),
        expect(
            dead_code,
            reason = "only a builder that checks its configuration calls it, and this build compiles none"
        )
    )]
    pub(crate) fn new(exporter: &'static str, message: impl Into<String>) -> Self {
        Self {
            exporter,
            message: message.into(),
        }
    }
}

impl fmt::Display for ExporterConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid exporter configuration: {}: {}",
            self.exporter, self.message
        )
    }
}

impl Error for ExporterConfigError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_names_the_exporter_and_the_message() {
        let error = ExporterConfigError::new("HttpExporter", "invalid URL");
        assert_eq!(
            error.to_string(),
            "invalid exporter configuration: HttpExporter: invalid URL"
        );
    }

    #[test]
    fn converts_to_a_boxed_error_that_is_send_and_sync() {
        let boxed: aws_durable_execution_sdk::BoxError = ExporterConfigError::new("X", "y").into();
        assert_eq!(boxed.to_string(), "invalid exporter configuration: X: y");
    }
}
