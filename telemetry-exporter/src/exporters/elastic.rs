//! Writes records to an Elastic index with the Index API.

use std::fmt;
use std::time::Duration;

use aws_durable_execution_sdk::BoxError;
use aws_smithy_types::base64;

use crate::exporter::{ExportFuture, TelemetryExporter};
use crate::http::{HttpSender, REDACTED, check_request};
use crate::record::TelemetryRecord;
use crate::render::{OperationsFormat, render_json};

/// The default index name.
const DEFAULT_INDEX_NAME: &str = "durable-execution-telemetry";

/// The default record size limit. The exporter truncates a larger record
/// before it sends the record.
const ELASTIC_DEFAULT_MAX_RECORD_SIZE_BYTES: usize = 10_000_000;

/// The default request timeout.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// The most characters of a response body that an error message includes.
const MAX_ERROR_BODY_CHARS: usize = 500;

/// How the exporter authenticates.
#[derive(Clone, PartialEq, Eq)]
enum Auth {
    /// An Elastic API key: the base64-encoded `id:api_key` value.
    ApiKey(String),
    /// HTTP basic authentication.
    Basic { username: String, password: String },
}

impl fmt::Debug for Auth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ApiKey(_) => formatter
                .debug_tuple("ApiKey")
                .field(&"<redacted>")
                .finish(),
            Self::Basic { username, .. } => formatter
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &"<redacted>")
                .finish(),
        }
    }
}

/// Writes each record as one document in an Elastic index. The destination
/// can be Elastic Cloud Hosted, Elastic Cloud Serverless or a self-managed
/// Elasticsearch cluster.
///
/// The request is `PUT {endpoint}/{index}/_doc/{id}`. The id is the
/// execution ARN, percent-encoded. A later record of the same execution
/// has the same id, so it replaces the earlier document. The body is the
/// `operations` array form of the record.
///
/// The default authentication is an API key. Pass the `encoded` value that
/// `POST /_security/api_key` returns, which is the base64 form of
/// `id:api_key`, to [`api_key`](ElasticExporterBuilder::api_key). The
/// exporter sends it as `Authorization: ApiKey <value>`.
/// [`basic_auth`](ElasticExporterBuilder::basic_auth) sends HTTP basic
/// authentication instead. The exporter does not create the index or set
/// its mapping.
///
/// The endpoint must answer with a status from 200 to 299. Any other
/// status is an export error that names the status and includes the first
/// 500 characters of the response body. The exporter does not follow
/// redirects and does not retry.
///
/// # Examples
///
/// ```no_run
/// use aws_durable_execution_sdk_telemetry_exporter::ElasticExporter;
///
/// let exporter = ElasticExporter::builder("https://my-deployment.es.us-east-1.aws.elastic.cloud")
///     .index_name("telemetry")
///     .api_key("VnVhQ2ZHY0JDZGJrUW0tZTVhT3g6dWkybHAyYXhUTm1zeWFrdzl0dk5udw==")
///     .build()?;
/// # drop(exporter);
/// # Ok::<(), aws_durable_execution_sdk::BoxError>(())
/// ```
pub struct ElasticExporter {
    endpoint: String,
    index_name: String,
    auth: Auth,
    max_record_size_bytes: usize,
    sender: HttpSender,
}

/// Builds an [`ElasticExporter`].
#[must_use]
pub struct ElasticExporterBuilder {
    endpoint: String,
    index_name: String,
    auth: Auth,
    timeout: Duration,
    max_record_size_bytes: usize,
}

// The endpoint is a URL, and a URL can hold a credential in its user
// information or its query. A derived `Debug` would print it. So `Debug`
// is written by hand, and prints `<redacted>` in place of the endpoint.
//
// Each `fmt` names every field in its pattern. So a new field does not
// compile until `fmt` handles it.
impl fmt::Debug for ElasticExporter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            endpoint: _,
            index_name,
            auth,
            max_record_size_bytes,
            sender,
        } = self;
        formatter
            .debug_struct("ElasticExporter")
            .field("endpoint", &REDACTED)
            .field("index_name", index_name)
            .field("auth", auth)
            .field("max_record_size_bytes", max_record_size_bytes)
            .field("sender", sender)
            .finish()
    }
}

impl fmt::Debug for ElasticExporterBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            endpoint: _,
            index_name,
            auth,
            timeout,
            max_record_size_bytes,
        } = self;
        formatter
            .debug_struct("ElasticExporterBuilder")
            .field("endpoint", &REDACTED)
            .field("index_name", index_name)
            .field("auth", auth)
            .field("timeout", timeout)
            .field("max_record_size_bytes", max_record_size_bytes)
            .finish()
    }
}

impl ElasticExporter {
    /// A builder for an exporter that writes to the cluster at `endpoint`,
    /// for example `https://my-deployment.es.us-east-1.aws.elastic.cloud`.
    /// One trailing slash is removed.
    ///
    /// The authentication is an API key, which is empty until
    /// [`api_key`](ElasticExporterBuilder::api_key) sets it.
    /// [`build`](ElasticExporterBuilder::build) returns an error for an
    /// empty API key.
    pub fn builder(endpoint: impl Into<String>) -> ElasticExporterBuilder {
        ElasticExporterBuilder {
            endpoint: endpoint.into(),
            index_name: DEFAULT_INDEX_NAME.to_owned(),
            auth: Auth::ApiKey(String::new()),
            timeout: DEFAULT_TIMEOUT,
            max_record_size_bytes: ELASTIC_DEFAULT_MAX_RECORD_SIZE_BYTES,
        }
    }

    /// The URL of the document for `execution_arn`. The index name and the
    /// id are each one encoded path segment. `build` rejects an endpoint
    /// with a query or a fragment. So the path here follows the authority
    /// or the path of the endpoint.
    fn document_url(&self, execution_arn: &str) -> String {
        format!(
            "{}/{}/_doc/{}",
            self.endpoint,
            encode_uri_component(&self.index_name),
            encode_uri_component(execution_arn)
        )
    }

    /// The value of the `Authorization` header. `build` rejects an empty
    /// API key. So the key here is not empty.
    fn authorization(&self) -> String {
        match &self.auth {
            Auth::ApiKey(key) => format!("ApiKey {key}"),
            Auth::Basic { username, password } => {
                format!("Basic {}", base64::encode(format!("{username}:{password}")))
            }
        }
    }

    /// The headers of each request: the `Content-Type` and the
    /// `Authorization`.
    fn request_headers(&self) -> Vec<(String, String)> {
        vec![
            ("Content-Type".to_owned(), "application/json".to_owned()),
            ("Authorization".to_owned(), self.authorization()),
        ]
    }

    /// Indexes `record` and checks the status.
    async fn index(&self, record: &TelemetryRecord) -> Result<(), BoxError> {
        // The scheduler truncated the record to the size of the Array
        // rendering. So the same format is rendered here.
        let body = render_json(record, OperationsFormat::Array)?;
        let url = self.document_url(&record.execution_arn);
        let headers = self.request_headers();
        let response = self
            .sender
            .send("PUT", &url, &headers, body)
            .await
            .map_err(|error| format!("ElasticExporter: {error}"))?;
        if response.is_success() {
            Ok(())
        } else {
            let detail: String = response.body.chars().take(MAX_ERROR_BODY_CHARS).collect();
            let separator = if detail.is_empty() { "" } else { ": " };
            Err(format!(
                "ElasticExporter: index request returned status {}{separator}{detail}",
                response.status
            )
            .into())
        }
    }
}

/// Percent-encodes `text` as a URL path segment. It keeps `A-Z a-z 0-9` and
/// `- _ . ! ~ * ' ( )`, and encodes every other byte of the UTF-8 form.
fn encode_uri_component(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for &byte in text.as_bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(hex_digit(byte >> 4));
            encoded.push(hex_digit(byte & 0x0f));
        }
    }
    encoded
}

/// The upper-case hexadecimal digit of `value`, which is less than 16.
fn hex_digit(value: u8) -> char {
    #[expect(
        clippy::expect_used,
        reason = "both callers pass a value below 16, which is a hexadecimal digit"
    )]
    char::from_digit(u32::from(value), 16)
        .expect("value is below 16")
        .to_ascii_uppercase()
}

impl ElasticExporterBuilder {
    /// Sets the index name. The default is `durable-execution-telemetry`.
    pub fn index_name(mut self, index_name: impl Into<String>) -> Self {
        self.index_name = index_name.into();
        self
    }

    /// Authenticates with an Elastic API key. `encoded` is the `encoded`
    /// field of the `POST /_security/api_key` response, the base64 form of
    /// `id:api_key`. This is the default authentication.
    pub fn api_key(mut self, encoded: impl Into<String>) -> Self {
        self.auth = Auth::ApiKey(encoded.into());
        self
    }

    /// Authenticates with HTTP basic authentication instead of an API key.
    pub fn basic_auth(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Auth::Basic {
            username: username.into(),
            password: password.into(),
        };
        self
    }

    /// Sets the request timeout. The default is 10 seconds.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the largest record, in bytes, before truncation. The default
    /// is 10,000,000.
    pub fn max_record_size_bytes(mut self, max: usize) -> Self {
        self.max_record_size_bytes = max;
        self
    }

    /// Builds the exporter.
    ///
    /// # Errors
    ///
    /// Returns an error in each of these cases:
    ///
    /// - The endpoint has a query or a fragment.
    /// - The authentication is an API key and the key is empty.
    /// - The document URL, which is the endpoint followed by the encoded
    ///   index name, does not parse or does not start with `http://` or
    ///   `https://`.
    /// - The authentication is an API key and the key is not a valid header
    ///   value, for example because it holds a line break.
    pub fn build(self) -> Result<ElasticExporter, BoxError> {
        // The exporter appends the document path to the endpoint. After a
        // query or a fragment, that path would be part of the query or the
        // fragment. So the request would not name the document.
        if self.endpoint.contains(['?', '#']) {
            return Err("ElasticExporter: the endpoint must not have a query or a fragment".into());
        }
        if matches!(&self.auth, Auth::ApiKey(key) if key.is_empty()) {
            return Err("ElasticExporter: no API key is set".into());
        }
        let endpoint = match self.endpoint.strip_suffix('/') {
            Some(trimmed) => trimmed.to_owned(),
            None => self.endpoint,
        };
        let exporter = ElasticExporter {
            endpoint,
            index_name: self.index_name,
            auth: self.auth,
            max_record_size_bytes: self.max_record_size_bytes,
            sender: HttpSender::new(self.timeout),
        };
        // The document URL of each record is this URL followed by the
        // percent-encoded document id. The encoded id holds only characters
        // that are valid in a URL. So when this URL is valid, the URL of
        // each record is valid. Each record is sent with the headers that
        // are checked here.
        check_request(
            "PUT",
            &exporter.document_url(""),
            &exporter.request_headers(),
        )
        .map_err(|error| format!("ElasticExporter: {error}"))?;
        Ok(exporter)
    }
}

impl TelemetryExporter for ElasticExporter {
    fn export<'a>(&'a self, record: &'a TelemetryRecord) -> ExportFuture<'a> {
        Box::pin(self.index(record))
    }

    fn max_record_size_bytes(&self) -> Option<usize> {
        Some(self.max_record_size_bytes)
    }
}

#[cfg(test)]
#[expect(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "a test fails by panicking"
)]
mod tests {
    use super::*;
    use crate::http::tests::{Reply, ok, reply, serve_once};
    use crate::render::tests::{op, record};
    use serde_json::Value;
    use std::time::{SystemTime, UNIX_EPOCH};

    const ARN: &str = "arn:aws:lambda:us-east-1:123456789012:function:f:1/durable-execution/e/i";
    const ENCODED_ARN: &str = "arn%3Aaws%3Alambda%3Aus-east-1%3A123456789012%3Afunction%3Af%3A1%2Fdurable-execution%2Fe%2Fi";

    /// A secret for the tests. No test depends on its value.
    fn secret() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after UNIX_EPOCH")
            .as_nanos();
        format!("secret-{nanos}")
    }

    /// The endpoint of a [`serve_once`] URL: scheme and authority only.
    fn endpoint_of(url: &str) -> String {
        url.strip_suffix("/path?q=1").expect("test URL").to_owned()
    }

    /// The header lines of a raw request whose name is `name`.
    fn header_values(request: &str, name: &str) -> Vec<String> {
        let (head, _) = request.split_once("\r\n\r\n").expect("head and body");
        head.lines()
            .skip(1)
            .filter_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name)
                    .then(|| value.trim().to_owned())
            })
            .collect()
    }

    fn body_of(request: &str) -> Value {
        let (_, body) = request.split_once("\r\n\r\n").expect("head and body");
        serde_json::from_str(body).expect("json body")
    }

    #[test]
    fn defaults_match_the_documented_values() {
        let builder = ElasticExporter::builder("https://x.example");
        assert_eq!(builder.auth, Auth::ApiKey(String::new()));
        let exporter = builder.api_key("abc").build().expect("built");
        assert_eq!(exporter.endpoint, "https://x.example");
        assert_eq!(exporter.index_name, "durable-execution-telemetry");
        assert_eq!(exporter.sender.timeout(), Duration::from_secs(10));
        assert_eq!(exporter.max_record_size_bytes(), Some(10_000_000));
        assert_eq!(exporter.operations_format(), OperationsFormat::Array);
    }

    #[test]
    fn builder_settings_reach_the_exporter() {
        let password = secret();
        let exporter = ElasticExporter::builder("https://x.example/")
            .index_name("idx")
            .basic_auth("user", &password)
            .timeout(Duration::from_millis(250))
            .max_record_size_bytes(99)
            .build()
            .expect("built");
        assert_eq!(exporter.endpoint, "https://x.example");
        assert_eq!(exporter.index_name, "idx");
        assert_eq!(
            exporter.auth,
            Auth::Basic {
                username: "user".to_owned(),
                password
            }
        );
        assert_eq!(exporter.sender.timeout(), Duration::from_millis(250));
        assert_eq!(exporter.max_record_size_bytes(), Some(99));
    }

    #[test]
    fn the_api_key_setter_replaces_basic_auth() {
        let password = secret();
        let exporter = ElasticExporter::builder("https://x.example")
            .basic_auth("user", &password)
            .api_key("abc")
            .build()
            .expect("built");
        assert_eq!(exporter.auth, Auth::ApiKey("abc".to_owned()));
    }

    #[test]
    fn only_one_trailing_slash_is_removed() {
        let exporter = ElasticExporter::builder("https://x.example//")
            .api_key("abc")
            .build()
            .expect("built");
        assert_eq!(exporter.endpoint, "https://x.example/");
    }

    #[test]
    fn debug_output_hides_the_api_key_and_the_password() {
        let key = secret();
        let exporter = ElasticExporter::builder("https://x.example")
            .api_key(&key)
            .build()
            .expect("built");
        let text = format!("{exporter:?}");
        assert!(text.contains("ApiKey"), "{text}");
        assert!(!text.contains(&key), "{text}");

        let password = secret();
        let exporter = ElasticExporter::builder("https://x.example")
            .basic_auth("user", &password)
            .build()
            .expect("built");
        let text = format!("{exporter:?}");
        assert!(text.contains("user"), "{text}");
        assert!(!text.contains(&password), "{text}");
    }

    #[test]
    fn the_document_url_encodes_the_execution_arn() {
        let exporter = ElasticExporter::builder("https://x.example/")
            .index_name("idx")
            .api_key("abc")
            .build()
            .expect("built");
        assert_eq!(
            exporter.document_url(ARN),
            format!("https://x.example/idx/_doc/{ENCODED_ARN}")
        );
    }

    #[test]
    fn the_document_url_encodes_the_index_name_as_one_segment() {
        let exporter = ElasticExporter::builder("https://x.example")
            .index_name("a/b?c#d")
            .api_key("abc")
            .build()
            .expect("built");
        assert_eq!(
            exporter.document_url("e"),
            "https://x.example/a%2Fb%3Fc%23d/_doc/e"
        );
    }

    #[test]
    fn debug_output_omits_the_endpoint() {
        let key = secret();
        let password = secret();
        let with_query =
            ElasticExporter::builder("https://user:url-secret@x.example/?token=query-secret")
                .api_key(&key);
        let with_query_text = format!("{with_query:?}");
        let endpoint = "https://user:url-secret@x.example/";
        let builder = ElasticExporter::builder(endpoint).api_key(&key);
        let builder_text = format!("{builder:?}");
        let exporter_text = format!("{:?}", builder.build().expect("built"));
        let basic = ElasticExporter::builder(endpoint).basic_auth("user", &password);
        let basic_builder_text = format!("{basic:?}");
        let basic_text = format!("{basic_builder_text}{:?}", basic.build().expect("built"));
        for text in [with_query_text, builder_text, exporter_text, basic_text] {
            assert!(
                text.contains(r#"endpoint: "<redacted>""#),
                "Debug output should show the redacted endpoint"
            );
            for hidden in ["url-secret", "query-secret", "x.example", &key, &password] {
                assert!(
                    !text.contains(hidden),
                    "Debug output should not contain a secret"
                );
            }
        }
    }

    #[test]
    fn an_endpoint_with_a_query_or_fragment_is_a_build_error() {
        for endpoint in ["http://127.0.0.1:1?x=1", "http://127.0.0.1:1#f"] {
            let error = ElasticExporter::builder(endpoint)
                .api_key("abc")
                .build()
                .expect_err("bad endpoint");
            assert_eq!(
                error.to_string(),
                "ElasticExporter: the endpoint must not have a query or a fragment"
            );
        }
    }

    #[test]
    fn an_endpoint_that_does_not_parse_is_a_build_error() {
        let error = ElasticExporter::builder("my-deployment.es.us-east-1.aws.elastic.cloud")
            .api_key("abc")
            .build()
            .expect_err("no scheme");
        let text = error.to_string();
        assert!(text.starts_with("ElasticExporter: invalid URL: "), "{text}");
    }

    #[test]
    fn an_endpoint_without_an_http_scheme_is_a_build_error() {
        let error = ElasticExporter::builder("htps://x.example")
            .api_key("abc")
            .build()
            .expect_err("misspelled scheme");
        assert_eq!(
            error.to_string(),
            "ElasticExporter: invalid URL: the URL must start with http:// or https://"
        );
    }

    #[test]
    fn an_api_key_that_is_not_a_header_value_is_a_build_error() {
        let error = ElasticExporter::builder("https://x.example")
            .api_key("bad\nvalue")
            .build()
            .expect_err("line break in the key");
        assert_eq!(
            error.to_string(),
            "ElasticExporter: invalid header \"Authorization\""
        );
    }

    #[tokio::test]
    async fn an_index_name_with_reserved_characters_cannot_change_the_path() {
        let (url, server) = serve_once(ok("{}")).await;
        let exporter = ElasticExporter::builder(endpoint_of(&url))
            .index_name("a/b?c#d")
            .api_key("abc")
            .build()
            .expect("built");
        let mut execution = record(vec![]);
        execution.execution_arn = "e".to_owned();
        exporter.export(&execution).await.expect("exported");
        let request = server.await.expect("server");
        assert!(
            request.starts_with("PUT /a%2Fb%3Fc%23d/_doc/e HTTP/1.1\r\n"),
            "{request}"
        );
    }

    #[test]
    fn uri_component_encoding_keeps_unreserved_characters_and_encodes_the_rest() {
        assert_eq!(
            encode_uri_component("aZ09-_.!~*'() :/?#é"),
            "aZ09-_.!~*'()%20%3A%2F%3F%23%C3%A9"
        );
    }

    #[tokio::test]
    async fn puts_the_array_form_with_an_api_key() {
        let (url, server) = serve_once(ok("{\"result\":\"created\"}")).await;
        let key = secret();
        let exporter = ElasticExporter::builder(endpoint_of(&url))
            .index_name("idx")
            .api_key(&key)
            .build()
            .expect("built");
        let mut execution = record(vec![op("fetch", "SUCCEEDED")]);
        execution.execution_arn = ARN.to_owned();
        exporter.export(&execution).await.expect("exported");
        let request = server.await.expect("server");
        assert!(
            request.starts_with(&format!("PUT /idx/_doc/{ENCODED_ARN} HTTP/1.1\r\n")),
            "{request}"
        );
        assert_eq!(
            header_values(&request, "authorization"),
            [format!("ApiKey {key}")]
        );
        assert_eq!(
            header_values(&request, "content-type"),
            ["application/json"]
        );
        let body = body_of(&request);
        assert_eq!(body["executionArn"], ARN);
        assert!(body["operations"].is_array(), "{body}");
        assert!(body.get("operationsByName").is_none(), "{body}");
    }

    #[tokio::test]
    async fn sends_basic_auth() {
        let (url, server) = serve_once(reply(201, "Created", "")).await;
        let password = secret();
        let exporter = ElasticExporter::builder(endpoint_of(&url))
            .basic_auth("user", &password)
            .build()
            .expect("built");
        exporter
            .export(&record(vec![op("fetch", "SUCCEEDED")]))
            .await
            .expect("a 201 is a success");
        let request = server.await.expect("server");
        let authorization = header_values(&request, "authorization");
        assert_eq!(authorization.len(), 1, "{request}");
        let token = authorization[0]
            .strip_prefix("Basic ")
            .expect("the basic scheme");
        assert_eq!(
            base64::decode(token).expect("base64"),
            format!("user:{password}").into_bytes()
        );
    }

    #[test]
    fn an_empty_api_key_is_a_build_error() {
        for builder in [
            ElasticExporter::builder("https://x.example"),
            ElasticExporter::builder("https://x.example").api_key(""),
        ] {
            let error = builder.build().expect_err("no API key");
            assert_eq!(error.to_string(), "ElasticExporter: no API key is set");
        }
    }

    #[tokio::test]
    async fn a_failed_status_names_the_status_and_the_start_of_the_body() {
        let body = "x".repeat(600);
        let (url, _server) = serve_once(reply(403, "Forbidden", &body)).await;
        let exporter = ElasticExporter::builder(endpoint_of(&url))
            .api_key(secret())
            .build()
            .expect("built");
        let error = exporter
            .export(&record(vec![]))
            .await
            .expect_err("a 403 fails");
        assert_eq!(
            error.to_string(),
            format!(
                "ElasticExporter: index request returned status 403: {}",
                &body[..500]
            )
        );
    }

    #[tokio::test]
    async fn a_failed_status_with_no_body_names_only_the_status() {
        let (url, _server) = serve_once(reply(500, "Internal Server Error", "")).await;
        let exporter = ElasticExporter::builder(endpoint_of(&url))
            .api_key(secret())
            .build()
            .expect("built");
        let error = exporter
            .export(&record(vec![]))
            .await
            .expect_err("a 500 fails");
        assert_eq!(
            error.to_string(),
            "ElasticExporter: index request returned status 500"
        );
    }

    #[tokio::test]
    async fn a_request_that_does_not_finish_is_an_export_error() {
        let (url, _server) = serve_once(Reply::Silent).await;
        let exporter = ElasticExporter::builder(endpoint_of(&url))
            .api_key(secret())
            .timeout(Duration::from_millis(50))
            .build()
            .expect("built");
        let error = exporter
            .export(&record(vec![]))
            .await
            .expect_err("times out");
        assert_eq!(
            error.to_string(),
            "ElasticExporter: request timed out after 50ms"
        );
    }
}
