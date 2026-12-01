//! Writes records to a `DynamoDB` table with `PutItem`.

use std::collections::HashMap;
use std::ops::Range;

use aws_durable_execution_sdk::BoxError;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::{Number, Value};

use super::call_error::call_error;
use crate::exporter::{ExportFuture, TelemetryExporter};
use crate::record::TelemetryRecord;
use crate::render::{OperationsFormat, render_value};

/// The default partition key attribute name.
const DEFAULT_PARTITION_KEY: &str = "pk";

/// The default sort key attribute name.
const DEFAULT_SORT_KEY: &str = "sk";

/// The default record size limit, in bytes.
const DEFAULT_MAX_RECORD_SIZE_BYTES: usize = 400_000;

/// The exporter writes a number as a number attribute when the number is
/// zero or its magnitude is in this range. It writes any other number as a
/// string attribute.
const NUMBER_ATTRIBUTE_MAGNITUDE: Range<f64> = 1e-130..1e126;

/// The most arrays and objects, each inside the previous one, that the
/// exporter writes as lists and maps in one item attribute. The count
/// starts at the attribute's own value. The exporter writes a deeper array
/// or object as a string attribute.
const MAX_CONTAINER_DEPTH: usize = 31;

/// Writes each record as one item to a `DynamoDB` table.
///
/// The item holds the `operationsByName` form of the record, one attribute
/// for each top-level field. It also holds the partition key attribute,
/// which is the execution ARN, and the sort key attribute, which is the
/// record's `emittedAt` time. If the record has a field with the name of a
/// key attribute, the key replaces it.
///
/// A number is a number attribute, with two exceptions that are string
/// attributes with the number's text: a magnitude of `1e126` or more, and
/// a magnitude below `1e-130` that is not zero. An array or object that is
/// more than 31 arrays and objects deep in one attribute is a string
/// attribute with its JSON text.
///
/// With a sort key, each record is a new item. So the table keeps the
/// history of an execution. Without a sort key, the table must have only
/// the partition key. Then each record replaces the previous record of the
/// same execution.
///
/// The record size limit applies to the JSON rendering of the record. It
/// does not apply to the size of the item that the exporter sends.
///
/// The function's role needs `dynamodb:PutItem` on the table.
#[derive(Debug)]
pub struct DynamoDbExporter {
    table_name: String,
    partition_key: String,
    sort_key: Option<String>,
    region: Option<String>,
    max_record_size_bytes: usize,
    client: tokio::sync::OnceCell<Client>,
}

/// Builds a [`DynamoDbExporter`].
#[derive(Debug)]
#[must_use]
pub struct DynamoDbExporterBuilder {
    table_name: String,
    partition_key: String,
    sort_key: Option<String>,
    region: Option<String>,
    max_record_size_bytes: usize,
    client: Option<Client>,
}

impl DynamoDbExporter {
    /// A builder for an exporter that writes to the table `table_name`.
    pub fn builder(table_name: impl Into<String>) -> DynamoDbExporterBuilder {
        DynamoDbExporterBuilder {
            table_name: table_name.into(),
            partition_key: DEFAULT_PARTITION_KEY.to_owned(),
            sort_key: Some(DEFAULT_SORT_KEY.to_owned()),
            region: None,
            max_record_size_bytes: DEFAULT_MAX_RECORD_SIZE_BYTES,
            client: None,
        }
    }

    /// The client: the configured one, or one built from the default
    /// credential and region chain on first use.
    async fn client(&self) -> &Client {
        self.client
            .get_or_init(|| async {
                let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
                if let Some(region) = &self.region {
                    loader = loader.region(aws_config::Region::new(region.clone()));
                }
                Client::new(&loader.load().await)
            })
            .await
    }

    /// The item for `record`.
    fn item(&self, record: &TelemetryRecord) -> Result<HashMap<String, AttributeValue>, BoxError> {
        // The scheduler truncated the record to the size of the
        // `operations_format` rendering. So the same format is rendered here.
        let rendered = render_value(record, self.operations_format())?;
        #[expect(
            clippy::expect_used,
            reason = "a record serializes as a struct, which is always a JSON object"
        )]
        let fields = rendered
            .as_object()
            .expect("a rendered record is a JSON object");
        let mut item = HashMap::with_capacity(fields.len() + 2);
        for (name, value) in fields {
            item.insert(name.clone(), attribute_value(value, 0));
        }
        item.insert(
            self.partition_key.clone(),
            AttributeValue::S(record.execution_arn.clone()),
        );
        if let Some(sort_key) = &self.sort_key {
            item.insert(
                sort_key.clone(),
                AttributeValue::S(record.emitted_at.clone()),
            );
        }
        Ok(item)
    }

    /// Writes `record` with one `PutItem` request.
    async fn put(&self, record: &TelemetryRecord) -> Result<(), BoxError> {
        let item = self.item(record)?;
        self.client()
            .await
            .put_item()
            .table_name(&self.table_name)
            .set_item(Some(item))
            .send()
            .await
            .map_err(|error| call_error("PutItem", &error))?;
        Ok(())
    }
}

/// The `DynamoDB` attribute value of a JSON value.
///
/// `depth` is the number of arrays and objects that contain `value` in its
/// item attribute. It is zero for the attribute's own value.
///
/// An object is a map (`M`), an array is a list (`L`), a string is a string
/// (`S`), a number is a number (`N`), a boolean is a boolean (`BOOL`) and
/// `null` is `NULL`. An empty string, array or object keeps its type.
///
/// The text of a number is the text `serde_json` writes. So an integer
/// keeps every digit. A number outside [`NUMBER_ATTRIBUTE_MAGNITUDE`] is a
/// string (`S`) with the same text.
///
/// An array or object at `depth` [`MAX_CONTAINER_DEPTH`] or more is a
/// string (`S`) with its JSON text. A string, number, boolean or `null`
/// keeps its type at every depth.
fn attribute_value(value: &Value, depth: usize) -> AttributeValue {
    match value {
        Value::Null => AttributeValue::Null(true),
        Value::Bool(flag) => AttributeValue::Bool(*flag),
        Value::String(text) => AttributeValue::S(text.clone()),
        Value::Number(number) if is_number_attribute(number) => {
            AttributeValue::N(number.to_string())
        }
        Value::Number(number) => AttributeValue::S(number.to_string()),
        Value::Array(_) | Value::Object(_) if depth >= MAX_CONTAINER_DEPTH => {
            AttributeValue::S(value.to_string())
        }
        Value::Array(items) => AttributeValue::L(
            items
                .iter()
                .map(|item| attribute_value(item, depth + 1))
                .collect(),
        ),
        Value::Object(fields) => AttributeValue::M(
            fields
                .iter()
                .map(|(name, field)| (name.clone(), attribute_value(field, depth + 1)))
                .collect(),
        ),
    }
}

/// Whether the exporter writes `number` as a number attribute: the number
/// is zero, or its magnitude is in [`NUMBER_ATTRIBUTE_MAGNITUDE`].
///
/// The comparison uses the `f64` nearest to the number. The text of a
/// float is the shortest text that reads back as the same `f64`. So the
/// float compares with a bound in the same way as its text does.
///
/// Without the `arbitrary_precision` feature of `serde_json`, every number
/// has an `f64` value, and every integer is in the range. A number with no
/// `f64` value is not a number attribute.
fn is_number_attribute(number: &Number) -> bool {
    number
        .as_f64()
        .is_some_and(|float| float == 0.0 || NUMBER_ATTRIBUTE_MAGNITUDE.contains(&float.abs()))
}

impl DynamoDbExporterBuilder {
    /// Sets the partition key attribute name. Its value is the execution
    /// ARN. The default is `pk`.
    pub fn partition_key(mut self, name: impl Into<String>) -> Self {
        self.partition_key = name.into();
        self
    }

    /// Sets the sort key attribute name. Its value is the record's
    /// `emittedAt` time. The default is `sk`.
    ///
    /// The exporter sends the name as given, including an empty name. To
    /// write no sort key, call
    /// [`without_sort_key`](Self::without_sort_key).
    pub fn sort_key(mut self, name: impl Into<String>) -> Self {
        self.sort_key = Some(name.into());
        self
    }

    /// Writes no sort key attribute. The table must then have only the
    /// partition key, and each record replaces the previous record of the
    /// same execution.
    pub fn without_sort_key(mut self) -> Self {
        self.sort_key = None;
        self
    }

    /// Sets the region of the client the exporter builds. Without it, the
    /// default region chain applies. A [`client`](Self::client) ignores it.
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    /// Sets the largest record, in bytes, before truncation. The default
    /// is 400,000.
    pub fn max_record_size_bytes(mut self, max: usize) -> Self {
        self.max_record_size_bytes = max;
        self
    }

    /// Uses `client` instead of building one from the default chain.
    ///
    /// The parameter type is re-exported at the crate root as
    /// [`DynamoDbClient`](crate::DynamoDbClient), so callers can name it
    /// without depending on `aws-sdk-dynamodb` directly.
    ///
    /// # Examples
    ///
    /// The SDK crate re-exports the configuration type. So this compiles
    /// with no direct `aws-config` or `aws-sdk-dynamodb` dependency:
    ///
    /// ```no_run
    /// use aws_durable_execution_sdk::SdkConfig;
    /// use aws_durable_execution_sdk_telemetry_exporter::{DynamoDbClient, DynamoDbExporter};
    ///
    /// let config = SdkConfig::builder().build();
    /// let exporter = DynamoDbExporter::builder("my-telemetry-table")
    ///     .client(DynamoDbClient::new(&config))
    ///     .build();
    /// # drop(exporter);
    /// ```
    pub fn client(mut self, client: crate::DynamoDbClient) -> Self {
        self.client = Some(client);
        self
    }

    /// Builds the exporter.
    pub fn build(self) -> DynamoDbExporter {
        DynamoDbExporter {
            table_name: self.table_name,
            partition_key: self.partition_key,
            sort_key: self.sort_key,
            region: self.region,
            max_record_size_bytes: self.max_record_size_bytes,
            client: tokio::sync::OnceCell::new_with(self.client),
        }
    }
}

impl TelemetryExporter for DynamoDbExporter {
    fn export<'a>(&'a self, record: &'a TelemetryRecord) -> ExportFuture<'a> {
        Box::pin(self.put(record))
    }

    fn max_record_size_bytes(&self) -> Option<usize> {
        Some(self.max_record_size_bytes)
    }

    fn operations_format(&self) -> OperationsFormat {
        OperationsFormat::ByName
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::render::tests::{op, record};
    use aws_sdk_dynamodb::operation::put_item::{PutItemError, PutItemOutput};
    use aws_sdk_dynamodb::types::error::ResourceNotFoundException;
    use aws_smithy_mocks::{RuleMode, mock, mock_client};
    use serde_json::json;

    fn default_exporter() -> DynamoDbExporter {
        DynamoDbExporter::builder("table").build()
    }

    fn text(value: &str) -> AttributeValue {
        AttributeValue::S(value.to_owned())
    }

    #[test]
    fn reports_its_limit_and_format() {
        let exporter = DynamoDbExporter::builder("t")
            .region("us-west-2")
            .max_record_size_bytes(10)
            .build();
        assert_eq!(exporter.max_record_size_bytes(), Some(10));
        assert_eq!(exporter.operations_format(), OperationsFormat::ByName);
        assert_eq!(exporter.region.as_deref(), Some("us-west-2"));
        assert_eq!(default_exporter().max_record_size_bytes(), Some(400_000));
    }

    #[test]
    fn the_item_has_the_by_name_record_and_both_keys() {
        let r = record(vec![op("a", "SUCCEEDED")]);
        let item = default_exporter().item(&r).ok().unwrap_or_default();
        assert_eq!(item.get("pk"), Some(&text("arn")));
        assert_eq!(item.get("sk"), Some(&text("2026-01-01T00:00:01.000Z")));
        assert_eq!(
            item.get("recordType"),
            Some(&text("DurableExecutionTelemetry"))
        );
        assert_eq!(item.get("executionArn"), Some(&text("arn")));
        assert_eq!(
            item.get("durationMs"),
            Some(&AttributeValue::N("1000".to_owned()))
        );
        assert!(matches!(
            item.get("operationsByName"),
            Some(AttributeValue::M(_))
        ));
        assert!(!item.contains_key("operations"));
    }

    #[test]
    fn the_key_attribute_names_are_configurable() {
        let r = record(Vec::new());
        let item = DynamoDbExporter::builder("t")
            .partition_key("arn")
            .sort_key("at")
            .build()
            .item(&r)
            .ok()
            .unwrap_or_default();
        assert_eq!(item.get("arn"), Some(&text("arn")));
        assert_eq!(item.get("at"), Some(&text("2026-01-01T00:00:01.000Z")));
        assert!(!item.contains_key("pk"));
        assert!(!item.contains_key("sk"));
    }

    #[test]
    fn without_a_sort_key_the_item_has_no_sort_key_attribute() {
        let r = record(Vec::new());
        let item = DynamoDbExporter::builder("t")
            .without_sort_key()
            .build()
            .item(&r)
            .ok()
            .unwrap_or_default();
        assert_eq!(item.get("pk"), Some(&text("arn")));
        assert!(!item.contains_key("sk"));
    }

    #[test]
    fn a_key_replaces_a_record_field_of_the_same_name() {
        let r = record(Vec::new());
        let item = DynamoDbExporter::builder("t")
            .partition_key("status")
            .sort_key("functionName")
            .build()
            .item(&r)
            .ok()
            .unwrap_or_default();
        assert_eq!(item.get("status"), Some(&text("arn")));
        assert_eq!(
            item.get("functionName"),
            Some(&text("2026-01-01T00:00:01.000Z"))
        );
    }

    #[test]
    fn json_values_convert_to_attribute_values() {
        let value = json!({
            "s": "x",
            "empty": "",
            "i": -5,
            "f": 1.5,
            "t": true,
            "n": null,
            "l": [1, "a", [], {}],
        });
        let converted = attribute_value(&value, 0);
        let expected = AttributeValue::M(HashMap::from([
            ("s".to_owned(), text("x")),
            ("empty".to_owned(), text("")),
            ("i".to_owned(), AttributeValue::N("-5".to_owned())),
            ("f".to_owned(), AttributeValue::N("1.5".to_owned())),
            ("t".to_owned(), AttributeValue::Bool(true)),
            ("n".to_owned(), AttributeValue::Null(true)),
            (
                "l".to_owned(),
                AttributeValue::L(vec![
                    AttributeValue::N("1".to_owned()),
                    text("a"),
                    AttributeValue::L(Vec::new()),
                    AttributeValue::M(HashMap::new()),
                ]),
            ),
        ]));
        assert_eq!(converted, expected);
    }

    #[test]
    fn an_integer_keeps_every_digit() {
        for (number, text) in [
            (json!(u64::MAX), "18446744073709551615"),
            (json!(i64::MIN), "-9223372036854775808"),
            (json!(9_007_199_254_740_993_i64), "9007199254740993"),
        ] {
            assert_eq!(
                attribute_value(&number, 0),
                AttributeValue::N(text.to_owned()),
                "{number}"
            );
        }
    }

    #[test]
    fn a_large_integer_nested_in_the_record_is_in_the_item() {
        let mut r = record(Vec::new());
        r.output = Some(json!({"list": [{"big": u64::MAX}]}));
        let item = default_exporter().item(&r).ok().unwrap_or_default();
        let big = AttributeValue::N("18446744073709551615".to_owned());
        let expected = AttributeValue::M(HashMap::from([(
            "list".to_owned(),
            AttributeValue::L(vec![AttributeValue::M(HashMap::from([(
                "big".to_owned(),
                big,
            )]))]),
        )]));
        assert_eq!(item.get("output"), Some(&expected));
    }

    #[test]
    fn a_number_outside_the_number_range_is_a_string() {
        for (number, text) in [
            (json!(1e126), "1e+126"),
            (json!(-1e126), "-1e+126"),
            (json!(1e200), "1e+200"),
            (json!(f64::MAX), "1.7976931348623157e+308"),
            (json!(1e-130_f64.next_down()), "9.999999999999999e-131"),
            (json!(-1e-130_f64.next_down()), "-9.999999999999999e-131"),
            (json!(1e-200), "1e-200"),
            (json!(f64::MIN_POSITIVE), "2.2250738585072014e-308"),
        ] {
            assert_eq!(
                attribute_value(&number, 0),
                AttributeValue::S(text.to_owned()),
                "{number}"
            );
        }
    }

    #[test]
    fn a_number_at_the_edge_of_the_number_range_is_a_number() {
        for (number, text) in [
            (json!(1e126_f64.next_down()), "9.999999999999998e+125"),
            (json!(-1e126_f64.next_down()), "-9.999999999999998e+125"),
            (json!(1e-130), "1e-130"),
            (json!(-1e-130), "-1e-130"),
            (json!(0.0), "0.0"),
            (json!(-0.0), "-0.0"),
            (json!(0), "0"),
        ] {
            assert_eq!(
                attribute_value(&number, 0),
                AttributeValue::N(text.to_owned()),
                "{number}"
            );
        }
    }

    /// `count` containers, each inside the previous one. They alternate
    /// between an array and an object with the key `k`. The innermost
    /// container holds the string `leaf`.
    fn nested(count: usize) -> Value {
        (0..count).fold(json!("leaf"), |inner, index| {
            if index % 2 == 0 {
                json!([inner])
            } else {
                json!({ "k": inner })
            }
        })
    }

    /// The value inside `levels` containers of `value`: the first element
    /// of a list, or the entry `k` of a map.
    fn descend(value: &AttributeValue, levels: usize) -> Option<&AttributeValue> {
        (0..levels).try_fold(value, |value, _| match value {
            AttributeValue::L(items) => items.first(),
            AttributeValue::M(fields) => fields.get("k"),
            _ => None,
        })
    }

    #[test]
    fn containers_up_to_the_depth_limit_keep_their_types() {
        let converted = attribute_value(&nested(MAX_CONTAINER_DEPTH), 0);
        assert_eq!(
            descend(&converted, MAX_CONTAINER_DEPTH),
            Some(&text("leaf"))
        );
    }

    #[test]
    fn an_array_past_the_depth_limit_is_its_json_text() {
        let converted = attribute_value(&nested(MAX_CONTAINER_DEPTH + 3), 0);
        // The innermost 3 containers are past the limit. The first of them
        // is an array.
        assert_eq!(
            descend(&converted, MAX_CONTAINER_DEPTH),
            Some(&text(&nested(3).to_string()))
        );
        assert_eq!(nested(3).to_string(), r#"[{"k":["leaf"]}]"#);
    }

    #[test]
    fn an_object_past_the_depth_limit_is_its_json_text() {
        // With one container fewer, the first container past the limit is
        // an object.
        let converted = attribute_value(&nested(MAX_CONTAINER_DEPTH + 2), 0);
        assert_eq!(
            descend(&converted, MAX_CONTAINER_DEPTH),
            Some(&text(r#"{"k":["leaf"]}"#))
        );
    }

    #[test]
    fn a_scalar_keeps_its_type_inside_the_deepest_container() {
        let scalars = json!(["s", 1, true, null]);
        let value = (1..MAX_CONTAINER_DEPTH).fold(scalars, |inner, _| json!([inner]));
        let converted = attribute_value(&value, 0);
        assert_eq!(
            descend(&converted, MAX_CONTAINER_DEPTH - 1),
            Some(&AttributeValue::L(vec![
                text("s"),
                AttributeValue::N("1".to_owned()),
                AttributeValue::Bool(true),
                AttributeValue::Null(true),
            ]))
        );
    }

    #[test]
    fn the_depth_of_a_result_counts_from_its_item_attribute() {
        // `operationsByName` and the summary of the name are the first two
        // containers of the attribute. So the result has two fewer levels
        // than the output, which is an attribute of its own.
        let levels = MAX_CONTAINER_DEPTH - 2;
        let mut operation = op("a", "SUCCEEDED");
        operation.result = Some(nested(levels + 1));
        let mut r = record(vec![operation]);
        r.output = Some(nested(levels + 1));
        let item = default_exporter().item(&r).ok().unwrap_or_default();

        let result = item
            .get("operationsByName")
            .and_then(|by_name| match by_name {
                AttributeValue::M(names) => names.get("a"),
                _ => None,
            })
            .and_then(|summary| match summary {
                AttributeValue::M(fields) => fields.get("result"),
                _ => None,
            });
        assert_eq!(
            result.and_then(|result| descend(result, levels)),
            Some(&text(&nested(1).to_string()))
        );
        assert_eq!(
            item.get("output")
                .and_then(|output| descend(output, levels + 1)),
            Some(&text("leaf"))
        );
    }

    #[tokio::test]
    async fn puts_the_item_in_the_table() {
        let put = mock!(Client::put_item)
            .match_requests(|req| {
                let item = req.item();
                req.table_name() == Some("table")
                    && item.is_some_and(|item| {
                        item.get("pk") == Some(&text("arn"))
                            && item.get("sk") == Some(&text("2026-01-01T00:00:01.000Z"))
                            && matches!(item.get("operationsByName"), Some(AttributeValue::M(m)) if m.contains_key("a"))
                    })
            })
            .then_output(|| PutItemOutput::builder().build());
        let client = mock_client!(aws_sdk_dynamodb, RuleMode::MatchAny, [&put]);
        let exporter = DynamoDbExporter::builder("table").client(client).build();

        let r = record(vec![op("a", "SUCCEEDED")]);
        assert!(exporter.export(&r).await.is_ok());
        assert_eq!(put.num_calls(), 1);
    }

    #[tokio::test]
    async fn a_failed_put_names_the_call_and_the_service_error() {
        let put = mock!(Client::put_item).then_error(|| {
            PutItemError::ResourceNotFoundException(ResourceNotFoundException::builder().build())
        });
        let client = mock_client!(aws_sdk_dynamodb, RuleMode::MatchAny, [&put]);
        let exporter = DynamoDbExporter::builder("table").client(client).build();

        let error = exporter
            .export(&record(Vec::new()))
            .await
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(error.starts_with("PutItem failed: "), "{error}");
        assert!(error.contains("ResourceNotFoundException"), "{error}");
        assert_eq!(put.num_calls(), 1);
    }

    #[tokio::test]
    async fn builds_a_client_from_the_default_chain() {
        let exporter = DynamoDbExporter::builder("table")
            .region("eu-west-1")
            .build();
        let client = exporter.client().await;
        assert_eq!(
            client.config().region().map(ToString::to_string).as_deref(),
            Some("eu-west-1")
        );
    }
}
