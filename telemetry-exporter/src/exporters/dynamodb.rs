//! Writes records to a `DynamoDB` table with `PutItem`.

use std::collections::HashMap;
use std::ops::RangeInclusive;

use aws_durable_execution_sdk::BoxError;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::Value;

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

/// The most significant digits of a number that the exporter writes as a
/// number attribute. The exporter writes a number with more significant
/// digits as a string attribute.
const MAX_NUMBER_ATTRIBUTE_DIGITS: usize = 38;

/// The decimal exponents of a number that the exporter writes as a number
/// attribute. For a number that is not zero, the exponent is that of its
/// first significant digit: 2 for `123.4`, and -3 for `0.00123`. So the
/// magnitude is at least `1e-130` and below `1e126`. For a zero, the
/// exponent is that of the last digit of its text: 0 for `0`, and -1 for
/// `0.0`. The exporter writes a number with an exponent outside this range
/// as a string attribute.
const NUMBER_ATTRIBUTE_EXPONENT: RangeInclusive<i64> = -130..=125;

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
/// A number is a number attribute, with four exceptions that are string
/// attributes with the number's text: a magnitude of `1e126` or more, a
/// magnitude below `1e-130` that is not zero, more than 38 significant
/// digits, and a zero whose text ends at a decimal place above `1e125` or
/// below `1e-130`, such as `0e126`. An array or object that is more than
/// 31 arrays and objects deep in one attribute is a string attribute with
/// its JSON text.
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
/// keeps every digit. A number that [`is_number_attribute`] does not
/// accept is a string (`S`) with the same text.
///
/// An array or object at `depth` [`MAX_CONTAINER_DEPTH`] or more is a
/// string (`S`) with its JSON text. A string, number, boolean or `null`
/// keeps its type at every depth.
fn attribute_value(value: &Value, depth: usize) -> AttributeValue {
    match value {
        Value::Null => AttributeValue::Null(true),
        Value::Bool(flag) => AttributeValue::Bool(*flag),
        Value::String(text) => AttributeValue::S(text.clone()),
        Value::Number(number) => {
            // The decision reads the same text that the attribute holds.
            // So the decision is about the number that the exporter sends.
            let text = number.to_string();
            if is_number_attribute(&text) {
                AttributeValue::N(text)
            } else {
                AttributeValue::S(text)
            }
        }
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

/// Whether the exporter writes the number with the text `text` as a number
/// attribute.
///
/// The cases:
///
/// - `text` is not a JSON number: `false`.
/// - The number is zero: `true` when the exponent of the last digit of
///   `text` is in [`NUMBER_ATTRIBUTE_EXPONENT`].
/// - Any other number: `true` when it has at most
///   [`MAX_NUMBER_ATTRIBUTE_DIGITS`] significant digits and the exponent of
///   its first significant digit is in [`NUMBER_ATTRIBUTE_EXPONENT`].
///
/// The function reads the digits of `text` and converts no digit to a
/// float. A float has about 17 significant digits. A `serde_json` number
/// can hold more digits than that when the `arbitrary_precision` feature of
/// `serde_json` is on. So a float would round such a number, and the answer
/// would be about a number that the exporter does not send.
fn is_number_attribute(text: &str) -> bool {
    decimal_shape(text).is_some_and(|(significant_digits, exponent)| {
        significant_digits <= MAX_NUMBER_ATTRIBUTE_DIGITS
            && NUMBER_ATTRIBUTE_EXPONENT.contains(&exponent)
    })
}

/// The number of significant digits of the JSON number `text`, and the
/// decimal exponent that [`NUMBER_ATTRIBUTE_EXPONENT`] describes.
///
/// A zero before the first non-zero digit or after the last non-zero digit
/// is not a significant digit. So `0.00120` has 2 significant digits, and a
/// zero has none.
///
/// The result is `None` when `text` is not a JSON number, or when the
/// exponent does not fit in an `i64`.
fn decimal_shape(text: &str) -> Option<(usize, i64)> {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (mantissa, ""),
    };
    let is_digits = |part: &str| part.bytes().all(|digit| digit.is_ascii_digit());
    // In a JSON number, the integer part is `0` or starts with another
    // digit.
    let has_extra_leading_zero = integer.len() > 1 && integer.starts_with('0');
    if integer.is_empty() || has_extra_leading_zero || !is_digits(integer) || !is_digits(fraction) {
        return None;
    }

    let digits = || integer.bytes().chain(fraction.bytes());
    let digit_count = integer.len() + fraction.len();
    let leading_zeros = digits().take_while(|&digit| digit == b'0').count();
    if leading_zeros == digit_count {
        // The number is zero. Its last digit is `fraction.len()` places
        // after the decimal point.
        let last_digit = exponent.checked_sub(signed_len(fraction.len()))?;
        return Some((0, last_digit));
    }
    let trailing_zeros = digits().rev().take_while(|&digit| digit == b'0').count();
    // The first significant digit is `leading_zeros` digits after the
    // first digit of `integer`, and that digit has the exponent
    // `integer.len() - 1` before `exponent` is added.
    let first_digit = exponent
        .checked_add(signed_len(integer.len()))?
        .checked_sub(signed_len(leading_zeros))?
        .checked_sub(1)?;
    Some((digit_count - leading_zeros - trailing_zeros, first_digit))
}

/// The count `len` of bytes in a part of a `str`, as an `i64`.
fn signed_len(len: usize) -> i64 {
    #[expect(
        clippy::expect_used,
        reason = "a str holds at most isize::MAX bytes, and isize::MAX fits in an i64"
    )]
    i64::try_from(len).expect("the length of a str fits in an i64")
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

    #[test]
    fn a_number_text_within_the_digit_limit_is_a_number() {
        let most_digits = "9".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS);
        for text in [
            most_digits.clone(),
            format!("-{most_digits}"),
            // Zeros after the last non-zero digit are not significant.
            format!("{most_digits}0000000000"),
            format!("1.5{}", "0".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS)),
            // Zeros before the first non-zero digit are not significant.
            format!("0.{}{most_digits}", "0".repeat(50)),
            // The largest and the smallest magnitude with the most digits.
            format!("9.{}e125", "9".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS - 1)),
            format!("1.{}1e-130", "0".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS - 2)),
        ] {
            assert!(is_number_attribute(&text), "{text}");
        }
    }

    #[test]
    fn a_number_text_past_the_digit_limit_is_not_a_number() {
        let too_many_digits = "9".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS + 1);
        for text in [
            too_many_digits.clone(),
            format!("-{too_many_digits}"),
            format!("{too_many_digits}0000000000"),
            format!("0.{}{too_many_digits}", "0".repeat(50)),
            format!("1.{}1", "0".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS - 1)),
            format!("1.{}1e10", "0".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS - 1)),
            format!("9.{}e125", "9".repeat(MAX_NUMBER_ATTRIBUTE_DIGITS)),
        ] {
            assert!(!is_number_attribute(&text), "{text}");
        }
    }

    #[test]
    fn the_range_of_a_number_text_is_that_of_its_first_significant_digit() {
        let zeros = |count: usize| "0".repeat(count);
        for (text, expected) in [
            ("9.9e125".to_owned(), true),
            ("1e126".to_owned(), false),
            ("10e125".to_owned(), false),
            ("0.1e127".to_owned(), false),
            (format!("1{}", zeros(125)), true),
            (format!("1{}", zeros(126)), false),
            (format!("1{}e-75", zeros(200)), true),
            (format!("1{}e-74", zeros(200)), false),
            ("1e-130".to_owned(), true),
            ("1.000e-130".to_owned(), true),
            ("10e-131".to_owned(), true),
            ("0.1e-129".to_owned(), true),
            ("0.9e-130".to_owned(), false),
            ("1e-131".to_owned(), false),
            ("1e-400".to_owned(), false),
            // A float rounds this text to `1e-130`.
            ("9.9999999999999999e-131".to_owned(), false),
            (format!("0.{}1", zeros(129)), true),
            (format!("0.{}1", zeros(130)), false),
            (format!("0.{}1e300", zeros(200)), true),
        ] {
            assert_eq!(is_number_attribute(&text), expected, "{text}");
        }
    }

    #[test]
    fn the_range_of_a_zero_text_is_that_of_its_last_digit() {
        let zeros = |count: usize| "0".repeat(count);
        for (text, expected) in [
            ("0".to_owned(), true),
            ("-0".to_owned(), true),
            ("0.0".to_owned(), true),
            ("-0.0".to_owned(), true),
            ("0e125".to_owned(), true),
            ("0e126".to_owned(), false),
            ("-0e126".to_owned(), false),
            ("0.00e127".to_owned(), true),
            ("0.00e128".to_owned(), false),
            ("0e-130".to_owned(), true),
            ("0e-131".to_owned(), false),
            ("0.0e-129".to_owned(), true),
            ("0.0e-130".to_owned(), false),
            (format!("0.{}", zeros(130)), true),
            (format!("0.{}", zeros(131)), false),
        ] {
            assert_eq!(is_number_attribute(&text), expected, "{text}");
        }
    }

    #[test]
    fn each_spelling_of_an_exponent_is_read() {
        for text in ["1E5", "1e+5", "1e005", "1.5E-3", "-1.5e+20"] {
            assert!(is_number_attribute(text), "{text}");
        }
    }

    #[test]
    fn an_exponent_that_does_not_fit_is_not_a_number() {
        for text in [
            "1e99999999999999999999",
            "1e-99999999999999999999",
            "0e99999999999999999999",
            "1e9223372036854775807",
            "0.1e-9223372036854775808",
            // The subtraction of the two leading zeros does not fit.
            "0.01e-9223372036854775808",
            "0.0e-9223372036854775808",
        ] {
            assert!(!is_number_attribute(text), "{text}");
        }
    }

    #[test]
    fn a_text_that_is_not_a_json_number_is_not_a_number() {
        for text in [
            "", "-", "--1", "+1", ".5", "1.", "1.e5", "1e", "1e+", "e5", "1.2.3", "1e5e5", "0x10",
            "007", "00.5", "-01", "NaN", "inf", " 1", "1 ", "١",
        ] {
            assert!(!is_number_attribute(text), "{text:?}");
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
