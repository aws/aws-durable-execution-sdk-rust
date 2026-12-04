# Durable Execution Telemetry for the Rust SDK

`aws-durable-execution-sdk-telemetry-exporter` is a plugin for the
[AWS Lambda Durable Functions Rust SDK](../README.md). It builds one
telemetry record per durable execution and sends the record to one or more
exporters.

A record is a complete snapshot of one execution. It holds the execution's
identity, status, start and end times, input, output, error, and
operations. The schema is the one the JavaScript, Python and Java telemetry
exporters write: `recordType` `DurableExecutionTelemetry`, `schemaVersion`
`1.0`.

The crate is not published to crates.io yet. Depend on it by path or by git.

## Usage

Register `DurableExecutionTelemetry` as a plugin factory:

```rust,no_run
use aws_durable_execution_sdk as durable;
use aws_durable_execution_sdk_telemetry_exporter::DurableExecutionTelemetry;

async fn handler(event: u32, ctx: durable::DurableContext) -> Result<u32, durable::BoxError> {
    let next = ctx
        .step(move |_| async move { Ok(event + 1) })
        .name("increment")
        .await?;
    Ok(next)
}

#[tokio::main]
async fn main() -> Result<(), durable::BoxError> {
    let options = durable::Options::builder()
        .plugin(DurableExecutionTelemetry::builder().build())
        .build()?;
    durable::run_with_options(handler, options).await
}
```

Without an exporter, the plugin writes each record as one JSON line to
standard output. Lambda sends standard output to the function's log group.

## Exporters

| Exporter | Cargo feature | Destination | IAM permissions |
| --- | --- | --- | --- |
| `LambdaLogExporter` (default) | None | Standard output, one JSON line per record | None |
| `AuroraExporter` | `aurora` | One row per execution in an Aurora PostgreSQL or MySQL table, through the RDS Data API | `rds-data:ExecuteStatement`, and `secretsmanager:GetSecretValue` on the secret |
| `CloudWatchLogsExporter` | `cloudwatch-logs` | An existing log group you choose, one stream per UTC day | `logs:CreateLogStream`, `logs:PutLogEvents` |
| `DynamoDbExporter` | `dynamodb` | A `DynamoDB` table you choose, one item per record | `dynamodb:PutItem` |
| `EventBridgeExporter` | `eventbridge` | An event bus you choose, one event per record | `events:PutEvents` |
| `FileExporter` | `file` | Files in a directory: one NDJSON file per UTC day, or one JSON file per execution | None. The function needs write access to the directory. |
| `FirehoseExporter` | `firehose` | A Firehose delivery stream you choose, one newline-terminated JSON record per call | `firehose:PutRecord` |
| `HttpExporter` | `http` | An HTTP or HTTPS endpoint, one `POST` or `PUT` per record | None |
| `OpenSearchExporter` | `opensearch` | An Amazon OpenSearch Service index, one document per execution | `es:ESHttpPut` on the index (with the default `SigV4` authentication) |
| `OtelExporter` | `otel` | An OTLP/HTTP logs endpoint, one `POST` per record | None |
| `RedshiftExporter` | `redshift` | A Redshift table you choose, one row per execution | `redshift-data:ExecuteStatement`, plus `redshift-serverless:GetCredentials` (Serverless) or `redshift:GetClusterCredentialsWithIAM` (provisioned cluster) |
| `S3Exporter` | `s3` | A bucket you choose, one object per execution | `s3:PutObject` |
| `SqsExporter` | `sqs` | An SQS queue you choose, one message per record | `sqs:SendMessage` |

`CloudWatchLogsExporter` does not create the log group. Create the group
before the function runs.

`SqsExporter` writes the characters U+FFFE and U+FFFF in the message body
as the JSON escapes `\ufffe` and `\uffff`. A JSON parser reads each escape
as the same character. Its size limit applies to the body with those
escapes.

No cargo feature is on by default. An exporter that needs a service client
or an extra part of `tokio` is behind its own feature, so a build compiles
only the dependencies of the exporters it enables. To use an exporter,
enable its feature:

```toml
aws-durable-execution-sdk-telemetry-exporter = { path = "...", features = ["aurora", "cloudwatch-logs", "dynamodb", "eventbridge", "file", "firehose", "http", "opensearch", "otel", "redshift", "s3", "sqs"] }
```

The `build` method of each exporter builder returns
`Result<_, ExporterConfigError>`, except the `build` method of
`FileExporterBuilder`, which returns the exporter. `build` returns an error
when it can tell from the configuration alone that every export would
fail. It makes no network call. `ExporterConfigError` implements
`std::error::Error`, so `?` converts it to `BoxError`:

```rust,no_run
# #[cfg(feature = "http")]
# {
use std::time::Duration;

use aws_durable_execution_sdk as durable;
use aws_durable_execution_sdk_telemetry_exporter::{
    DurableExecutionTelemetry, HttpExporter,
};

fn telemetry() -> Result<DurableExecutionTelemetry, durable::BoxError> {
    let exporter = HttpExporter::builder("https://example.com/telemetry")
        .header("Authorization", "Bearer token")
        .timeout(Duration::from_secs(5))
        .build()?;
    Ok(DurableExecutionTelemetry::builder().exporter(exporter).build())
}
# }
```

`DynamoDbExporter` writes each record as one item. The item has the
attributes of the record and a partition key attribute (`pk`), which holds
the execution ARN. It also has a sort key attribute (`sk`), which holds the
`emittedAt` time. So each record is a new item, and the table keeps the
history of an execution. Call `without_sort_key` to write no sort key. The
table then has only the partition key, and each record replaces the
previous record of the same execution. `partition_key` and `sort_key`
rename the attributes.

`FileExporter` writes to a directory, for example an EFS mount or `/tmp`.
In the default `FileMode::Ndjson` mode, it appends each record as one line
to `{directory}/{YYYY-MM-DD}.ndjson`. The date is the first 10 characters of
the record's `emittedAt`. In `FileMode::Json` mode, it writes each
execution to `{directory}/{name}.json` as JSON indented by 2 spaces, and
each later record of that execution replaces the file. The name is the
execution name, or the execution ARN when there is no name. Each character
outside `a-z`, `A-Z`, `0-9`, `.`, `_` and `-` becomes `_`. The exporter
creates the directory and its parents before the first write.

```rust,no_run
# #[cfg(feature = "file")]
# {
use aws_durable_execution_sdk_telemetry_exporter::{
    DurableExecutionTelemetry, FileExporter, FileMode,
};

let telemetry = DurableExecutionTelemetry::builder()
    .exporter(
        FileExporter::builder("/mnt/efs/telemetry")
            .mode(FileMode::Json)
            .build(),
    )
    .build();
# }
```

`HttpExporter` sends each record as a JSON body. It has these builder
methods:

| Builder method | Default | Effect |
| --- | --- | --- |
| `method` | `HttpMethod::Post` | `Post` or `Put`. |
| `header` | `Content-Type: application/json` | Adds a header. A header with the same name, ignoring case, replaces an earlier one, including the default `Content-Type`. |
| `timeout` | 10 seconds | Fails a request that does not finish in this time. |
| `operations_format` | `OperationsFormat::Array` | `Array` sends `operations`. `ByName` sends `operationsByName`. |
| `max_record_size_bytes` | No limit | Truncates a larger record before sending. |

`build` returns an error when the URL does not parse, when the URL does not
start with `http://` or `https://`, or when a header name or value is
invalid. The error message includes neither the URL nor a header value. The
endpoint must answer with a status from 200 to 299. Any other status is an
export error that names the status. The exporter follows no redirects and
does not retry.

`OpenSearchExporter` sends `PUT {endpoint}/{index}/_doc/{execution ARN}`
with the `operations` array form of the record as the body. The ARN is
percent-encoded. A later record of the same execution replaces the document.
It has these builder methods:

| Builder method | Default | Effect |
| --- | --- | --- |
| `index_name` | `durable-execution-telemetry` | The index to write to. |
| `region` | The default region chain | The region of the `SigV4` signature. |
| `basic_auth` | `SigV4` with the default credential chain and service name `es` | Sends HTTP basic authentication instead. |
| `timeout` | 10 seconds | Fails a request that does not finish in this time. |
| `max_record_size_bytes` | `10000000` | Truncates a larger record before sending. |

`build` returns an error when the endpoint and the index name do not form
a URL that starts with `http://` or `https://`. The exporter does not
create the index. Any status outside 200 to 299 is an export error that names the status and includes the first 500 characters of
the response body.

`OtelExporter` sends each record as one OTLP log record in an
`ExportLogsServiceRequest` JSON body. The log body is the record's JSON as
a string. The exporter supports JSON only: `build` returns an error for
`OtlpProtocol::HttpProtobuf`. It has these builder methods:

| Builder method | Default | Effect |
| --- | --- | --- |
| `header` | `Content-Type: application/json` | Adds a header, for example an API key. A header with the same name, ignoring case, replaces an earlier one, including the default `Content-Type`. |
| `protocol` | `OtlpProtocol::HttpJson` | `HttpProtobuf` makes `build` return an error. |
| `timeout` | 10 seconds | Fails a request that does not finish in this time. |
| `operations_format` | `OperationsFormat::Array` | `Array`, `ByName` or `Both` in the log body. |
| `max_record_size_bytes` | `1000000` | Truncates a record whose whole request body is larger. `0` disables truncation. |

`build` also returns an error when the endpoint does not parse, when the
endpoint does not start with `http://` or `https://`, or when a header name
or value is invalid.

The size limit of `OtelExporter` measures the whole request body, which
embeds the record as an escaped string. An exporter measures a different
text than the record's JSON by overriding `TelemetryExporter::measured_text`.

`RedshiftExporter` runs one `MERGE` statement per record with the Redshift
Data API. The statement matches rows on `execution_arn`, so the table holds
one row per execution. The exporter does not create the table. Create it
before the function runs, with the columns `execution_arn`,
`execution_name`, `function_name`, `status`, `start_time`, `end_time`,
`duration_ms`, `record_json` (type `SUPER`) and `emitted_at`. The builder
needs `workgroup_name` (Redshift Serverless) or `cluster_identifier`
(provisioned cluster), and `build()` returns an error without one. The
exporter does not wait for the statement to finish. So an export succeeds
when Redshift accepts the statement.

`LambdaLogExporter`, `CloudWatchLogsExporter` and `DynamoDbExporter` write
the `operationsByName` form of the record. `S3Exporter`,
`OpenSearchExporter` and `RedshiftExporter` write the `operations` array.
`AuroraExporter` stores the `operations` array in the `record_json`
column. `SqsExporter`, `FirehoseExporter`, `EventBridgeExporter`,
`FileExporter`, `HttpExporter` and `OtelExporter` write the `operations`
array by default, and each builder's `operations_format` method changes
that. `DynamoDbExporter` truncates a record larger than 400,000 bytes by
default. `AuroraExporter`, `FirehoseExporter` and `RedshiftExporter` each
truncate a record larger than 1,000,000 bytes by default. `S3Exporter`
truncates a record larger than 5,000,000 bytes by default.
`OpenSearchExporter` truncates a record larger than 10,000,000 bytes by
default. `FileExporter` and `HttpExporter` do not truncate unless you set
`max_record_size_bytes`. `OtelExporter` truncates a record whose request
body is larger than 1,000,000 bytes by default. Each other exporter
truncates a record larger than 256,000 bytes by default. Truncation drops
operation results first, then whole operations, then the input, then the
output. A truncated record carries `truncated: true` and the counts of
what it dropped.

Each size check serializes the whole record. So truncation does not check
the size after every drop. Each phase binary searches the number of
results, then the number of operations, to drop. So one truncation
serializes the record about 2 × log2(n) times for n operations.
Truncation accepts a size only after it serialized that record. So the
record never goes over the limit, as long as dropping everything that can
be dropped makes it fit.

The search assumes that dropping more never makes the record larger. Some
records break this. So truncation can drop more results and operations
than the fewest that fit. For example, in the array form, clearing a short
result such as `true` adds `"truncated":true`, so the record grows. A
record with one old result of 2,000 bytes and 1,999 results of `true`,
`1`, `"ok"` or `null` is 1 byte over the limit. Clearing the old result
alone fits. Truncation clears all 2,000 results and drops 53 operations.

Implement the `TelemetryExporter` trait to send records anywhere else. One
task that the plugin factory owns makes every export and every flush, one at
a time. So an exporter never receives two calls at once. An exporter error is
logged as a warning. It never fails the execution.

The plugin measures an exporter's size limit on the text that
`TelemetryExporter::measured_text` returns. The default is the record's
JSON. An exporter that sends a different text overrides the method to
return that text.

To unit test an exporter, build a record with `TelemetryRecord::new` and
`OperationRecord::new`, then assign the fields the test needs.

## Configuration

| Builder method | Default | Effect |
| --- | --- | --- |
| `emit_mode` | `EmitMode::OnComplete` | `OnComplete` emits when the execution succeeds or fails. `OnFailure` emits only when it fails. `OnChange` also emits a `RUNNING` record when each invocation starts and on every checkpoint response that changes an operation, and a record at every invocation end. The invocation-start record is exported in the background, so the handler does not wait for it. A newer record that is ready first replaces it. |
| `sampling_rate` | `1.0` | The fraction of executions that emit records. The decision hashes the execution ARN, so every invocation of an execution makes the same decision. |
| `operation_detail` | `OperationDetail::TopLevel` | `TopLevel` lists operations without a parent. `FullTree` also lists map items, parallel branches and child-context operations. |
| `content` | input, output and errors; no operation results | `ContentConfig` includes, omits or transforms the input and output, and sets per-operation overrides. |

A content transform receives the payload as JSON. If the transform returns
an error or panics, the record omits the payload. So a failing redaction
never writes the original value.

```rust
use aws_durable_execution_sdk_telemetry_exporter::{
    ContentConfig, ContentSetting, DurableExecutionTelemetry, EmitMode, OperationOverride,
};
use serde_json::json;

let telemetry = DurableExecutionTelemetry::builder()
    .emit_mode(EmitMode::OnFailure)
    .content(
        ContentConfig::new()
            .input(ContentSetting::Omit)
            .output(ContentSetting::Omit)
            .operation_override(
                OperationOverride::new("fetch-user")
                    .result(|value| Ok(json!({ "userId": value.get("userId").cloned() }))),
            ),
    )
    .build();
```

## Development

The crate is its own cargo workspace. The SDK's dependency allowlist does
not include the AWS service clients the exporters use
(`aws-sdk-cloudwatchlogs`, `aws-sdk-dynamodb`, `aws-sdk-eventbridge`,
`aws-sdk-firehose`, `aws-sdk-rdsdata`, `aws-sdk-redshiftdata`,
`aws-sdk-s3`, `aws-sdk-sqs`), `aws-sigv4` or the `aws-smithy` HTTP crates,
so the crate is not a member of the root workspace.
`make workspaces WORKSPACES=telemetry-exporter` checks the formatting,
builds, lints, runs the tests and builds the docs. It lints, tests and
builds the docs twice: with no feature and with every feature. It also
lints once for each feature alone.
