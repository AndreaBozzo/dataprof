## Install and choose features

Start with [`Profiler`] and the default feature set. For CSV, JSON, and JSONL
without Arrow or Parquet, use `default-features = false` in the dependency.
Additional features are opt-in; the feature table above lists what each one
enables and the main dependencies it adds beyond the base build.

## Profile a file

[`Profiler::analyze_file`] returns a [`ProfileReport`]. It uses the file
extension to choose CSV, JSON, JSONL, or Parquet. Use [`Profiler::format`] to
set the format explicitly, and [`Profiler::csv_delimiter`] when the separator
is known. [`Profiler::infer_schema`] and [`Profiler::quick_row_count`] are
available when you only need schema or row-count information.

```rust,no_run
use dataprof::{FileFormat, Profiler};

# fn main() -> Result<(), dataprof::DataProfilerError> {
let report = Profiler::new()
    .format(FileFormat::Csv)
    .csv_delimiter(b',')
    .analyze_file("orders.csv")?;
println!("Rows read: {}", report.execution.rows_processed);
# Ok(())
# }
```

## Profile bytes

Wrap a CSV, JSON, or JSONL buffer in a [`BytesSource` value][bytes source]
and call [`Profiler::profile_stream`][async stream] for a [`ProfileReport`].
Add `dataprof` with `async-streaming`, `bytes = "1"`, and
`tokio = { version = "1", features = ["rt", "macros"] }` to your own manifest
to run this example. For a Parquet buffer use
the [synchronous `analyze_parquet_bytes` function][Parquet bytes], or `BytesSource` with
both `async-streaming` and `parquet`. Parquet needs random access to its footer.

```rust
# #[cfg(feature = "async-streaming")]
use dataprof::{AsyncSourceInfo, BytesSource, FileFormat, Profiler};

# #[cfg(feature = "async-streaming")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), dataprof::DataProfilerError> {
    let csv = b"customer_id,amount\n101,10\n102,20\n";
    let source = BytesSource::new(
        bytes::Bytes::from_static(csv),
        AsyncSourceInfo::new("request-body", FileFormat::Csv)
            .size_hint(Some(csv.len() as u64)),
    );
    let report = Profiler::new().profile_stream(source).await?;
    assert_eq!(report.execution.rows_processed, 2);
    assert!(report.data_source.is_bytes());
    Ok(())
}
# #[cfg(not(feature = "async-streaming"))]
# fn main() {}
```

## Profile a synchronous reader

[`analyze_csv_from_reader`] accepts any `std::io::Read`. Its four outputs
are the column profiles, streaming accumulators, rows read, and source header
names. [`analyze_json_from_reader`] accepts a buffered reader and returns
profiles, accumulators, rows read, a skipped malformed-line count, and the
detected format. These parser calls omit the quality assessment. For a full
report from CSV, JSON, or JSONL bytes, use the async route above.
The synchronous [`Profiler::analyze_source`] accepts [`DataSource::File`].
See [#884](https://github.com/AndreaBozzo/dataprof/issues/884) for Rust entry
point work and [#720](https://github.com/AndreaBozzo/dataprof/issues/720) for
the facade tiers.

```rust
use dataprof::{CsvParserConfig, analyze_csv_from_reader};
use std::io::Cursor;

# fn main() -> Result<(), dataprof::DataProfilerError> {
let reader = Cursor::new(b"customer_id,amount\n101,10\n102,20\n");
let (columns, _stats, rows, headers) =
    analyze_csv_from_reader(reader, &CsvParserConfig::default())?;
assert_eq!(rows, 2);
assert_eq!(headers, ["customer_id", "amount"]);
assert_eq!(columns[0].null_count, 0);
# Ok(())
# }
```

## Profile Arrow record batches

For caller-owned batches, add
`dataprof-parquet = { version = "0.14", features = ["arrow"] }` and
`arrow = "60.1"` to your manifest. Cargo can unify semver-compatible Arrow
releases (^60.1.0 here). An incompatible version yields a distinct
`RecordBatch` type. Import
[`RecordBatchAnalyzer`](https://docs.rs/dataprof-parquet/latest/dataprof_parquet/record_batch_analyzer/struct.RecordBatchAnalyzer.html)
from `dataprof_parquet` directly. Its `to_profiles` method gives you
[`ColumnProfile`] values.

To run a [`QualityPolicy`] over batches today, add
`dataprof-runtime = "0.14"` and assemble a [`ProfileReport`] with
[`ReportAssembler`](https://docs.rs/dataprof-runtime/latest/dataprof_runtime/report_assembler/struct.ReportAssembler.html).
The following low-level example consumes an Arrow `RecordBatchReader`.
See [#720](https://github.com/AndreaBozzo/dataprof/issues/720) for the facade
tiers. The facade's `arrow` feature, included in defaults, enables the
`From<ArrowError>` conversion used by `?`.

```rust
# #[cfg(feature = "arrow")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use arrow::array::{ArrayRef, Int32Array};
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use dataprof::{
    AnalysisOptions, DataFrameLibrary, DataProfilerError, DataSource, ExecutionMetadata,
    ProfileReport, QualityPolicy, Verdict,
};
use dataprof_parquet::RecordBatchAnalyzer;
use dataprof_runtime::ReportAssembler;
use std::sync::Arc;
use std::time::Instant;

fn profile_batches(reader: impl RecordBatchReader) -> Result<ProfileReport, DataProfilerError> {
    let start = Instant::now();
    let options = AnalysisOptions::default();
    let schema = reader.schema();
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
    analyzer.initialize_schema(schema.as_ref())?;
    for batch in reader {
        analyzer.process_batch(&batch?)?;
    }

    let rows = analyzer.total_rows();
    let columns = schema.fields().len();
    let source = DataSource::DataFrame {
        name: "orders".into(),
        source_library: DataFrameLibrary::Custom("arrow-rs".into()),
        row_count: rows,
        column_count: columns,
        memory_bytes: None,
        columns_declared: Some(true),
    };
    let execution = ExecutionMetadata::new(rows, columns, start.elapsed().as_millis())
        .with_engine("columnar");
    Ok(ReportAssembler::new(source, execution)
        .columns(analyzer.to_profiles(false, false, options.locale()))
        .with_row_duplicates(analyzer.row_duplicate_summary())
        .with_composite_keys(analyzer.composite_key_summaries()?)
        .with_row_completeness(analyzer.row_completeness_summary())
        .with_quality_data(analyzer.create_sample_columns())
        .with_lexical_tallies(analyzer.lexical_tallies())
        .with_timeliness_tallies(analyzer.timeliness_tallies())
        .with_analysis_options(&options)
        .build())
}

let ids: ArrayRef = Arc::new(Int32Array::from(vec![Some(101), None]));
let batch = RecordBatch::try_from_iter([("customer_id", ids)])?;
let schema = batch.schema();
let reader = RecordBatchIterator::new([Ok(batch)], schema.clone());
let report = profile_batches(reader)?;
assert_eq!(report.execution.rows_processed, 2);
assert_eq!(report.column_profiles[0].null_count, 1);
assert!(report.quality.is_some());
let gate = QualityPolicy::new().max_null_count("customer_id", 0).evaluate(&report)?;
assert_eq!(gate.verdict, Verdict::Fail);

let reader = RecordBatchIterator::new([Err(ArrowError::ParseError("bad batch".into()))], schema);
let error = profile_batches(reader).unwrap_err();
assert_eq!(error.category(), "arrow");
assert!(std::error::Error::source(&error).is_some());
# Ok(())
# }
# #[cfg(not(feature = "arrow"))]
# fn main() {}
```

The loop returns an error before assembly if an input batch fails to decode
or the analyzer rejects it. A typed `ArrowError` converts to the `arrow`
category and retains its source. `process_batch` returns `anyhow::Error`,
whose conversion uses the message to choose a category. If you deliberately
build a partial report after an error, record that the source was unexhausted
and set an appropriate [`TruncationReason`], such as
[`TruncationReason::StreamClosed`]. Gate outcomes then depend
on the policy scope and whether the evidence is conclusive.

## Profile async sources

With `async-streaming`, use [`Profiler::profile_file`][async file] for a path
or [`Profiler::profile_url`][async URL] for HTTP. Pass an existing
`(tokio::fs::File, AsyncSourceInfo)` or a [`ReqwestSource` value][HTTP source] to
[`Profiler::profile_stream`][async stream] when you already opened the file or
requested the response. For a custom `tokio::io::AsyncRead`, implement
the [`AsyncDataSource` trait][async source trait] with a wrapper and the `async-trait`
crate. Use [`AsyncSourceInfo::new`][source information] to supply the label
and [`FileFormat`], with optional size and CSV header information.

```rust,no_run
# #[cfg(feature = "async-streaming")]
use dataprof::{AsyncSourceInfo, FileFormat, Profiler};

# #[cfg(feature = "async-streaming")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let file = tokio::fs::File::open("orders.jsonl").await?;
    let info = AsyncSourceInfo::new("orders.jsonl", FileFormat::Jsonl);
    let report = Profiler::new().profile_stream((file, info)).await?;
    println!("Rows read: {}", report.execution.rows_processed);
    Ok(())
}
# #[cfg(not(feature = "async-streaming"))]
# fn main() {}
```

## Profile a database query

Enable the backend you use and add `tokio` with `rt` and `macros` if you
use this runtime setup. [`Profiler::analyze_query`][query profiling] executes
a query and returns a [`ProfileReport`] for its result. This example uses the
`sqlite` feature and an existing database with an `orders` table.

```rust,no_run
# #[cfg(feature = "sqlite")]
use dataprof::Profiler;

# #[cfg(feature = "sqlite")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), dataprof::DataProfilerError> {
    let report = Profiler::new()
        .connection_string("sqlite://orders.db")
        .analyze_query("SELECT customer_id, amount FROM orders")
        .await?;
    println!("Rows read: {}", report.execution.rows_processed);
    Ok(())
}
# #[cfg(not(feature = "sqlite"))]
# fn main() {}
```

## Read a report

- [`ProfileReport::column_profiles`] holds each [`ColumnProfile`], including
  inferred type, null counts, and type-specific [`ColumnStats`]. Optional
  statistics or lists use `None` when the analysis or its recorded result
  is absent. A measured zero is zero, and an empty list records an analysis
  that found nothing to list.
- [`ProfileReport::quality`] holds a [`QualityAssessment`] with the metrics
  for the [`QualityDimension`] values completeness, consistency, uniqueness,
  accuracy, timeliness, validity, and precision. Read
  [`ProfileReport::quality_status`] for the reason when the assessment is
  absent. Dimensions may also be absent within a computed assessment. Use
  [`Profiler::quality_dimensions`] or [`Profiler::metric_packs`] to select work.
- Check [`ExecutionMetadata`] for sampling and truncation, and
  [`MetricConfidence`] and [`QualityAssessment::score_bounds`] for evidence
  behind scores. A scan can reach the end of its source while a dimension
  still uses a retained sample. [`QualityContribution`] describes the
  coverage of individual quality components, when recorded.

```rust,no_run
use dataprof::{ColumnStats, Profiler, QualityDimension};

# fn main() -> Result<(), dataprof::DataProfilerError> {
let report = Profiler::new()
    .quality_dimensions(vec![QualityDimension::Completeness])
    .analyze_file("orders.csv")?;
for column in &report.column_profiles {
    println!("{}: {} nulls in {} values", column.name, column.null_count, column.total_count);
    if let ColumnStats::Numeric(stats) = &column.stats {
        println!("  mean: {}", stats.mean);
    }
}
if let Some(quality) = &report.quality {
    if let Some(completeness) = &quality.metrics.completeness {
        println!("Missing cell fraction: {}", completeness.missing_values_ratio);
    }
}
# Ok(())
# }
```

A serialized [`GateResult`] carries `schema_version`
([`GATE_RESULT_SCHEMA_VERSION`]) and follows the
[gate result schema](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/schema/README.md#gate-result-json-schema).

## Save and load a report

Use [`ProfileReport::to_json`] for the canonical persisted document. Add
`serde_json = "1"` to load it back into [`ProfileReport`] through Serde.
Loading validates the document and rejects an unsupported newer
[`REPORT_SCHEMA_VERSION`]. The
[report schema guide](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/schema/README.md)
describes the document and numeric contract.

```rust,no_run
use dataprof::{ProfileReport, Profiler};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let report = Profiler::new().analyze_file("orders.csv")?;
std::fs::write("orders.report.json", report.to_json()?)?;
let loaded: ProfileReport = serde_json::from_slice(&std::fs::read("orders.report.json")?)?;
assert_eq!(loaded.execution.rows_processed, report.execution.rows_processed);
# Ok(())
# }
```

## Choose what counts as null

By default a cell is null when it is a source null, NaN, empty or blank,
`null` or `nan` in any case, or one of [`NULL_MARKERS`]. Set a
[`NullValues`] with [`Profiler::null_values`] (or
[`AnalysisOptions::with_null_values`]) when a source uses other markers.
[`NullValues::add`] extends the defaults, [`NullValues::replace`] replaces
them, and [`NullValues::typed_only`] keeps every present string.
[`NullValues::from_columns`] takes a `"*"` rule for every column and complete
rules for named columns. A numeric token such as `-200` matches by decimal
value, so `-200.0` and a typed `-200` are nulls too, and it leaves every
statistic.

The report records the vocabulary in `metric_semantics.null_tokens`. A report
profiled with a different vocabulary is not comparable with it: comparison
withholds the affected deltas and change rules come out inconclusive.

```rust
use dataprof::{NullTokenSet, NullValues, Profiler, QualityPolicy, Verdict};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let path = std::env::temp_dir().join("dataprof-guide-null-values.csv");
std::fs::write(&path, "supplier,region,temp\nacme,NA,12\nND,EU,-200\n")?;
let rules = NullValues::from_columns([
    ("*", NullValues::add(["ND"])),
    ("region", NullValues::replace([""])),
    ("temp", NullValues::add(["-200"])),
]);
let report = Profiler::new().null_values(rules).analyze_file(&path)?;
let nulls: Vec<usize> = report.column_profiles.iter().map(|c| c.null_count).collect();
assert_eq!(nulls, [1, 0, 1]);
let gate = QualityPolicy::new().max_null_count("supplier", 0).evaluate(&report)?;
assert_eq!(gate.verdict, Verdict::Fail);
let recorded = report.metric_semantics.as_ref().and_then(|s| s.null_tokens.as_ref());
assert!(matches!(recorded, Some(NullTokenSet::Custom(_))));
# std::fs::remove_file(&path)?;
# Ok(())
# }
```

## Gate data with a policy

Start with the columns your downstream code relies on. For example, require
`customer_id` and use [`QualityPolicy::max_null_count`] to enforce a
non-null identifier. Add an overall score threshold only when that aggregate
is part of your policy. [`QualityPolicy::evaluate`] returns a [`GateResult`]
with a [`Verdict`], individual [`Check`] values, and [`Evidence`] about
their coverage.

The quick start handles the three verdicts. `Pass` means the applicable rules
were satisfied. `Fail` means at least one was conclusively violated.
`Inconclusive` means there was no conclusive violation, and evidence was
missing for at least one rule. Inspect [`GateResult::violations`] and
[`GateResult::unevaluated`] to report the affected checks. The default
[`PolicyScope`] asks about the whole source. A bounded scan can leave
whole-source checks unevaluated even when it produced a report. Use
[`QualityPolicy::evaluate_against`] for rules that depend on a baseline.

## Compare two reports

[`ReportDelta::between`] treats its first [`ProfileReport`] as the
baseline. Read the [`SchemaChange`], per-column and quality changes, and
the recorded settings and metric semantics before interpreting differences.
A delta describes what changed. A policy sets the acceptable limits.

Each [`ColumnChange`] also carries `statistics`, keyed by [`ColumnStatistic`]:
the null and distinct counts, and `min`, `max`, `mean` and `std_dev` for a
numeric column. Each [`StatisticChange`] holds both sides, `delta` (`b - a`),
`rel_pct` and the evidence behind each side, so a unit error that multiplies
every value shows up even when the null rate and the quality score do not
move. `min` and `max` compare exact decimal strings where both reports
recorded them.

```rust,no_run
use dataprof::{ColumnStatistic, Profiler, ReportDelta};

# fn main() -> Result<(), dataprof::DataProfilerError> {
let profiler = Profiler::new();
let before = profiler.analyze_file("orders-previous.csv")?;
let after = profiler.analyze_file("orders.csv")?;
let delta = ReportDelta::between(&before, &after);
println!("Added columns: {:?}", delta.schema.added);
for column in &delta.columns {
    if let Some(points) = column.null_pct_delta {
        println!("{}: null percentage changed by {points} points", column.name);
    }
    if let Some(pct) = column
        .statistics
        .get(&ColumnStatistic::Mean)
        .and_then(|change| change.rel_pct)
    {
        println!("{}: mean changed by {pct}%", column.name);
    }
}
# Ok(())
# }
```

## Handle errors

Profiling returns [`DataProfilerError`]. Use
[`DataProfilerError::category`] to group failures,
[`DataProfilerError::suggestion`] for an optional diagnostic, and the
standard error source chain when available. Gate evaluation returns
[`PolicyError`] for invalid settings or evaluation errors. Handle these
errors separately from the [`Verdict`] of a completed evaluation.

```rust
use dataprof::DataProfilerError;

let error = DataProfilerError::from(std::io::Error::other("reader failed"));
assert_eq!(error.category(), "io");
assert!(std::error::Error::source(&error).is_some());
```
