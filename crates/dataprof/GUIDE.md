## Install and choose features

Start with [`Profiler`] and the default feature set. For CSV, JSON, and JSONL
without Arrow or Parquet, use `default-features = false` in the dependency.
Additional features are opt-in; the feature table above lists what each one
enables and the main dependencies it adds beyond the base build.

## Profile a file

[`Profiler::analyze_file`] returns a [`ProfileReport`]. It uses the file
extension to choose CSV, JSON, JSONL, or Parquet. Use [`Profiler::format`] to
set the format explicitly, and [`Profiler::csv_delimiter`] when the separator
is known. Use [`Profiler::metric_packs`] with `MetricPack::Schema` when you only need row counts and column types.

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

## Profile bytes and synchronous readers

[`Profiler::analyze_bytes`] accepts an owned buffer or a static byte slice.
CSV, JSON, JSONL and Parquet use the file engines and options. A nonempty
JSON object of arrays in a buffer declares columns. The file and reader
routes read that object as a single record.

[`Profiler::analyze_reader`] accepts any `std::io::Read` for CSV, JSON and JSONL.
It runs a single pass with the row decoder. Use a byte buffer for Parquet,
a CSV byte limit or the columnar memory budget. Both APIs return a
[`ProfileReport`] with quality metrics and take an explicit format and name.

```rust
use dataprof::{FileFormat, Profiler};

# fn main() -> Result<(), dataprof::DataProfilerError> {
let csv = b"customer_id,amount\n101,10\n102,20\n";
let profiler = Profiler::new();
let report = profiler.analyze_reader(&csv[..], FileFormat::Csv, "orders")?;
assert_eq!(report.execution.rows_processed, 2);
let buffered = profiler.analyze_bytes(csv, FileFormat::Csv, "orders")?;
assert_eq!(buffered.column_profiles[0].null_count, 0);
# Ok(())
# }
```

## Profile Arrow record batches

`Profiler::analyze_batches` takes a schema and an iterator of batches that can
fail, so an Arrow `RecordBatchReader` fits directly. It needs the `arrow`
feature, which the defaults include. Take Arrow from the `dataprof::arrow`
re-export, or depend on the same major version (60): another major version
has its own `RecordBatch` type.

```rust
# #[cfg(feature = "arrow")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use std::sync::Arc;
use dataprof::arrow::array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, RecordBatchReader};
use dataprof::arrow::error::ArrowError;
use dataprof::{Profiler, QualityPolicy, Verdict};

let ids: ArrayRef = Arc::new(Int32Array::from(vec![Some(101), None]));
let batch = RecordBatch::try_from_iter([("customer_id", ids)])?;
let schema = batch.schema();

let reader = RecordBatchIterator::new([Ok(batch)], schema.clone());
let report = Profiler::new().analyze_batches(reader.schema(), reader, "orders")?;
let gate = QualityPolicy::new().max_null_count("customer_id", 0).evaluate(&report)?;
assert_eq!(gate.verdict, Verdict::Fail);

let failing = [Err(ArrowError::ParseError("bad batch".into()))];
let error = Profiler::new().analyze_batches(schema, failing, "orders").unwrap_err();
assert_eq!(error.category(), "arrow");
assert!(std::error::Error::source(&error).is_some());
# Ok(())
# }
# #[cfg(not(feature = "arrow"))]
# fn main() {}
```

A batch that fails is a profiling error, so there is no report and no verdict.
A row cap gives a partial report, on which a check that needs the whole source
is inconclusive.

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

A policy can also live in a file that the service and the CI job share.
[`PolicyDocument`] reads the JSON file that `python -m dataprof.check --policy`
reads, with the same keys, ranges and error messages:

```rust
use dataprof::{FileFormat, PolicyDocument, Profiler, Verdict};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
# let dir = std::env::temp_dir().join(format!("dataprof-policy-{}", std::process::id()));
# std::fs::create_dir_all(&dir)?;
# let path = dir.join("quality-policy.json");
std::fs::write(
    &path,
    r#"{"min_rows": 1, "max_null_count": {"customer_id": 0}, "max_null_percentage": {"*": 20}}"#,
)?;
let policy = PolicyDocument::from_path(&path)?;

let report = Profiler::new()
    .unique_keys_from_policy(policy.policy())
    .analyze_bytes("customer_id,amount\n1,10\n,20\n", FileFormat::Csv, "orders.csv")?;
let gate = policy.evaluate(&report, None)?;
assert_eq!(gate.verdict, Verdict::Fail);
# std::fs::remove_dir_all(&dir)?;
# Ok(())
# }
```

Pass the accepted run as a [`ReportSide`] in place of `None` for rules about
change. A `promote` key in the file is returned by [`PolicyDocument::promote`];
the library saves nothing.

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
