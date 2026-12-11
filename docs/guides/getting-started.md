# Getting Started with dataprof

This guide walks you through installing dataprof, running your first profile, and understanding the results. By the end you'll know how to move from a mystery dataset to a report that shows where the data is thin, duplicated, inconsistent, or stale.

## What is Data Profiling?

Data profiling is the process of examining a dataset to collect statistics and assess quality. It answers questions like:

- How many rows and columns does the data have?
- What data types are present? Are they consistent?
- How many values are missing? Which columns are most affected?
- Are there duplicates? Outliers? Impossible values?
- Is the data fresh or stale?

dataprof automates this analysis and assesses quality across dimensions informed by ISO 8000 and ISO/IEC 25012, producing a structured report you can use for data validation, ETL pipelines, and quality monitoring. The aggregate score is dataprof's configurable formula, not an ISO certification.

## Installation

Choose the interface that fits your workflow:

```bash
# Python
pip install dataprof
# or with uv in a new directory (activate .venv or run via `uv run python`):
# uv venv && uv pip install dataprof
# or in a uv project: uv add dataprof

# Rust library -- add to Cargo.toml
# dataprof = "0.15"
```

The published Python wheels cover the package API for local files, DataFrames, and Arrow objects, and the async helpers in `dataprof.asyncio`, URL profiling included. dataprof's own database helpers are not in the wheels: build the extension from source with the corresponding Rust features, or profile a query result on the wheel through the [ADBC route](../python/README.md#database-query-results-through-adbc).

Options marked 0.14 or 0.15 below need that release or later.

## Your First Profile

If you do not have a CSV file ready, save this sample as `sales.csv`:

```csv
order_id,customer_id,price,order_date
1,101,19.50,2026-12-01
2,,8.25,2026-12-02
3,103,14.00,2026-12-03
```

### With Python

The core API runs on a bare `dataprof` install with no extra packages:

```python
import dataprof as dp

report = dp.profile("sales.csv")

# High-level summary
print(f"Rows: {report.rows}")
print(f"Columns: {report.columns}")
print(report.explain())  # the columns that cost each quality dimension its points

# Access columns directly (dict-like)
col = report["price"]
print(f"  price: mean={col.mean}, std={col.std_dev}")

# Iterate all columns
for name in report:
    col = report[name]
    print(f"  {col.name}: {col.data_type}, {col.null_percentage}% null")

# Transposed summary (returns a dict without pandas, or a DataFrame if pandas is installed)
print(report.describe())
```

Optional exports each require their matching library (`pip install "dataprof[pandas]"`, `polars`, or `pyarrow`); pick the one you use:

```python
# With pandas installed
df = report.to_dataframe()
```

```python
# With polars installed (no pandas needed)
pl_df = report.to_polars()
```

```python
# With pyarrow installed (no pandas needed)
table = report.to_arrow()
```

### With Rust

```rust
use dataprof::Profiler;

fn main() -> Result<(), dataprof::DataProfilerError> {
    let report = Profiler::new().analyze_file("sales.csv")?;

    println!("Rows: {}", report.execution.rows_processed);
    println!("Columns: {}", report.execution.columns_detected);

    if let Some(quality) = &report.quality {
        if let Some(score) = quality.score() {
            println!("Quality score: {score:.1}%");
        }
    }

    for col in &report.column_profiles {
        println!("  {} ({:?}): {} nulls out of {}",
            col.name, col.data_type, col.null_count, col.total_count);
    }

    Ok(())
}
```

## What Deserves Attention: Findings

A report carries every metric; findings say which ones deserve a look. They are
derived from the metrics already computed, with documented default thresholds,
and each one names its evidence without echoing a raw value:

```python
result = report.findings()                     # thresholds are optional keywords
for finding in result:
    print(finding.severity, finding.code, finding.column, finding.evidence)
print(result.not_evaluated)                    # rules that could not look, and why
```

```rust
use dataprof::{FindingPolicy, FindingPolicyError, ProfileReport};

fn print_findings(report: &ProfileReport) -> Result<(), FindingPolicyError> {
    let result = FindingPolicy::new()
        .null_heavy_percentage(20.0)
        .evaluate(report)?;                   // or report.findings() for the defaults
    for finding in &result.findings {
        println!("{} {} {:?} {:?}", finding.severity, finding.code, finding.column, finding.evidence);
    }
    Ok(())
}
```

A rule whose input the report does not carry, such as patterns when the
`patterns` metric pack was not selected, is listed in `not_evaluated` rather
than reading as clean. The codes, severities and thresholds are listed in the
[Python API Guide](../python/README.md#findings----what-deserves-attention).

## Gate a Batch and Keep a Baseline

`check()` returns `pass` when every applicable requirement is met, `fail`
when at least one is violated, and `inconclusive` when no violation is proven but a check
cannot be evaluated. `result.passed` is true only for a pass.

```python
result = report.check(
    min_rows=1,
    require_columns=["order_id", "customer_id"],
    max_null_count={"order_id": 0},
    unique_columns=["order_id"],  # 0.14: repeated non-null keys
)
print(result.verdict)
for check in [*result.violations, *result.unevaluated]:
    print(check.code, check.column, check.message)
```

For a checkpoint, compare each batch with the last accepted report and promote
it only on a pass. The same command serves before and after the first baseline
exists; `--allow-missing-baseline` and `--promote` need 0.14.1. From 0.16,
passing `--baseline` with no `--policy` or rule flags derives a conservative
starter policy from the baseline automatically (add `--write-policy policy.json`
to save and customize it). On the first run there is no baseline yet, so the
check uses only `min_rows: 1` and the derived rules apply from the next run:

```bash
python -m dataprof.check orders.csv \
  --baseline baseline.json --allow-missing-baseline --promote baseline.json
```

Or pass explicit rules and save the candidate profile and JSON verdict:

```bash
python -m dataprof.check orders.csv --min-rows 1 --min-quality 90 \
  --baseline baseline.json --allow-missing-baseline --promote baseline.json \
  --max-quality-drop 5 --forbid-removed-columns --timeliness-clock rolling \
  --report candidate.json --json > verdict.json
```

Exit codes are `0` pass, `1` fail, `2` inconclusive, and `3` for an argument,
policy, input, baseline or output error. `--report` writes the full report for
all three verdicts. `verdict.json` follows a versioned
[JSON Schema](../schema/README.md#gate-result-json-schema). On the first run,
the change rules are `not_applicable` and the absolute rules decide the verdict. A metric definition that changed or was
not recorded can leave an affected change rule `definition_not_comparable`. Inspect it before
regenerating the baseline with the current build. Retyping a column appears in
baseline diagnostics; the diagnostic does not itself fail the gate, but a
`column_types` rule does, and the derived starter policy records one for each
column with values.

For daily runs, `timeliness_clock="rolling"` allows two clocks that each used
their own run's UTC day. For a reproducible comparison, profile both runs with
the same `reference_date` and keep the default `timeliness_clock="fixed"`.
The [checkpoint example](../../examples/README.md#4-baseline-checkpoint) covers
first runs, promotion, schema changes and older baselines. In a GitHub
workflow, [dataprof-action](https://github.com/AndreaBozzo/dataprof-action)
runs the same command and writes its verdict and checks to the job summary.

In 0.14, add `max_row_count_drop=10` and `max_row_count_growth=20` to a
baseline check for volume changes, and `max_date_age={"published_at": 3}` for
freshness. `max_date_gap={"published_at": 1}` checks the largest internal gap
between consecutive distinct days; it catches a missing period even when the
newest date is fresh. In 0.15, `min_value={"amount": 0}` and `max_value={"amount": 1e6}`
bound numeric column extremes (for example, catching `-999.99` sentinel values,
and returning `not_assessed` rather than passing when unparsed values were
excluded from numeric statistics), `max_invalid_count={"votes": 0}` fails a
column holding any non-null value that did not parse as its type
(`max_invalid_percentage` bounds the same values as a share),
and `column_types={"id": "integer", "amount": "float"}` checks each named
column's inferred type against a declared contract.
See the [cookbook](examples.md#freshness-and-missing-days).

## Understanding Quality Metrics

dataprof evaluates seven quality dimensions informed by ISO 8000 and ISO/IEC
25012. Each is scored from 0 to 100, and dataprof computes its overall score as
a configurable weighted average of the dimensions that were actually assessed.

Every assessed dimension also records a `contributions` list naming each column,
pair, or table-wide component checked, how many items failed, whether the check
entered the score, the rule parameters, and whether the check was complete or
sampled. Inspect them programmatically with
`report.quality.contributions("timeliness")`, or format the failing checks worst
share first with `print(report.explain())`. When a `min_quality_score` or
`min_dimension_scores` gate fails, its message includes up to the three worst
failing scored contributions.

The overall score averages over columns and dimensions, so one broken column
moves it little: 40 empty `customer_id` cells in a three-column file of 200
rows still score 97.2. Gate on rules that name the column, such as
`max_null_count`, `unique_columns` or `max_null_percentage_increase`, and read
`explain()` to see where a dimension lost its points.

### Completeness

Measures how much data is present vs. missing.

- `missing_values_ratio` -- percentage of null/empty values across all columns (0–100)
- `complete_records_ratio` -- percentage of rows with zero nulls, counted over
  every row read
- `null_columns` -- columns past the configured null threshold (50% by default)

The completeness score is on the same 0–100 scale as the other dimensions and is
computed from cell completeness (`100 - missing_values_ratio`, the `null_cells`
contributions) alone. `complete_records_ratio` (`incomplete_rows`) is kept as an
unscored diagnostic (`scored: false`) so one sparse optional column does not
collapse the completeness score while row completeness stays visible.
`null_columns` names the columns past the configured null threshold.

### Consistency

Measures whether values conform to their expected types and formats.

- `data_type_consistency` -- percentage of values matching the column's type (0–100)
- `format_violations` -- values in a column's minority date format (`15/01/2024`
  beside `2024-01-15`, whatever the column is called), forced slash dates
  contradicting the majority day/month order of a `mixed` slash-date column
  (`02/13/2026` beside `13/02/2026`, with ties broken in favor of day-first and
  ambiguous dates never counted), unparseable date shapes on inferred `date` columns,
  values in a minority decimal separator (`1,5` beside `3.5`), or
  holding both separators (`1.234,56`, counted even when every value does).
  Counted over every non-null value read (`values_checked`) on every input
  route
- `encoding_issues` -- invalid character encoding detected

For a column with an inferred type, `data_type_consistency` is the percentage
(0–100) of non-null values conforming to that type. A `string` column is scored
differently, because every value conforms to `string` and the metric would report 100% for
any mixture: each value is assigned to one lexical class -- numeric, date,
boolean, or text -- and the score is the share held by the largest class. So a
column of 60% numbers and 40% junk reports 60, while a genuinely textual column
reports 100. Two exceptions keep the plain type check: columns you declared via
`identifier_columns`, whose schemes mix forms on purpose, and columns whose name
has a date word (`order_date`, `created_at`, `startTime`), which stay held to
dates unless they are string columns holding digit codes, such as `date_key`
holding `"20240115"`. Those use their dominant lexical class. The name is read by
its words, so `candidate_name` or `lifetime_tier` is not a date name, nor is an
actor (`created_by`) or a `time_zone`.

`data_type_consistency` is a dataset-level summary across columns. To see which
columns lowered consistency, inspect `report.quality.contributions("consistency")`
or `report.explain("consistency")`. Each column also carries its lexical class
counts in `type_homogeneity`:

```python
report["amount_eur"].type_homogeneity
# {"numeric": 6, "date": 0, "boolean": 0, "text": 4}
```

`None` there means the classification did not run; four zero counts mean it ran
and the column had nothing to classify. The counts cover the values the profiler
retained, so compare their sum against `total_count - null_count` to see whether
they describe the whole column or the engine's reservoir sample.

Numbers written with a decimal comma or digit grouping, such as `1.234,56` from
a European spreadsheet export, are not parsed as numbers and land in `text`.
`locale_number_count` says how many of the text values they are, and the
`locale_numbers` finding names a column where they are at least half of them.

### Uniqueness

Measures duplication in the data.

- `duplicate_rows` -- number of exact duplicate rows. A nested value compares
  as a value, so two objects, or two Arrow maps, with the same entries in a
  different order are equal, and a string never equals an object or array,
  even one that spells its JSON
- `key_uniqueness` -- distinct values of the declared key, the first
  `identifier_columns` entry present, over its non-null values
  (`key_values_checked`); nulls are completeness's finding, and a key
  holding no value leaves `key_uniqueness` as `None`/`null` and out of the
  score. With no key declared `key_uniqueness` is `None`/`null` and there is
  no key component: a column name cannot tell a table's key from a foreign key
- `high_cardinality_warning` -- flagged when any non-identifier column's
  distinct values over its non-null values (`unique_count / (total_count - null_count)`)
  strictly exceeds `high_cardinality_threshold` (default 95%). Columns with no
  non-null values or no distinct count do not raise the warning

Whole-row duplicates and key duplicates answer separate questions. The
`key_duplicates` finding reads the first declared `identifier_columns` entry
present in the report. `check(unique_columns=["order_id"])` checks that
column directly without requiring a hint; nulls need their own count rule.
For a key such as `["order_id", "line_no"]` (0.15), request the group with
`unique_keys` when profiling and pass it as a nested list to `unique_columns`.
The CLI does both with `--unique-key order_id,line_no`.

The row tracker counts duplicates exactly up to 1,000,000 distinct rows by
default, or fewer under memory pressure. In 0.14, raise that limit with
`dp.profile("orders.csv", duplicate_rows_exact_limit=2_000_000)` or
`--duplicate-rows-exact-limit 2000000` in CI. An explicit limit keeps the exact
set even past the memory budget, costing about 10 to 20 bytes per distinct
row. Read `quality.uniqueness["duplicate_rows_approximate"]`. An estimate
leaves `max_duplicate_rows` unevaluated under either scope. Raise the row
limit to at least the number of rows checked for an exact count over those
rows. `unique_columns` uses its own per-column distinct-count limit.

### Accuracy

Measures whether values fall within expected ranges.

- `range_violations` -- values outside the range a word of the column name
  implies: `age` 0 to 150, `percent`, `percentage` or `pct` 0 to 100,
  `count` or `counts` not negative, `year` 1900 to 2100 (`customer_age`
  matches, `average_price` does not). A rule applies only where the name pins
  its unit: `age` is not held to years beside a smaller unit
  (`account_age_days`), and a `rate` is not taken for a percentage
  (`sample_rate`, `heart_rate`)
- `negative_values_in_positive` -- negative numbers in explicit `positive_columns`
- `rule_violating_values` of `rule_values_checked` -- what the accuracy score
  reads: the values of the columns a range or sign rule applies to, and those
  breaking at least one rule, each counted once. Clean columns under no rule
  do not dilute a broken one. When no range or sign rule applies,
  `dimension_scores["accuracy"]` is `None` and accuracy does not enter
  `overall_score`
- `outlier_ratio` -- percentage beyond the Tukey fences,
  `Q1 - 1.5*IQR` and `Q3 + 1.5*IQR` by default, over
  `outlier_values_checked`: the values of columns with at least
  `outlier_min_samples` numbers (4 by default). Outliers are reported as an
  unscored diagnostic (`scored: false`) and do not deduct from the accuracy
  score or `overall_score`

### Timeliness

Measures whether date/time values are current and ordered consistently. Inferred
date columns participate automatically for future dates and start/end ordering.
Pass `temporal_columns=["created_at", "updated_at"]` in Python or call
`.temporal_columns(...)` on the Rust profiler to declare columns whose dates
should also be checked for staleness (`stale_dates`), or whose dates cannot be
inferred confidently, such as mixed-format strings. On inferred `date` columns,
consistency scores date-shaped values that fail parsing under `invalid_dates`
and values outside the date grammar under `type_mismatch`. Pass
`temporal_pairs=[("valid_from", "valid_until")]` in Python or call
`.temporal_pairs(...)` on the Rust profiler to compare start/end pairs that no
role word below pairs by name. Dates are judged against today's UTC date unless
`reference_date=` in Python or `.reference_date(...)` on the Rust profiler fixes
one; the report records the clock it used in `quality.timeliness.clock`.

- `future_dates_count` -- dates that are in the future
- `stale_data_ratio` -- percentage of valid dates older than
  `max_data_age_years` on declared `temporal_columns` (0-100)
- `temporal_violations` -- rows where an end date precedes its start date.
  Columns pair by a word of their names: `start` with `end`, `created` with
  `updated`, `begin_date` with `end_date`, `from_date` with `to_date`
  (`start_date` pairs with `end_date` or `endDate`, not with `send_date`).
  With several start or end columns, a start pairs with the end whose other
  words match (`trip_start` with `trip_end`), or failing that, whose other
  words match apart from a trailing date word (`trip_start_date` with
  `trip_end`); when that is ambiguous, no pair is formed unless it is declared
  in `temporal_pairs`

### Validity

Measures whether values conform to a confidently detected semantic pattern.

- `valid_values_ratio` -- share matching the dominant pattern
- `invalid_values` -- non-null values that do not match it
- `values_checked` -- values in columns with enough pattern evidence to assess

Columns without a confident pattern are unassessed; dataprof does not invent a
domain rule from a weak match.

### Precision

Measures consistency of literal decimal scale within floating-point columns
(trailing fractional zeros are kept, so `12.50` has scale 2).

- `decimal_places_consistency` -- share using each column's modal literal decimal scale
- `inconsistent_precision_values` -- values whose literal scale differs
- `numeric_values_checked` -- parseable finite float values examined

Precision is reported as a diagnostic (`decimal_scale` is emitted with
`scored: false`): it has no dimension score (`dimension_scores["precision"]` is
`None`) and does not deduct from `overall_score`. This describes representation
consistency rather than a domain requirement.

## Working with Different Formats

| Input | Python entry point | Dependency or Rust feature |
|---|---|---|
| CSV, JSON, JSONL files | `dp.profile(path)` | Base wheel; no optional Rust feature |
| Parquet file or bytes | `dp.profile(path)` or `dp.profile(data, format="parquet")` | Base wheel; Rust `parquet` is enabled by default |
| pandas DataFrame | `dp.profile(frame)` | Install `dataprof[pandas]` or pandas; the conversion also needs pyarrow. Profiles `df.columns` only; call `reset_index()` to include index levels |
| polars DataFrame | `dp.profile(frame)` | Install polars and pyarrow for its `to_arrow()` conversion; no pandas required |
| Arrow table, batch, C array or C stream producer | `dp.profile(source)` | Install the producer, such as pyarrow; Rust `arrow` is enabled by default through `parquet` |
| Dicts, lists of records, bytes, BytesIO | `dp.profile(source)` | Base wheel; bytes and BytesIO require `format=` |
| Async files, bytes and HTTP URLs | `dataprof.asyncio.profile_file`, `profile_bytes`, `profile_url` | Base wheel; Rust `async-streaming`, plus `parquet-async` for remote Parquet |
| Database query through an ADBC driver | `dp.profile(cursor.fetch_record_batch())` | Base wheel; install pyarrow and the driver, such as `adbc-driver-postgresql` or `adbc-driver-sqlite` |
| PostgreSQL, MySQL, SQLite query | `dp.analyze_database_async(url, query)` | Source build with `python-async,database` and `postgres`, `mysql` or `sqlite`; no Python database extra |

For a database source build, preserve the full wheel feature list as described
in the [Python API guide](../python/README.md#database-profiling-source-build-only).

### CSV

dataprof auto-detects the delimiter (`,`, `;`, `|`, `\t`) by analyzing the first few lines:

```python
report = dp.profile("european_data.csv")  # semicolons auto-detected
report = dp.profile("pipe_export.csv")    # pipes auto-detected
```

Detection judges each candidate by the header: one that does not split the
header is never chosen, since the header sets the column count. When
detection still gets a file wrong, name the delimiter with
`csv_delimiter=";"`. Detection reads a 4 KiB sample and extends it up to
1 MiB to finish the header; a header longer than that stops with an error that
asks for `csv_delimiter`.

In a CSV file, rows with another number of fields than the header are read by
default and reported: `report.ragged_row_count` and the `ragged_rows` finding count them.
CSV bytes given to `profile()` refuse such a row; `profile_bytes()` in
`dataprof.asyncio` reads it. `csv_flexible=False` refuses such a file instead:

```python
report = dp.profile("messy.csv", csv_flexible=False)  # raises on a ragged row
```

In 0.14, `report.csv_metadata` records the delimiter and how detection chose it.
The findings `delimiter_ambiguous` and `header_not_split` identify detection
that needs inspection.

### JSON and JSONL

These are two different grammars, and dataprof holds you to whichever one you
asked for.

**`.json` — a standard JSON document.** Exactly one array of objects
(`[{...}, {...}]`) or one object (`{...}`) as a single record. Whitespace is
insignificant, so the document may be pretty-printed across as many lines as
you like.

**`.jsonl` — JSON Lines.** One record per physical line. A record may not span
lines, and a line may not hold more than one value. Blank lines are separators
and are neither records nor errors.

```python
report = dp.profile("users.json")
report = dp.profile("events.jsonl")

# Bytes need the grammar named, since there is no extension to read it from.
payload = b'{"id": 1}\n{"id": 2}\n'
report = dp.profile(payload, format="jsonl")
```

The distinction matters most where the two would otherwise disagree. Objects
written back to back with the newline lost — `{"a":1}{"b":2}` — are not two
records under either grammar: as JSONL the line holds two values, and as JSON
the input holds two documents. Both are reported rather than profiled, because
a concatenation that silently reads as clean data is the failure a profiler
exists to catch.

Every transport applies the same rule: file paths, byte buffers, and the async
entry points all agree on what a record is.

### Parquet

Parquet is the most efficient format to profile. Row counting reads only the file metadata, and so does schema inference for every column the metadata types. Text columns are the exception: a writer that did not type its input leaves dates, integers and booleans in string columns, so `infer_schema()` reads a bounded sample of those columns and types them through the same inference `profile()` runs. `rows_sampled` says how many rows that cost, and `schema_stable` says whether the sample reached the end of the file -- once it stops at the cap, a later row can still move a type, exactly as for CSV and JSON.

```python
schema = dp.infer_schema("data.parquet")      # metadata, plus a bounded sample of text columns
rows = dp.quick_row_count("data.parquet")     # instant row count from metadata
report = dp.profile("data.parquet")           # full profiling reads row groups
```

## Scaling Up: Sampling and Stop Conditions

Check `sampling_applied`, `source_exhausted` and `truncation_reason` before
interpreting a report. A complete read may still use retained samples for
statistics or quality. `report[name].is_approximate` flags sampled numeric
statistics, `unique_count_is_approximate` flags an estimated distinct count,
and `quality_sampled_dimensions` names sampled quality components.
`quality_score_bounds` carries intervals where the scores can be bounded.
A full-source score check on a complete read can decide from those intervals;
an interval crossing the threshold leaves the check inconclusive.

The [numeric contract](../schema/README.md#numeric-equality-contract) requires
identical serialized metrics across routes for the same logical data, schema
semantics, options and analyzed population. It compares Rust Serde output and
Python `to_dict()` / `to_json()`, with provenance compared separately. Raw
floats may differ in their final digits; values near `f64`'s limits belong to
an approximate domain. A sample and a full scan need not have identical metrics.

For very large files, you don't always need to read every row. dataprof provides two mechanisms to limit work.

### Sampling

Profile a representative subset instead of every row:

```python
# Python: a uniform random sample of 100,000 rows
from dataprof import SamplingStrategy
report = dp.profile("huge.csv", sampling=SamplingStrategy.reservoir(100000))
print(report.rows, report.sampling_applied, report.sampling_ratio)
```

The synchronous Rust snippets in this section go inside
`fn main() -> Result<(), dataprof::DataProfilerError>`, before its final `Ok(())`.

```rust
// Rust
use dataprof::{Profiler, SamplingStrategy};
let report = Profiler::new()
    .sampling(SamplingStrategy::Reservoir { size: 100_000 })
    .analyze_file("huge.csv")?;
```

Sampling bounds the cost of **analysis**, not of reading. A uniform sample can
only be drawn once the source has been seen to the end, so the file is still
read in full and `reservoir(n)` holds `n` rows in memory. To read less, use a
[stop condition](#stop-conditions) — the two compose.

Row sampling works for CSV files on the `auto` and `incremental` engines and
for CSV, JSON and JSONL inputs in `dataprof.asyncio`. Columnar CSV, synchronous
JSON/JSONL, every Parquet reader and synchronous in-memory routes reject
nontrivial sampling requests. `SamplingStrategy.none()` is accepted.

### Stop Conditions

Stop processing when a criterion is met, without needing to know the total size upfront:

```python
from dataprof import StopCondition

# Stop after 10k rows OR 50 MB, whichever comes first
stop = StopCondition.max_rows(10000) | StopCondition.max_bytes(50_000_000)
report = dp.profile("stream.csv", stop_condition=stop)
```

```rust
use dataprof::{Profiler, StopCondition};
let report = Profiler::new()
    .stop_when(StopCondition::MaxRows(10_000))
    .analyze_file("huge.csv")?;
```

## Async and Streaming

When embedding dataprof in a web service or processing live streams, use the async API:

### Python

These helpers ship in the published wheels; `pip install dataprof` is enough.
Use `await` inside an `async` function or a notebook:

```python
from dataprof.asyncio import profile_file, profile_url

# Profile a local file asynchronously
report = await profile_file("data.csv")

# Profile a remote file over HTTP
report = await profile_url("https://example.com/data.parquet")
```

### Rust

Enable `async-streaming` and add `bytes` as a direct dependency:

```toml
[dependencies]
dataprof = { version = "0.14", features = ["async-streaming"] }
bytes = "1.10"
```

```rust
use bytes::Bytes;
use dataprof::{Profiler, BytesSource, AsyncSourceInfo, FileFormat};

async fn profile_upload() -> Result<(), dataprof::DataProfilerError> {
    // Profile an async byte stream
    let bytes = Bytes::from("name,score\nada,100\n");
    let info = AsyncSourceInfo::new("upload", FileFormat::Csv)
        .size_hint(Some(bytes.len() as u64));
    let source = BytesSource::new(bytes, info);
    let report = Profiler::new().profile_stream(source).await?;
    println!("Profiled {} rows", report.execution.rows_processed);
    Ok(())
}
```

## Database Profiling

Profile data directly from PostgreSQL, MySQL, or SQLite without exporting to files.

### Python

On the published wheel, use the [ADBC route](../python/README.md#database-query-results-through-adbc):
pass an ADBC cursor's `fetch_record_batch()` to `dp.profile()`.

The connector API below is not in the published wheels. Build the Python
extension from a checkout with `python-async,database` and the connector
feature you need before using it.

```python
report = await dp.analyze_database_async(
    "postgres://user:pass@localhost/mydb",
    "SELECT * FROM users",
)
```

### Rust

Enable the PostgreSQL connector:

```toml
[dependencies]
dataprof = { version = "0.14", features = ["postgres"] }
```

```rust
use dataprof::Profiler;

async fn profile_users() -> Result<(), dataprof::DataProfilerError> {
    let report = Profiler::new()
        .connection_string("postgres://user:pass@localhost/mydb")
        .analyze_query("SELECT * FROM users")
        .await?;

    println!("Profiled {} rows", report.execution.rows_processed);
    Ok(())
}
```

See the [Database Connectors Guide](database-connectors.md) for connection strings, SSL, retry configuration, and more.

## Next Steps

- [Check an extracted file before publishing it](../../examples/README.md#check-a-file-before-publishing-it-in-ci) -- pinned wheel, required columns, null limits and retained evidence
- [Examples Cookbook](examples.md) -- copy-pasteable recipes for common tasks
- [Python API Guide](../python/README.md) -- full API reference
- [Rust Guide](../rust/README.md) for profiling inputs, reports, and policies
- [Profile a query result](query-results.md) with Arrow and a saved baseline
- [Database Connectors](database-connectors.md) -- advanced database setup
- [Contributing](../CONTRIBUTING.md) -- how to contribute to dataprof
