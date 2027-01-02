# Python API Guide

Complete reference for the `dataprof` Python package (v0.16.0). Options
marked 0.14 need that release or later, options marked 0.14.1 need that patch,
options marked 0.15+ need 0.15.0 or later, and options marked 0.15.1 need that patch.

For upgrade-sensitive changes to sampling, execution controls, quality scores,
parser behavior, semantic hints, and exception types, read the
[release notes](../release-notes.md) for 0.15.0 and their upgrade notes.

The Python API is built for quick inspection and follow-up analysis: point it at a file, DataFrame, Arrow batch, or ad-hoc notebook data and get back a report you can slice, export, and wire into notebooks or checks.

## Installation

```bash
pip install dataprof
# or with uv in a new directory (activate .venv or run via `uv run python`):
# uv venv && uv pip install dataprof
# or in a uv project: uv add dataprof
```

Supports standard, GIL-enabled CPython 3.11–3.15. PyPy, preview Python and
free-threaded builds are outside the supported wheel set; see the
[interpreter policy](../CONTRIBUTING.md#python-interpreters-and-release-wheels).
The package ships pre-built wheels for Linux, macOS, and Windows, and declares **no Python dependencies**. The base API needs nothing else: local file profiling, DataFrame and Arrow inputs, ad-hoc dict/bytes inputs, and report exports. Install the `pandas` extra only for pandas-typed exports (`to_dataframe()`, `describe()` as a DataFrame).

Install the producer library for DataFrame and Arrow inputs. The pandas
adapter uses pyarrow, and the polars adapter calls `to_arrow()`, which also
needs pyarrow. The `pandas` extra installs pandas; install pyarrow too for input
conversion.
Parquet file and bytes profiling uses the compiled reader and needs neither.

To profile a database table or query, read the result through an
[ADBC](https://arrow.apache.org/adbc/) driver, DuckDB, or ConnectorX and pass its Arrow stream to
`profile()`; see [Database Query Results Through ADBC](#database-query-results-through-adbc)
and [Profiling a database table](../guides/database-connectors.md).

Inspect the current installation without importing optional packages or trying
a network operation:

```python
import dataprof as dp

features = dp.capabilities()
print(features)

if features.pandas_interop and features.pandas_installed:
    # Both compiled interoperability and the optional Python package are present.
    ...
```

`features.commit` is the git hash the installed build was compiled from, and
`features.dirty` whether its Rust sources had uncommitted changes; both are
`None` where the build did not record them, as from an sdist. A development
build reports the version of the release it follows, so key anything that
depends on the exact build to the commit. Every report records the same in
`report.generator`, and `python -m dataprof.check --version` prints it.

## Quick Start

These examples run on a bare `dataprof` install with no local files or optional packages:

```python
import dataprof as dp

# Profile ad-hoc data or inline CSV bytes
report = dp.profile({"age": [31, 42, 29], "city": ["Rome", "Milan", "Rome"]})
print(f"{report.rows} rows, {report.columns} columns")
print(report.explain())  # the columns that cost each quality dimension its points

# Access columns directly
col = report["age"]
print(f"mean={col.mean}, nulls={col.null_percentage}%")

# Row lists and raw bytes work the same way
report = dp.profile([{"age": 31, "city": "Rome"}, {"age": 42, "city": "Milan"}])
report = dp.profile(b"age,city\n31,Rome\n42,Milan\n", format="csv")
```

To profile files on disk (CSV, JSON, JSONL, or Parquet; no extra packages needed):

```python
report = dp.profile("data.csv")
report = dp.profile("data.parquet")
```

Optional DataFrame and Arrow inputs require the producer library (`pandas` and `pyarrow` for pandas DataFrames; `pyarrow` alone for Arrow tables):

```python
# Requires pandas and pyarrow
import pandas as pd

df = pd.read_csv("data.csv")
report = dp.profile(df)
```

```python
# Requires pyarrow
import pyarrow.parquet as pq

table = pq.read_table("data.parquet")
report = dp.profile(table)
```

## `profile()` -- Primary Entry Point

```python
dp.profile(
    source,                          # str, Path, DataFrame, Arrow, dict, rows, or bytes
    *,
    memory_limit_mb=None,            # int -- memory cap
    format=None,                     # str -- file format override
    max_rows=None,                   # int -- row cap; Parquet samples across the file
    name=None,                       # str -- label for DataFrame/Arrow sources
    csv_delimiter=None,              # str -- override auto-detection (e.g. ";")
    csv_skip_lines=None,             # int -- lines to skip before the CSV header, e.g. a title or timestamp (0.17+)
    csv_flexible=None,               # bool -- files and buffers count ragged rows by default, False rejects them
    encoding=None,                   # str -- CSV text encoding: "utf-8" (default), "latin-1" or "windows-1252"
    jsonl_on_error="skip",           # "skip" | "strict" -- malformed records; skip keeps the prefix before a JSON array syntax error
    stop_condition=None,             # StopCondition
    on_progress=None,                # Callable[[ProgressEvent], None]
    progress_interval_ms=None,       # int -- ms between progress events
    metrics=None,                    # list[str] -- "schema", "statistics", "patterns", "quality"
    quality_dimensions=None,         # list[str] -- subset of dimensions to compute
    columns=None,                    # list[str] -- profile only these columns
    null_values=None,                # markers to add, a NullValues rule, or a dict by column
    locale=None,                     # str -- "CA"|"DE"|"FR"|"GB"|"IT"|"US"
    positive_columns=None,           # list[str] -- columns expected to be non-negative
    identifier_columns=None,         # list[str] -- semantic IDs, not measures; the first is the key
    temporal_columns=None,           # list[str] -- columns assessed for timeliness
    temporal_pairs=None,             # list[tuple[str, str]] -- start/end pairs compared as given
    reference_date=None,             # datetime.date | "YYYY-MM-DD" -- the date timeliness measures against
    duplicate_rows_exact_limit=None, # int -- distinct rows counted exactly for duplicate rows (default 1,000,000)
    unique_count_exact_limits=None,  # dict[str, int] -- exact distinct limits for named columns
    value_bounds=None,               # e.g. {"amount": (0, None)} to count negative amounts
    value_counts=None,               # list[str] | dict[str, int] -- exact value counts for named columns (default cap 64, max 1,024)
    group_by=None,                   # str -- profile one group per canonical value of this column
    group_limit=None,                # int -- maximum distinct groups retained when group_by is set (default 64, 1 to 1,024)
    unique_keys=None,                # list[list[str]] -- column groups whose repeated keys are counted (0.15+)
    unique_keys_exact_limit=None,    # int -- distinct keys kept per group (default 1,000,000, 0.15+)
    row_ignore_columns=None,         # list[str] -- columns left out of duplicate_rows and the whole-row fingerprint (0.17+)
    threads=None,                    # int -- most threads one scan uses (default: available processors, up to 8)
    source_version=None,             # str -- the caller's version of the source, recorded verbatim
    content_digest=None,             # bool | None -- SHA-256 of raw file or buffer bytes (default: on for CSV/JSON/JSONL, opt-in for Parquet)
) -> ProfileReport
```

`source_version` binds the report to the data it describes. A path or a stream
name is only a location, and the data behind it can change between the check
and the promotion. Pass the version you are about to promote: a Delta table
version, an Iceberg snapshot ID, a commit or load ID. The report records it
verbatim as `report.source_identity["version"]`, and it survives `save()` and
`load()`. dataprof neither interprets nor verifies it; the pipeline compares
it with what it promotes. An empty string raises `ValueError` before any data
is read.

```python
from deltalake import DeltaTable

table = DeltaTable("lake/orders")
version = table.version()
report = dp.profile(
    table.to_pyarrow_dataset().scanner().to_reader(),
    source_version=str(version),
)
assert report.source_identity == {"version": str(version)}
```

`dp.profile_file()`, `dp.Profiler().source_version(...)`, and
`python -m dataprof.check --source-version` take it too.

CSV reports carry `columnar` in `report.engine` and
`report.to_dict()["execution"]["engine"]`. The `engine=`, `chunk_size=` and
`sampling=` arguments were removed in 0.16 with the incremental engine; passing
any of them raises `ValueError`. Use `max_rows` to profile a prefix.

CSV, Parquet, Arrow and DataFrame sources are profiled on several threads, one
column per thread at a time. A scan uses the processors available to the
process, up to eight, and ends its threads when it returns. Pass `threads=2` to
leave cores to other work on a shared machine, or `threads=1` to stay on the
calling thread. `dp.Profiler().threads(...)` and `python -m dataprof.check
--threads` take it too. The profile metrics are the same whatever the count.
Execution time, throughput and peak memory can vary. JSON, dict
and row sources, and the per-group work of `group_by`, use one thread.

### Parquet directories

```python
report = dp.profile("release/")
subset = dp.profile_file(["release/part-2.parquet", "release/part-10.parquet"])
```

Both functions accept directories and nonempty lists of Parquet paths.
An empty list in `profile([])` still means zero records. A directory must
contain at least one regular `.parquet` file. Files starting with `.` or
`_` are ignored. Other files and subdirectories (including Hive
partitions) are refused. Links are followed. All parts must
match in field names, order, types and nullability. Metadata can differ.

Parts share one scan so duplicate rows and repeated keys span files.
Names sort lexically (`part-10` before `part-2`), with paths breaking ties.
Row positions, order-sensitive statistics and which rows fall in a
`max_rows` sample depend on this order. The cap applies across the dataset.
The report records `source_identity.part_count`, `parts_size_bytes` and `parts_sha256`.
Datasets refuse `content_digest=True` and `--content-digest`.

`python -m dataprof.check release/ --min-rows 100` checks each file separately.
Add `--one-dataset` to check the total with one result. This takes one
directory without `--recursive`. Keep `--baseline` outside that directory.
`--promote`, `--report` and `--write-policy` must write outside it, including
when a link leads to the destination.

**Source types:**

| Type | Description |
|---|---|
| `str` or `Path` | File path (CSV, JSON, JSONL, Parquet) or flat directory of Parquet parts |
| Nonempty list of paths | One Parquet dataset, sorted by filename |
| pandas `DataFrame` | In-memory DataFrame (`df.columns` only; index excluded) |
| polars `DataFrame` | In-memory Polars DataFrame |
| Narwhals `DataFrame` | Through its Arrow stream export; a Narwhals `LazyFrame` needs `.collect()` first |
| PyArrow `Table` or `RecordBatch` | Zero-copy via PyCapsule interface |
| Arrow `RecordBatchReader` / `__arrow_c_stream__` producer, or iterable of Arrow tables/batches | One-shot, incremental batch profiling; supports DuckDB relations, any object exposing `__arrow_c_stream__`, `polars.LazyFrame.collect_batches()`, and any list, tuple, generator or other iterable yielding objects with `__arrow_c_stream__` or `__arrow_c_array__` (such as PyArrow tables or batches, `dlt` `iter_arrow()`, Polars DataFrames, or a Hugging Face dataset's `with_format("arrow").iter(batch_size=1000)`). Structs, lists and maps profile as `nested`, as on Arrow tables. The first item sets the schema, later items must match it, and `max_rows` stops pulling from the iterator once reached. |
| `dict[str, list]` | Columns of cells; profiled natively, no dependencies |
| `list[dict]` | Row-oriented notebook data; rows may omit keys, which read as nulls |
| `bytes`, `bytearray`, `memoryview` or `io.BytesIO` | In-memory file contents; requires `format="csv"`, `"json"`, `"jsonl"`, or `"parquet"` |

Dict, row-dict, and byte inputs are profiled by the Rust core directly, so they
need no third-party package. That includes `format="parquet"`: byte buffers go
through the same compiled Arrow reader as Parquet files, so the two report the
same types, column order, and statistics, and `capabilities().local_parquet`
predicts both.

For a pandas `DataFrame`, dataprof profiles `df.columns` only and never includes
the index (whether `RangeIndex`, unnamed `Index`, named `Index`, or
`MultiIndex`) as columns. Call `df.reset_index()` before profiling if index
levels hold data you want profiled.

By default, a cell is missing when it is `None`, NaN, or a null-like token -- the same rule
the CSV, JSON, Parquet and Arrow paths use. The tokens are empty or whitespace,
`"null"` and `"nan"` in any case, and exactly `"NA"`, `"N/A"`, `"n/a"`, `"#N/A"`,
`"\N"` and `"None"`; `metric_semantics["null_tokens"]` records this vocabulary.
Note that a `dict` is *not* round-tripped through pandas, so an integer column
containing a null stays `integer` rather than being widened to `float`.

Dicts, row lists, pandas, polars and Arrow inputs apply `StopCondition.max_rows`
and row-only `|`/`&` compositions. They accept `StopCondition.never()` and
no-ops. Other stop conditions raise `ValueError` because those routes cannot
apply them. `max_rows` and
`stop_condition` remain mutually exclusive.

**Column order** follows the source on every input and transport: the CSV
header, the Parquet/Arrow schema, the dict or DataFrame key order, and for
JSON/JSONL the field order of the first record, with fields that only appear in
later records appended where they were first seen. Converting a dataset between
formats therefore does not reshuffle the report.

**Column projection** narrows a profile to the columns you name. `columns`
takes a list of source column names and is accepted by `dp.profile()`,
`dp.profile_file()`, and `dp.Profiler().columns([...])`:

```python
report = dp.profile("orders.csv", columns=["amount_eur", "city"])
list(report)        # ['city', 'amount_eur']
report.rows         # every row is still read
```

Projection selects columns, never rows: `report.rows` is unchanged, and each
retained column reports exactly the values it reports in an unprojected profile
of the same source — same types, statistics, patterns, and lengths. It applies
identically on every input and transport (CSV, JSON, JSONL, Parquet, bytes,
dicts, row dicts, DataFrames, and Arrow).

The projected report keeps **source order**, not the order you listed the names
in, so a projection is a filter on the report rather than a reordering of it.

Names are validated rather than silently ignored. A name absent from the source
raises `ValueError` listing the unmatched names, and so does a repeated name.
`columns=[]` is a projection onto no columns, which is distinct from
`columns=None` (no projection): it reports `columns == 0` while `rows` still
counts the rows that were read.

Quality is assessed over the projected columns only, so `quality_score`
generally differs from the score for the whole dataset. Two dimensions are
**withheld** rather than narrowed: `completeness` and `uniqueness` both report
row-level measurements (`complete_records_ratio`, `total_cells`,
`duplicate_rows`, `rows_checked`) that mean something different once a row has
been projected, and the report schema cannot mark only those fields as
projected. Rather than publish plausible numbers under full-row names, a
projected report leaves both dimensions `None` and out of
`assessed_dimensions()`:

```python
dp.profile("orders.csv").quality.completeness
# {'complete_records_ratio': 73.8, 'total_cells': 5000, ...}

dp.profile("orders.csv", columns=["amount_eur", "city"]).quality.completeness
# None
```

The overall score is therefore an average over fewer dimensions, and is often
*higher* than the unprojected score even for the same columns — dropping
`completeness` drops the dimension that penalizes nulls. Compare projected
scores against other projected scores, not against whole-dataset ones.

If a projection leaves no assessable dimension — `quality_dimensions` selecting
only `completeness` and/or `uniqueness` — the report carries no quality object
at all: `report.quality` is `None` and so is `quality_score`, which is the
"not analyzed" answer rather than a zero.

Semantic hints are resolved against the projection too — a `positive_columns`
hint naming a column that projection excluded raises, since that column is not
in the report it would describe.

Byte inputs use the file engines, including the same sampling, progress,
stop conditions, memory settings and content digests. CSV recovery defaults
to `csv_flexible=True`. JSON bytes also accept a nonempty object of
equal-length arrays as columns. A file treats that shape as one record.
Under `jsonl_on_error="skip"` an array syntax error preserves the records
before the fault and counts the error. JSON and JSONL buffers follow RFC 8259.
Like files, they treat the non-standard `NaN` and `Infinity` constants as malformed input, as well as
an integer outside the 64-bit range, a number that overflows a float, such as
`1e400`, and a string escape for a lone surrogate, such as `"\ud800"`.

**JSON record policy.** Only JSON objects are profileable records — they are the
only JSON value with named fields to become columns. A record that is valid JSON
but not an object (a scalar, an array, `null`) is never silently dropped: with
`jsonl_on_error="skip"` (the default) it is counted in `error_count` and the
records after it still profile, and with `jsonl_on_error="strict"` the first one
raises `ValueError` naming its JSON kind and its line in JSON Lines, or its
position in an array. Input whose every record is non-object fails, exactly as
all-malformed input does, and under `"skip"` too the error names the first
fault, with its line in JSON Lines. File and byte
transports apply this identically.

**Records with no fields.** A JSON object with no fields (`{}`) is a record: it
was read and analysed, and nothing was found in it. It profiles as a row against
zero columns, so `[{}, {}]` reports `rows == 2, columns == 0` on every transport
— file, bytes, and a Python list of dicts. That keeps three
shapes distinct:

| Shape | Meaning | Example |
|---|---|---|
| `rows > 0`, `columns == 0` | rows were read; none of them had fields | `[{}, {}]` |
| `rows == 0`, `columns == 0` | the input held no records | `[]` |
| `rows == 0`, `columns > 0` | a known schema with no rows under it | a CSV header line |

A zero-column report is a normal report: it serialises, round-trips, and
renders. `len(report)` counts columns, so it is `0` while `report.rows` is not.
A record with no fields is well-formed, so it is clean under both error
policies and never counted in `error_count`.

### Null markers by source and column

Pass a sequence of strings to **add** markers for one run. A list and
`dp.NullValues.add(...)` have the same effect. An empty list keeps the
defaults. Pass `dp.NullValues.replace(...)` to **replace** all text markers.

```python
import dataprof as dp

data = {"forn": ["Acme", "ND"], "region": ["NA", "EU"], "temp": [12, -200]}
report = dp.profile(data, null_values=["ND"])
assert report.check(max_null_count={"forn": 0}).verdict == "fail"

rules = {
    "*": ["ND", "-", "?", "n.d."],
    "region": dp.NullValues.replace([""]),
    "temp": ["-200"],
}
report = dp.profile(data, null_values=rules)
assert report["region"].null_count == 0
assert report["temp"].mean == 12
```

Each named column gets its complete rule. Here `temp` uses the common markers
plus `-200`. Only the other, unnamed columns use `"*"` (the common markers
if omitted). The `region` rule keeps `NA` as data and counts blanks as missing.
Use column names from the source, including when selecting a subset.

Text markers match exactly after trimming whitespace. The common markers
also match `null` and `nan` case insensitively. Numeric tokens match by
decimal value, so `"-200"`, `"-200.0"` and typed numeric `-200` all count as
missing and leave the minimum, mean, quantiles and outlier tests. An
identifier column can have a different rule from a measurement column.

`dp.NullValues.typed_only()` is shorthand for `dp.NullValues.replace([])`.
It keeps every present string, including blanks. Source nulls, missing fields
and typed NaNs always count as missing. For CSV files a blank field stays a
value and a field missing from a short row counts as missing.

The same keyword works on `profile_file`.
Use `dp.Profiler().null_values(rules)` on the builder.
Reusable rules snapshot their inputs.

`report.metric_semantics["null_tokens"]` records `"common_markers"` for
the default or a versioned object with the effective tokens, matching rules
and column overrides. A custom vocabulary that changes the definition makes
the report non-comparable with a default report. `compare()` withholds the
affected deltas and `check()` marks dependent change rules inconclusive.
Reprofile the baseline with the same rules or start a new baseline.

## `ProfileReport`

Returned by `profile()` and all analysis functions.

**Properties:**

| Property | Type | Description |
|---|---|---|
| `id` | `str \| None` | The report's identifier, as `compare()` and `check()` name it; `None` for a report loaded from a flat `to_dict()` summary, which does not record one |
| `timestamp` | `str \| None` | The report's creation timestamp, as `compare()` and `check()` record it; `None` for a report loaded from a flat `to_dict()` summary, which does not record one |
| `source` | `str` | Source identifier (file path, table name, etc.) |
| `source_type` | `str` | `"file"`, `"bytes"`, `"query"`, `"dataframe"`, `"stream"` |
| `source_format` | `str \| None` | The format a file, bytes or stream source was parsed as: `"csv"`, `"json"`, `"jsonl"`, `"parquet"`, or `"arrow"` for an Arrow C stream. `None` for query and dataframe sources, for a stream that recorded none, and for summaries written before 0.14 |
| `columns_declared` | `bool \| None` | Whether a dataframe source listed its columns before its rows: `True` for a frame, an Arrow table or a dict of columns, `False` for a list of records, whose columns are the keys of the records read. `None` for another kind of source, and before 0.15 |
| `modified_at` | `str \| None` | Last modification timestamp of a file source (RFC 3339 UTC, second precision) read from `data_source.modified_at` in the canonical document. `None` for non-file sources, when the filesystem provides no mtime, and for reports loaded from a flat `to_dict()` summary, which carries no `data_source` |
| `engine` | `str \| None` | Engine or parser that produced the report |
| `rows` | `int` | Number of rows processed |
| `columns` | `int` | Number of columns detected |
| `column_profiles` | `dict[str, ColumnProfile]` | Per-column statistics (by name) |
| `quality_score` | `float \| None` | Overall quality score (0--100) |
| `quality` | `DataQualityMetrics \| None` | Detailed quality breakdown |
| `quality_status` | `str` | Why `quality` is or is not there (see below) |
| `quality_error` | `str \| None` | The error a failed quality computation reported |
| `quality_sampled_dimensions` | `list[str] \| None` | Metric components computed from a retained sample rather than every scanned row; `None` when there is no assessment or a loaded document does not record it |
| `quality_score_bounds` | `dict \| None` | Where the scores over every scanned row lie when some were computed over a retained sample: `confidence_level`, `overall_score` and `dimension_scores`, each interval `{"lower", "upper"}` for a bounded sampled dimension or `None` for an exact, unassessed, or unbounded dimension. `None` when every assessed score is exact (see [quality gates](#check----quality-gates)) |
| `quality_columns_without_value_checks` | `list[dict] \| None` | Columns whose values no value-level check read, each `{"column": ..., "reason": "nested"}`: a struct, list or map column counts toward completeness and duplicate rows only. `[]` when every column was checked; `None` when there is no assessment or the report was written before 0.14. `repr()`, `to_markdown()`, `to_html()` and `to_llm_context()` print a note next to the score when it is not empty |
| `analysis_settings` | `dict[str, Any] \| None` | The settings it was profiled with that change what a score measures and are recorded nowhere else: `{"pattern_locale": "IT", "columns": {"selection": "all"}, "metric_packs": ["schema", "statistics", "patterns", "quality"], "temporal_pairs": []}`, where `"none"` means no locale, a `columns=` projection reads `{"selection": "listed", "names": [...]}`, `metric_packs` lists the packs the run computed (`"schema"` always), and `temporal_pairs` the declared start/end pairs as `[{"start": ..., "end": ...}]`, sorted, each once, both absent before 0.14; `None` for a report written before 0.13, whose settings are unknown |
| `row_fingerprint` | `str \| None` | Order-independent fingerprint of whole rows on a complete scalar read, when available. See [the schema notes](../schema/README.md) |
| `metric_semantics` | `dict[str, str \| dict] \| None` | How the measurements were defined (`null_tokens` is `"common_markers"` or, for a report measured with another vocabulary, a dict; see [the schema notes](../schema/README.md)), e.g. `{"text_length_unit": "unicode_scalar", "null_tokens": "common_markers", "pattern_match_count": "validated", "shape_moments": "adjusted_sample", "range_rule_count": "violating_values", "key_uniqueness_units": "non_null_values", "distinct_ratio_units": "non_null_values", "outlier_units": "tested_values", "key_column_source": "declared", "accuracy_comparison": "exact_values", "json_number_reading": "literal_digits", "sampled_score_estimator": "population_weighted", "date_statistics": "every_value", "outlier_spread": "nonzero_iqr", "date_forms": "two_digit_years", "value_facts": "scan_tallies", "timeliness_staleness": "declared_only", "precision_scoring": "diagnostic_literal_scale", "accuracy_scoring": "rules_only", "completeness_scoring": "cell_share", "column_fingerprint": "xxh3_128_sum_v1", "row_fingerprint": "xxh3_128_row_sum_v1", "slash_date_consistency": "majority_order", "temporal_pair_order": "timestamp", "decimal_separator_values": "numbers", "declared_text_typing": "every_value_numeric"}`; `None` for a report written before 0.12, whose definitions are unknown. A 0.12 report records only `text_length_unit`: it counted only empty, `null` and `nan` as missing, counted every regex match as a pattern match, and used another skewness and kurtosis estimator |
| `generator` | `dict[str, Any] \| None` | The dataprof build that produced it: `{"version": "0.13.0", "commit": "<40-hex>", "dirty": False}`. A development build carries the version of the release it follows; `commit` and `dirty` (uncommitted changes in the compiled Rust sources) tell them apart, and are absent where the build did not record them, as from an sdist. `None` for a report written before 0.13 |
| `source_identity` | `dict[str, Any] \| None` | Which data the report describes: `"version"` holds the `source_version=` the caller passed verbatim, `"http"` holds HTTP validators in a report saved before 0.16 from a remote HTTP read (`{"pinned": bool}`, plus `"etag"` and `"last_modified"` verbatim when sent by the server), and `"content_sha256"` holds the lowercase hex SHA-256 of the raw file or buffer bytes (computed in-pass by default on complete CSV/JSON/JSONL reads; opt-in via `content_digest=True` on Parquet). `None` when nothing was recorded. Local-file reports also record the file's mtime as RFC 3339 UTC (second precision), exposed as `report.modified_at` and under `data_source["modified_at"]` in `to_json()` |
| `execution_time_ms` | `int` | Total processing time |
| `throughput` | `float \| None` | Rows per second |
| `memory_peak_mb` | `float \| None` | Peak memory usage |
| `truncation_reason` | `str \| None` | Why processing stopped early |
| `source_exhausted` | `bool` | Whether the entire source was read |
| `ragged_row_count` | `int \| None` | Rows whose field count differed from the header (`0` = no ragged rows). Fresh reports always return an `int`; `None` when a loaded document omits the field. Reported for CSV files and buffers |
| `unterminated_quote` | `bool \| None` | `True` when a CSV source ended inside a quoted field: a quote was never closed, so the last record holds every row after it. `None` for non-CSV input and for a scan stopped before the end of the source. `csv_flexible=False` refuses such a source on both files and buffers |
| `nested_records` | `dict \| None` | Arrays of objects a JSON document holds under its keys, whose objects are not rows of the report: `{"arrays": 1, "largest": {"pointer": "/records", "records": 100}}`, with the array that holds the most objects named as a JSON Pointer. `{"arrays": 0}` means none. `None` for input that is not a JSON document (JSON Lines included), for a document left unread under `max_rows=0`, and for reports written before 0.17 |
| `csv_metadata` | `dict \| None` | How a CSV source was split: `delimiter`, `skip_lines` when `csv_skip_lines` skipped any, and `delimiter_detection` when detection chose it (`header_fields`, plus `runner_up` or `unlisted_delimiter` when the choice was not clear). `None` for other sources and for reports written before 0.14 |
| `recovery_events` | `list[dict[str, str]] \| None` | Ordered failed attempts and retries; `[]` means no recovery, `None` means history was not recorded |
| `sampling_applied` | `bool` | Whether sampling was used |
| `sampling_ratio` | `float \| None` | Fraction of data sampled |
| `sampled_row_ranges` | `list[list[int]] \| None` | Exact zero-based, half-open source row intervals when recorded; `[]` means zero selected rows |

For Parquet files and byte buffers, `max_rows=N` selects up to 32
contiguous ranges spread across the file, with exactly N rows when the file
is larger than the cap. The first and last rows are included for N ≥ 2;
N = 1 selects the middle row and N = 0 selects none. Selection is deterministic
and independent of row-group sizes, batch sizes and transport. The exact ranges
appear in `sampled_row_ranges` and `to_dict()["execution"]["sampled_row_ranges"]`.
`sampling_applied` is true, `sampling_ratio` is selected rows / file rows, and
`source_exhausted` is false with the usual `max_rows(N)` truncation reason.
A cap at or above the file row count reads the whole file without sampling.

Statistics and row-level quality metrics describe the selected population.
Duplicate detection includes matches across separate ranges. This deterministic
sample does not establish full-source uniqueness or provide an unbiased
estimate of full-source ratios. Before 0.12, local and byte-buffer Parquet caps
selected a prefix, while HTTP reads ignored the cap. Older reports have no
recorded ranges and load with `sampled_row_ranges=None`. Re-baseline capped
Parquet comparisons when upgrading.

**What happened to the quality computation:**

`quality is None` answers two different questions, so every report carries
`quality_status`. It is `computed` exactly when `quality` holds an assessment;
the other five states are the reasons it does not:

| `quality_status` | meaning |
|---|---|
| `computed` | quality was computed; `quality` holds the assessment |
| `not_requested` | the quality pack was deselected (`metrics=["schema"]`) |
| `no_data` | requested, but no quality sample was supplied to the assembler |
| `withheld_by_projection` | requested, but every requested dimension measures whole rows and `columns=` selected a subset |
| `failed` | requested and attempted; the computation failed, and `quality_error` says how |
| `unrecorded` | loaded from a report saved before 0.12 that carried no assessment |

An analyzed empty source reports `computed` with an empty assessment and
`quality_score=None`, whether or not it declares columns. This is distinct from
an unavailable quality sample (`no_data`).

A gate deciding on a report should branch on this before reading
`quality_score`: a failed computation and a run that never asked for quality
both leave the score `None`, and they are not the same verdict.

```python
import dataprof as dp

report = dp.profile("data.csv")
if report.quality_status != "computed":
    raise SystemExit(f"no quality to gate on: {report.quality_status}")
```

The same object is in `to_dict()["quality_status"]`, as `{"state": ...}` plus
an `"error"` key on `failed` only.

**Dict-like column access:**

```python
col = report["column_name"]          # -> ColumnProfile
"column_name" in report              # -> True/False
for name in report: print(name)      # iterate column names
len(report)                          # number of columns
```

**Export methods:**

```python
report.to_dict()                  # historical flat summary (rounded values)
report.to_json(indent=2)         # complete canonical Rust report as JSON
report.to_dataframe()            # pandas DataFrame -- all stats (requires pandas)
report.to_polars()               # polars DataFrame -- all stats (requires polars)
report.to_arrow()                # PyArrow Table -- all stats (requires pyarrow)
report.describe()                # transposed summary like pandas describe()
report.quality_summary()         # single-row dict for quality tracking
report.explain()                 # failing contributions per dimension, worst share first
report.to_html()                 # embeddable HTML (same as the notebook display)
report.to_markdown()             # GitHub-flavored markdown table
report.to_llm_context(max_tokens=1000, include_samples=False)  # short text for a model
report.compare(other)            # dict of quality/schema/null deltas vs another report
report.save("report.json")      # save to JSON
report.save("report.csv")       # save column profiles to CSV
report.save("report.parquet")   # save column profiles to Parquet (requires pyarrow)

# Round-trip a saved report without re-profiling (read-only view)
reloaded = dp.ProfileReport.load("report.json")   # from a saved .json file
reloaded = dp.ProfileReport.from_json(report.to_json())  # from a JSON string
reloaded = dp.ProfileReport.from_dict(report.to_dict())  # from a dict
```

### Rounding

All floating-point values in exported data are rounded. The precision is chosen
by what the number *is*, not by which object it lives on:

| Kind | Precision | Examples |
| --- | --- | --- |
| `0..100` percentage | 2dp | `null_percentage`, `coefficient_of_variation`, every float in the quality dimension dicts |
| moment statistic | 4dp, at most 12 significant digits | `mean`, `std_dev`, `variance`, `skewness`, `kurtosis` |
| other statistic | 4dp | `avg_length` |
| data value | 4dp | `min`, `max`, `median`, `mode` |
| `0..1` ratio | 4dp | `uniqueness_ratio`, `true_ratio` |

A `0..1` ratio takes 4dp so it carries the same resolution as the equivalent
percentage at 2dp. Data values take 4dp because a profiler must not report a
`min` the column never contained. Quartiles are the deliberate exception: they
stay at 2dp, being distribution landmarks rather than exact values. Moment
statistics are accumulated, and the order differs between input routes, so past
1e8 they also drop the digits beyond the twelfth significant one, where that
order shows.


**Ties** round the stored float, away from zero. This is the value actually
held, not the shortest decimal string that prints for it -- `23 / 4000 * 100`
prints as `0.575` but is stored just below it, and so rounds to `0.57`.

The Rust and Python layers implement the same convention and are held to shared
fixtures (`tests/fixtures/rounding_parity.json` and
`report_rounding_parity.json`), so the same data profiled through either gives
the same numbers. Raw property access on `ColumnProfile` returns unrounded Rust
values; use the export methods for rounded output. Cross-engine numeric
equality is defined on those serialized metrics, with no extra tolerance.
Native attributes may differ in their final digits with accumulation order;
loading a report retains the precision that was saved. Compare the same data,
schema semantics, analysis options and analyzed population, and exclude source
and execution provenance such as timing and memory from equality checks. See
the [numeric contract](../schema/README.md#numeric-equality-contract) for scope,
sampling and absence semantics.

**Round-trip fidelity:** a report reloaded with `from_dict`, `from_json`, or
`load` reports the same values as the report it was saved from, at the precision
above. Live and reloaded reports use the same read-only column, pattern, and
quality accessors. They read native values or the saved document respectively;
reloading does not recompute metrics or invent values for missing fields.
Both expose `dataprof.ColumnProfile` and `dataprof.DataQualityMetrics` objects,
so type checks and accessor behavior no longer depend on how a report was loaded.

## `ColumnProfile`

Per-column profiling statistics.

| Field | Type | Description |
|---|---|---|
| `name` | `str` | Column name |
| `data_type` | `str` | Inferred type: `"string"`, `"identifier"`, `"integer"`, `"float"`, `"date"`, `"boolean"`, `"nested"`. A `nested` column (struct, list or map) reports its counts only: `unique_count`, `type_homogeneity`, `locale_number_count`, `stats` and `patterns` are `None` |
| `total_count` | `int` | Total number of values |
| `null_count` | `int` | Number of null/missing values |
| `unique_count` | `int \| None` | Distinct value count |
| `invalid_count` | `int \| None` | Non-null values that did not parse as a finite number (parse failures and non-finite tokens like `inf`/`NaN`) and are excluded from the statistics. `None` = check did not run (non-numeric column, or statistics skipped); `0` = every non-null value parsed |
| `type_homogeneity` | `dict[str, int] \| None` | Non-null values counted by lexical class: `{"numeric", "date", "boolean", "text"}`. Tells a `string` column of ordinary text from one that defeated type inference, which `data_type` cannot. All four keys are always present; all-zero = classified with nothing to classify (all-null or no rows); `None` = the classification did not run. Counted over every value read on every route when `metric_semantics` records `value_facts`; a report written before 0.15 counted the values the profiler retained, so there a sum short of `total_count - null_count` is bounded by the 10k reservoir sample |
| `locale_number_count` | `int \| None` | Of the `text` values in `type_homogeneity`, how many are numbers written with a decimal comma or digit-group separators (`10,50`, `1.234,56`, `1,234.56`, `1'234.56`, `1 234,56`). dataprof does not parse them as numbers, so they are in no numeric statistic: a column of them is typed `string`, and a numeric column counts them in `invalid_count`. `None` = the count did not run (a `nested` column, or a report saved before 0.12); `0` = none found |
| `zero_padded_count` | `int \| None` | Of the `numeric` values in `type_homogeneity`, how many keep a leading zero (`007`, `08001`). At least 1% of them types the column as digit codes, so `string` with no mean; fewer leave it numeric, read as the numbers they spell. `None` = the count did not run (a `nested` column, or a report saved before 0.15); `0` = none found |
| `dot_grouped_count` | `int \| None` | Of the `numeric` values in `type_homogeneity`, how many are written as one dot group: an optional sign, one to three digits without a leading zero, a dot and three digits (`27.977`, `-1.500`; not `0.500`). They are read as decimals; where a dot groups thousands, each is a thousand times larger. When every numeric value of a `float` column has this form, the `ambiguous_dot_grouping` finding names it. `0` for a column whose source declared a type other than text (an Arrow `double`, a pandas `float64`); a pandas `object` or `category` column declares none. Values read from a typed array, such as a pandas `object` column of floats, are not counted. `None` = the count did not run (a `nested` column, or a report saved before 0.16) |
| `date_formats` | `dict[str, int] \| None` | Counts by date spelling, independent of metric selection. `{}` means no dates and `None` means unrecorded (0.17+) |
| `has_native_dates` | `bool` | The count includes dates rendered from typed values (0.17+) |
| `numeric_date_count` | `int \| None` | Numbers matching any compact or epoch form, including mixed forms. Assessed on strings, integers and floats with mixed lexical classes. `None` means unmeasured or absent from an older report |
| `numeric_date_form` | `str \| None` | Shared candidate behind `numeric_dates`, recorded only when every value is a number; absent when no warning applies |
| `pattern_values_checked` | `int \| None` | How many non-null values `patterns` were detected over: every value read, on every route. Short of `total_count - null_count`, the patterns and their `match_count` describe a sample. `None` = detection did not run, or a report saved before 0.15 |
| `native_type` | `dict[str, str] \| None` | The type the source declared, as `{"system": ..., "name": ...}`: `arrow` with the name pyarrow prints (`decimal128(12, 2)`, `timestamp[us, tz=UTC]`) for Arrow, polars and Parquet, `pandas` with the dtype for pandas; `postgresql` or `mysql` with the server's type name only in reports saved before 0.16 by the removed database connectors. Provenance, not a measurement: `data_type` is what dataprof profiled the column as. A column declared as text is profiled as numeric only when every value is a number. `None` = the source declares no type (CSV, JSON, JSONL, dicts, lists of records), or the report predates 0.14 |
| `null_percentage` | `float \| None` | Null ratio (0.0--100.0); `None` when no rows were read |
| `uniqueness_ratio` | `float \| None` | Distinct values / non-null values (`unique_count / (total_count - null_count)`); `None` when the column has no non-null values or distinct values were not counted |
| `min` | `float \| None` | Minimum (numeric columns) |
| `max` | `float \| None` | Maximum (numeric columns) |
| `mean` | `float \| None` | Mean (numeric columns) |
| `std_dev` | `float \| None` | Standard deviation |
| `variance` | `float \| None` | Variance |
| `median` | `float \| None` | Median |
| `mode` | `float \| None` | Mode |
| `skewness` | `float \| None` | Skewness |
| `kurtosis` | `float \| None` | Kurtosis |
| `coefficient_of_variation` | `float \| None` | CV |
| `quartiles` | `dict \| None` | `{"q1", "q2", "q3", "iqr"}`; `iqr` is `None` when `q3 - q1` overflows `f64` |
| `is_approximate` | `bool \| None` | Whether stats were estimated from a sample |
| `exact` | `dict \| None` | The order statistics exactly, on an integer or decimal-typed column: `min`, `max`, `median`, `q1`, `q2`, `q3` and `mode` where the float field is present. An integral value of an integer column is an `int`, every other value a `decimal.Decimal`; `to_dict()` and `to_json()` carry them as decimal strings. Declared decimals have public `data_type="float"`; ordinary floating-point columns have `exact=None` |
| `min_length` | `int \| None` | Shortest value, in Unicode scalar values (0.11: UTF-8 bytes) |
| `max_length` | `int \| None` | Longest value, in Unicode scalar values (0.11: UTF-8 bytes) |
| `avg_length` | `float \| None` | Mean length, in Unicode scalar values (0.11: UTF-8 bytes) |
| `true_count` | `int \| None` | Number of `True` values (boolean columns) |
| `false_count` | `int \| None` | Number of `False` values (boolean columns) |
| `true_ratio` | `float \| None` | Ratio of `True` values (0.0--1.0) |
| `min_datetime` | `str \| None` | Earliest parsed date (`YYYY-MM-DD`, date columns) |
| `max_datetime` | `str \| None` | Latest parsed date (`YYYY-MM-DD`, date columns) |
| `duration_days` | `float \| None` | Days between `min_datetime` and `max_datetime` |
| `year_distribution` | `dict[str, int] \| None` | Value counts by calendar year (string keys, e.g. `"2026"`) |
| `month_distribution` | `dict[str, int] \| None` | Value counts by calendar month (`"1"`--`"12"`) |
| `day_of_week_distribution` | `dict[str, int] \| None` | Value counts by weekday name (`"Monday"`--`"Sunday"`) |
| `hour_distribution` | `dict[str, int] \| None` | Value counts by UTC hour (`"0"`--`"23"`), when values carry a time of day |
| `slash_date_order` | `str \| None` | Resolved `NN/NN/YYYY` order: `"day_first"`, `"month_first"`, `"assumed_day_first"`, or `"mixed"` |
| `largest_gap` | `dict \| None` | Longest stretch between consecutive distinct days: `{"days": int, "from": "YYYY-MM-DD", "to": "YYYY-MM-DD"}` |
| `patterns` | `list[Pattern] \| None` | List of detected value patterns |

**Changed in 0.12 (#667).** Numeric columns with no finite parsed values and
boolean columns with no parsed booleans have no statistics block. Their statistic
accessors return `None`, including boolean counts and `true_ratio`. The declared
column type, row/null counts, and numeric `invalid_count` remain available. A
measured numeric zero or an all-false column still reports `0.0`. CSV columns
containing only nulls infer as text because CSV carries no declared type. A
column with no non-null value has no statistics block whatever its type, so an
all-null text column's `min_length`, `max_length` and `avg_length` are `None`,
not `0`.

This uses the existing absent-statistics representation (`ColumnStats::None` in
Rust); numeric fields do not become optional within `NumericStats`, and the report
schema version is unchanged. Saved reports remain readable as written: loading an
older report does not replace its recorded zeros. Re-profile the source to obtain
the corrected absence semantics.

**Changed in 0.12.** Text lengths count Unicode scalar values, not UTF-8 bytes
and not grapheme clusters. `"東京"` has a length of 2 and `"🙂"` a length of 1.
**In 0.11 and earlier the same values reported 6 and 4**, because every
accumulator used Rust's byte-valued `str::len()` under a field named `length`
(#627). ASCII text is unaffected, and reports written by different releases are
not comparable for non-ASCII text.

A combining sequence counts each scalar, so the decomposed spelling of e-acute
(`e` followed by U+0301) has a length of 2 while the precomposed spelling
(U+00E9) has a length of 1. The two render identically and profile differently.
Segmenting grapheme clusters instead would need a Unicode segmentation table and
a policy for which version of it; encoded size is a property of the encoding
rather than of the value, and is reported at the source level instead.

Declared decimals in Arrow, Parquet, PostgreSQL `NUMERIC` and MySQL `DECIMAL`
are read from their decimal digits (0.14), including quality-only runs that
omit the statistics pack. A pandas `object` column does not declare its
values as decimals; use an Arrow decimal dtype to retain that declaration.
See the [declared decimal example](../guides/examples.md#inspect-schema-drift-and-declared-decimals).

## `Pattern`

Represents a pattern found in a column. Matches pass both the regular expression
and the semantic validator, when the detector has one. The counts and percentages
describe the analyzed non-null values, which may be a sample of the column.

| Field | Type | Description |
| --- | --- | --- |
| `name` | `str` | Name of the pattern (e.g. `"Email"`, `"URL"`) |
| `regex` | `str` | Regular expression used for matching |
| `match_count` | `int` | Number of analyzed non-null values passing validation |
| `match_percentage` | `float` | Percentage of analyzed non-null values passing validation (0.0--100.0) |

## Configuration

### `Profiler`

A builder for the options of `profile()`, as chained methods. Call
`.profile(source)` to run it:

```python
report = dp.Profiler().max_rows(5000).profile("data.csv")
```

It has one method per option of `profile()` except `jsonl_on_error`, and
`.stop_when()` for a stop condition by name.

### `StopCondition`

Composable early-termination conditions. Combine with `|` (any) or `&` (all):

```python
from dataprof import StopCondition

# Stop after 10k rows or 50 MB
stop = StopCondition.max_rows(10000) | StopCondition.max_bytes(50_000_000)

StopCondition.never()              # process everything (default)

report = dp.profile("huge.csv", stop_condition=stop)
```

On CSV files, the columnar engine evaluates `max_rows` and `max_bytes`, alone
or combined with `|` and `&`. It checks `max_bytes` after each batch of rows, so
it can read up to one batch past the limit, and reads a file that fits in one
batch whole. `StopCondition.schema_stable`, `confidence_threshold`,
`memory_pressure`, `schema_inference` and `quality_sample` were removed in 0.16
with the incremental engine, the only engine that evaluated them; calling one
raises `ValueError`.

### `ProgressEvent`

Track progress with a callback:

```python
def on_progress(event):
    if event.percentage is not None:
        print(f"{event.percentage:.1f}% ({event.rows_processed} rows)")

report = dp.profile("data.csv", on_progress=on_progress)
```

Every file route reports at least a `started` and a `finished` event. A CSV
also reports `schema_detected` and `chunk_processed` events while it reads, one
per decoded batch; JSON and Parquet read without reporting, so they send the two
bracketing events only. The columnar engine estimates `estimated_total_rows` and
`percentage` from the bytes read.

Event fields: `kind`, `rows_processed`, `bytes_consumed`, `elapsed_ms`, `processing_speed`, `percentage`, `column_names`, `total_rows`, `total_bytes`, `truncated`, `message`, `estimated_total_rows`, `estimated_total_bytes`.

## `DataQualityMetrics`

Quality metrics informed by ISO 8000 and ISO/IEC 25012, accessible via
`report.quality`. The aggregate score is dataprof's formula, not an ISO-defined
or certified score:

```python
q = report.quality

# Overall score. None when no dimension was assessable — a header-only file, or
# one whose every dimension had a zero denominator. `assessed_dimensions()` is
# empty for exactly those reports, and `report.quality_score` agrees.
print(q.overall_quality_score())
print(q.assessed_dimensions())
print(q.score_weights)  # relative weights used by dataprof's aggregate formula

# Nested dimension evidence (None when the dimension was not assessed)
print(q.completeness)    # {"missing_values_ratio": ..., "complete_records_ratio": ..., "null_columns": [...]}
print(q.consistency)     # {"data_type_consistency": ..., "format_violations": ..., "encoding_issues": ...}
print(q.uniqueness)      # {"duplicate_rows": ..., "key_uniqueness": ..., "high_cardinality_warning": ...}
print(q.accuracy)        # {"outlier_ratio": ..., "range_violations": ..., "rule_violating_values": ..., "rule_values_checked": ...}
print(q.timeliness)      # {"future_dates_count": ..., "stale_data_ratio": ..., "temporal_violations": ...}
print(q.validity)        # {"valid_values_ratio": ..., "invalid_values": ..., "values_checked": ...}
print(q.precision)       # {"decimal_places_consistency": ..., "inconsistent_precision_values": ..., "numeric_values_checked": ...}
```

A dimension's evidence is present only when it assessed something. `None` covers
both "not computed" and "computed with nothing to divide by": no cells, no
non-null values, no numeric values, no dates, no confidently detected pattern.
A dimension holding only unscored diagnostic contributions (such as `precision`,
or `accuracy` when only `outliers` ran with no range or sign rules) still
exposes its evidence block and `contributions(dim)`, while its
`dimension_scores()` entry is `None` and it sits outside
`assessed_dimensions()`.

`assessed_dimensions()` narrows the scored dimensions to those carrying nonzero
weight in the overall score. A dimension given a weight of `0.0` still holds
evidence and a score while sitting outside `assessed_dimensions()`, because it
contributes nothing to the aggregate. Branch on `dimension_scores()` to ask
"was this scored", on the dimension evidence dict to ask "was this measured",
and on `assessed_dimensions()` to ask "is this behind the overall score".

That distinction is the point rather than a technicality. `validity` reporting
`valid_values_ratio: 100.0` from `values_checked: 0` reads as a clean bill of
health for something nobody looked at, and any file without a pattern-bearing
column used to report exactly that. Serialized reports follow the same rule: an
unassessed dimension has no key, so a stored report cannot be read as a perfect
score either.

Flat `DataQualityMetrics` accessors, deprecated in 0.9, are removed in 0.12.
The old names raise `AttributeError` naming the replacement key. Use nested
dimensions so skipped dimensions are explicit (see the
[migration table](https://github.com/AndreaBozzo/dataprof/blob/v0.12.0/docs/release-notes.md#removed-flat-quality-accessors)):

```python
if q.completeness is not None:
    q.completeness["missing_values_ratio"]
```

`negative_values_in_positive` is driven by explicit `positive_columns`; dataprof
does not infer positive-only domains from column names. `identifier_columns`
marks numeric-looking IDs as semantic strings so numeric stats and outlier
metrics do not treat them as measures. Its first entry the source has is also
the key `key_uniqueness` measures; with none declared (or when the declared key
holds only nulls) `key_uniqueness` is `None` (`null` in JSON) and there is no
key component, since a name cannot tell a table's key from a foreign key. List
the table key first: `identifier_columns=["order_id", "customer_id"]`.
Timeliness scoring checks confidently inferred date columns for future dates and
start/end ordering by default. `temporal_columns` declares columns to check for
staleness (`stale_dates`, older than `max_data_age_years`) and adds columns
whose dates inference cannot identify confidently, such as mixed-format date
strings. On inferred `date` columns, consistency scores non-date values as
`type_mismatch`, unparseable date shapes as `invalid_dates`, and valid dates
in a minority format as `mixed_date_formats`. `temporal_pairs=[("valid_from", "valid_until")]`
declares start/end pairs that timeliness compares row by row, for names no role
word pairs; the remaining temporal columns are still paired by name. From 0.15 a
pair is compared by its full timestamps when both values have a time: as UTC
instants when both have an offset, as written when neither has one. Otherwise it
is compared by calendar day, the UTC day for a value with an offset: an end date
equal to the day of its start timestamp is in order.
Through 0.14 every pair was compared by calendar day.

Timeliness judges dates against today's UTC date unless `reference_date` fixes
one, so an unchanged file's timeliness score moves as the calendar does. Pass
`reference_date=datetime.date(2026, 6, 10)` (or `"2026-06-10"`) to make it
reproducible, for example in a gate on `min_quality_score`. The report records
the clock it used in `quality.timeliness["clock"]`: `mode` (`"fixed"` or
`"rolling"`), `reference_date`, `timezone` and `max_data_age_years`.

Hints are validated, never silently dropped. A hint that names a missing column
raises `ValueError` listing the unmatched names and the available columns; a
`positive_columns` hint on a column with no numeric values, or a
`temporal_columns` hint on a column with no dates, is likewise rejected. A
`temporal_pairs` entry is checked the same way: a missing column, or a column
with no dates, raises `ValueError` naming `temporal_pairs`, as does a pair that
names one column twice or that is also declared in the reverse order.
`report.semantic_hint_bindings` records how each hint bound — `column`, `kind`,
`checked_values`, `matched_values`, and `exact` (whether the counts covered
every row or a sample). Each column of a declared pair is recorded once, with
kind `temporal_pair`:

```python
report = dp.profile("readings.csv", positive_columns=["pressure"])
report.semantic_hint_bindings
# [{"column": "pressure", "kind": "positive",
#   "checked_values": 1000, "matched_values": 1000, "exact": True}]
```

**Selective dimensions** -- compute only what you need:

```python
report = dp.profile("data.csv", quality_dimensions=["completeness", "uniqueness"])
# report.quality.consistency will be None
# report.quality.completeness will have values
```

**Per-component contributions (`contributions()` and `explain()`):**

Each assessed dimension exposes the per-column and table-wide checks behind its
score through `report.quality.contributions(dimension)`, which returns a list
of read-only `QualityContribution` objects (`column`, `component`, `checked`,
`failing`, `scored`, `rule`, `coverage`), or `None` when the dimension was not
assessed or the report was loaded from a document without contributions.
`coverage` is `"complete"` or `{"sampled": {"sample_size": N, "population": M}}`,
so sampled dimension scores can also be recomputed directly from the
contributions alone:

```python
for c in report.quality.contributions("timeliness") or []:
    print(c.column, c.component, f"{c.failing}/{c.checked}", c.rule, c.coverage)
```

`report.explain(dimension=None)` returns a plain-text breakdown of the failing
contributions, ordered scored deductions first (worst failing share first) and
unscored diagnostics after them marked `(unscored)`, for every measured
dimension or for the named dimension. Diagnostic-only dimensions (those with no
scored contributions, such as `precision`) render as `<dimension>: unscored`:

```python
print(report.explain())
print(report.explain("timeliness"))
```

Both `report.quality.contributions(...)` and `report.explain()` work identically
on live reports and on reports reloaded with `load()`, `from_json()`, or
`from_dict()`.

## Export Methods

### `to_llm_context()`

`report.to_llm_context(max_tokens=1000, include_samples=False)` renders a short
text summary for a language model: shape, caveats, quality flags, schema and
detected pattern names. The output is cut to about `max_tokens`, estimated as
one token per four characters; the dataset header is always kept, even when it
is longer. Cell values are left out by default, and values
of a detected sensitive pattern are never shown. `include_samples=True` adds the
numeric minimum and maximum of columns that pattern detection cleared.

### `to_dataframe()` / `to_polars()` / `to_arrow()`

All three return an enriched table of column profiles with rounded values:

```python
# pandas DataFrame
df = report.to_dataframe()

# polars DataFrame (no pandas dependency needed)
pl_df = report.to_polars()

# PyArrow Table (no pandas dependency needed)
table = report.to_arrow()
```

Columns included: `name`, `data_type`, `total_count`, `null_count`, `null_percentage`,
`unique_count`, `unique_count_is_approximate`, `uniqueness_ratio`, `invalid_count`,
`locale_number_count`, `zero_padded_count`, `dot_grouped_count`, `numeric_date_count`,
`numeric_date_form`, `pattern_values_checked`,
`dominant_type`, `dominant_type_share`,
`min`, `max`, `mean`, `std_dev`, `variance`,
`median`, `mode`, `skewness`, `kurtosis`, `coefficient_of_variation`, `q1`, `q2`,
`q3`, `iqr`, `is_approximate`, `outlier_count`, `min_length`, `max_length`,
`avg_length`, `true_count`, `false_count`, `true_ratio`, `top_pattern`,
`top_pattern_pct`, `top_pattern_category`, `top_pattern_confidence`.

### `describe()`

Transposed summary similar to `pandas.DataFrame.describe()`:

```python
desc = report.describe()
#          col_a   col_b   col_c
# count    1000    1000    1000
# null%    0.0     2.1     0.0
# unique   45      800     3
# mean     34.5    None    None
# std      12.1    None    None
# min      1.0     None    None
# 25%      25.0    None    None
# 50%      33.0    None    None
# 75%      44.0    None    None
# max      99.0    None    None
```

Returns a pandas DataFrame if available, otherwise a dict-of-dicts.

### `quality_summary()`

Single-row dict for easy aggregation across multiple reports:

```python
qs = report.quality_summary()
# {"source": "data.csv", "rows": 1000, "quality_score": 92.3,
#  "completeness": 98.0, "consistency": 95.0, ...}

# Track quality over time
import pandas as pd
rows = [dp.profile(f).quality_summary() for f in files]
history = pd.DataFrame(rows)
```

### `to_html()` / `to_markdown()`

Render the report for sharing outside a notebook:

```python
html = report.to_html()          # same rich table Jupyter shows, as a string
open("report.html", "w").write(html)

md = report.to_markdown()        # GitHub-flavored markdown table
# Paste straight into a PR comment, issue, or Slack message
```

### `load()` / `from_json()` / `from_dict()`

Rebuild a report from previously exported data without re-profiling. The
reconstructed report is a **read-only view** backed by the exported values, but
all export methods (`to_json`, `to_markdown`, `to_dataframe`, `describe`,
`quality_summary`, mapping access, …) work as usual.

`load(path)` is the path-based entry point — the natural counterpart to
`save()`. Only `.json` files carry a full report; `.csv` / `.parquet` store
column profiles only and cannot round-trip:

```python
report.save("report.json")
# ...later...
reloaded = dp.ProfileReport.load("report.json")
reloaded.quality_score          # == the original report's quality_score
reloaded["email"].null_percentage
```

`from_json(text)` and `from_dict(data)` take an in-memory JSON string or dict
instead of a file path:

```python
reloaded = dp.ProfileReport.from_json(report.to_json())
reloaded = dp.ProfileReport.from_dict(report.to_dict())
```

#### Report schema versioning

Saved reports are durable artifacts — CI baselines, drift references, agent
inputs — so the document carries its own schema version, independent of the
package version:

```python
report.to_dict()["schema_version"]   # == dp.REPORT_SCHEMA_VERSION
```

The compatibility policy when loading:

| Document | Behavior |
|---|---|
| No `schema_version` field | Legacy pre-0.10 report; loads through a compatibility path |
| `schema_version` ≤ `dp.REPORT_SCHEMA_VERSION` | Loads normally; unknown additive fields from newer writers are ignored |
| `schema_version` > `dp.REPORT_SCHEMA_VERSION` | Raises `ValueError` immediately — an incompatible report is never partially decoded |

The version only increments when the document format itself changes
incompatibly, not on every dataprof release. The same field with the same
semantics appears in reports serialized from Rust (`serde`), where readers
enforce the identical policy.

The committed [JSON Schema 2020-12 contract](../schema/profile-report.v1.schema.json)
can validate `to_dict()`, `to_json()`, and JSON `save()` output in CI or another
consumer. Version 1 includes both the high-level Python export shape and the
complete Rust serialization shape; see the
[schema notes](../schema/README.md) for compatibility and regeneration rules.

In 0.12, `to_json()` and JSON `save()` write the complete Rust document, with
`data_source`, `column_profiles`, `id`, `timestamp`, and `quality.metrics` /
`quality.confidence`. `to_dict()` keeps the historical summary keys `source`,
`source_type`, `columns`, and flattened quality scores. It is a convenience
projection, so `json.loads(report.to_json())` is the way to obtain the complete
document as a dictionary. All three loaders accept both layouts. An old flat
document stays flat on resave because its missing provenance cannot be inferred.

When quality metrics are present, the summary's `quality` block always carries a
`low_sample_warning` boolean (`true` when the profiled sample was below the
recommended minimum of 10 rows, `false` otherwise). It round-trips through
`to_dict()`/`from_dict()`; treat `quality_score` and the per-dimension ratios
as directional rather than reliable whenever it is `true`.

### `findings()` -- what deserves attention

A report holds every metric and says nothing about which ones matter.
`findings()` turns the metrics already computed into a short, deterministic
list, so the call site does not have to invent thresholds:

```python
report = dp.profile("orders.csv")
result = report.findings()

for finding in result:
    print(finding.severity, finding.code, finding.column, finding.evidence)
# warning null_heavy amount {'null_percentage': 25.0, 'threshold': 20.0}
# info constant_column channel {'non_null_count': 4, 'unique_count': 1}
# info sensitive_pattern email {'category': 'contact', 'match_percentage': 100.0, 'pattern': 'Email'}
```

Each finding has a stable `code`, a `severity` (`"warning"` or `"info"`), the
`column` it concerns (`None` for the whole report), the `evidence` that caused
it, and a fixed `summary` sentence. Evidence is metric values, thresholds, and
names; no finding carries a raw cell value, though the pointer of `nested_records` names
keys of the document.

| Code | Severity | Reported when |
|---|---|---|
| `all_null` | warning | Every value of a column is null |
| `null_heavy` | warning | A column's null percentage is at least `null_heavy_percentage` (default 20) |
| `mixed_types` | warning | Values outside a column's dominant lexical type are at least `mixed_types_percentage` (default 5) of those classified. `dominant_type` in the evidence says which way the mix leans. Identifier columns are exempt |
| `locale_numbers` | warning | At least half of a column's text values are numbers written with a decimal comma or digit grouping (`locale_number_count`), which no numeric statistic includes. Identifier columns are exempt |
| `ambiguous_dot_grouping` | warning | Every numeric value of a `float` column is written as one dot group, such as `27.977` (`dot_grouped_count`). The column was read as decimals; where a dot groups thousands, its statistics are a thousandth of the source's values. Real three-place decimals between 1 and 999 (`1.500` kg) raise it too: the values cannot tell the two readings apart. A column with a declared type other than text is not read |
| `numeric_dates` | warning | Every number could be a compact day or timestamp (`compact_date`: `YYYYMMDD`, `YYYYMMDDHH`, `YYYYMMDDHHMM`, `YYYYMMDDHHMMSS`), or a Unix timestamp in 2000 through 2099 at one scale (`epoch_seconds`, `epoch_milliseconds`, `epoch_microseconds`, `epoch_nanoseconds`). Inferred compact timestamps become text. Declared integers and epochs retain numeric statistics. Columns with any value that is not a number and dense ID runs are excluded, but other IDs can match. See the [evidence rule](../schema/README.md#numeric-date-candidates-in-v1) |
| `duplicate_rows` | warning | The source holds exact duplicate rows. Columns a loader adds per row (such as a generated row ID or load timestamp) hide repeated rows unless named in `row_ignore_columns` (0.17+) |
| `key_duplicates` | warning | The declared key column (the first `identifier_columns` entry the source has) holds a non-null value more than once. `repeated_values` is the key's non-null values minus its distinct values, so it sees a key repeated on rows that differ elsewhere, which `duplicate_rows` does not. Nulls are not repeats. Without a declared key the rule is listed as `not_assessed` |
| `future_dates` | warning | Date values fall after the timeliness reference date recorded in `quality.timeliness["clock"]` |
| `temporal_order_violations` | warning | Start dates fall after their paired end dates |
| `ragged_rows` | warning | Rows had a different field count from the header and were recovered |
| `unterminated_quote` | warning | A CSV source ended inside a quoted field, so its last record may hold several source rows |
| `delimiter_ambiguous` | warning | Delimiter detection found another candidate (`runner_up`) that reads the sampled CSV records as well as the one it chose (`delimiter`). Set `csv_delimiter` to choose |
| `header_not_split` | warning | No candidate delimiter (comma, semicolon, tab, pipe) splits the CSV header, so the source was read as one column, while another character (`unlisted_delimiter`) splits the header and every sampled record alike. A plain one-column file is not reported |
| `nested_records` | warning | A JSON document is one object that holds arrays of objects under its keys, such as `{"meta": {...}, "records": [...]}`, so it was read as one row and those objects were not. A byte buffer whose only key holds the array is read as one column instead, with the objects as its cells, and raises it too. `pointer` names the array with the most objects and `records` counts them, leaving out its other elements. `pointer` is made of the document's own keys, so it shows any data used as a key. A single record that really owns a list, such as an order with its lines, raises it too. JSON Lines never does |
| `records_skipped` | warning | Errors were counted while reading, e.g. JSONL lines skipped under `jsonl_on_error="skip"` |
| `constant_column` | info | Every non-null value of a column is the same one, seen more than once |
| `sensitive_pattern` | info | A column confidently matches a contact or financial pattern, a US SSN, or an Italian codice fiscale |
| `partial_scan` | info | The scan stopped early or sampled rows (`reason` is `"truncated"` or `"sampled"`) |

Findings sort by severity, then code, then report-level before column-level,
then column position. The default thresholds are the ones `to_llm_context()`
flags at. Findings compare at the report's 2dp precision and the flags do not,
so a share within rounding of a threshold (4.9992% against 5) can be a
finding without being a flag. Both thresholds take a percentage above 0 and at
most 100, and are applied at 2dp, so the evidence states exactly the threshold
that was compared. Anything else, including a value that rounds to 0, raises
`ValueError`:

```python
report.findings(null_heavy_percentage=50, mixed_types_percentage=10)
```

**Absence is not a clean result.** A rule whose input the report does not
carry produces no finding and is listed in `result.not_evaluated`, so an empty
`result.findings` means "looked, found nothing" only for the rules not listed
there. The result has no `len()`, and `bool(result)` raises `TypeError`, so
`if not report.findings():` cannot silently read an unevaluated rule as clean.

```python
dp.profile("orders.csv", metrics=["schema"]).findings().not_evaluated
# ({'code': 'duplicate_rows', 'reason': 'quality_unavailable', 'quality_status': 'not_requested'},
#  ...
#  {'code': 'sensitive_pattern', 'reason': 'not_computed', 'columns': ['order_id', 'email', ...]})
```

| `reason` | Meaning |
|---|---|
| `quality_unavailable` | The report carries no quality assessment; `quality_status` says why |
| `not_assessed` | Quality was computed, but the dimension the rule reads had nothing to assess |
| `estimated` | The rule reads an estimated duplicate or distinct count |
| `sampled` | The count is zero, but it came from the retained quality sample, so it rules nothing out for the rows the sample left behind. This is the ordinary state for timeliness on a source larger than the sample. A nonzero count is still reported |
| `unrecorded` | The report does not record what the rule needs. Either the document was written before dataprof recorded it (ragged rows before 0.10, quality sample coverage, locale-formatted numbers and the CSV quote state before 0.12, how the key column was chosen before 0.13, records under a key of a JSON document before 0.17), a saved report or flat summary omits it (`ragged_row_count`, `source_exhausted`, `sampling_applied`, `unterminated_quote`), or a CSV scan stopped before the end of its source, where the quote state is checked. A quote check on a source that is not CSV passes instead: it does not apply |
| `not_computed` | The metric was not computed for the listed `columns` (pack not selected, or a nested column) |
| `no_values` | The listed `columns` had no values to look at |

**Findings are derived, not stored.** They are not part of the saved report,
and a report loaded with `ProfileReport.load()` or `from_dict()` yields the
same findings as the one that was saved. Findings describe the rows the report
read: a truncated or sampled scan adds `partial_scan` rather than withholding
the rest. For a pass/fail decision about the whole source, use `check()`.

`result.to_dict()` / `to_json()` serialize the whole result, identical to what
the Rust `FindingPolicy` writes for the same report and thresholds.

### `check()` -- quality gates

State a policy as data and get a structured verdict back. Nothing is printed,
the process is not exited, and the report is not modified, so this composes
into a pipeline or application. The same policy is available through
`python -m dataprof.check`.

```python
report = dp.profile("daily_drop.csv")
result = report.check(
    min_quality_score=90,
    max_null_count={"customer_id": 0},
    max_null_percentage={"*": 20},
    max_duplicate_rows=0,
    require_metrics=["quality"],
)

if not result.passed:
    for check in result.violations:
        print(check.code, check.column, check.message, check.observed)
```

| Keyword | Type | Meaning |
|---|---|---|
| `policy` | `str \| os.PathLike[str]` | Path to a UTF-8 JSON policy file read through the same strict loader as `python -m dataprof.check --policy`; non-default keywords override matching keys, and `baseline` combines with it |
| `min_rows` | `int` | Floor for the number of rows the scan read |
| `min_quality_score` | `float` | Floor for the overall score, 0--100. When it fails, `check.message` names up to the three worst failing scored contributions |
| `min_dimension_scores` | `dict[str, float]` | Floor per ISO 25012 dimension, 0--100. When a dimension fails, `check.message` names up to its three worst failing scored contributions |
| `max_null_percentage` | `dict[str, float] \| float` | Ceiling for a column's null percentage, 0--100. `"*"` sets the limit for every column without its own entry; a bare number means the same as `{"*": number}`. On a report without columns a `"*"` limit leaves one check with no column, `not_evaluated` (0.15+) |
| `max_null_count` | `dict[str, int] \| int` | Ceiling for a column's null count, decided on the exact count (0.13.1+). Same shape as `max_null_percentage`; `{"customer_id": 0}` means no nulls at any row count |
| `max_invalid_percentage` | `dict[str, float]` | Ceiling for the percentage (0--100) of a column's non-null values that did not parse as its type, read from `invalid_count`: `{"votes": 5}`. Names its columns; there is no `"*"` form |
| `max_invalid_count` | `dict[str, int]` | Ceiling for the exact count of a column's non-null values that did not parse as its type: `{"votes": 0}` means every value parsed, at any row count. Names its columns; there is no `"*"` form |
| `max_duplicate_rows` | `int` | Ceiling for the exact duplicate-row count. Columns a loader adds per row hide repeated rows unless named in `row_ignore_columns` (0.17+; see [Leaving loader columns out of whole-row measures](#leaving-loader-columns-out-of-whole-row-measures)) |
| `unique_columns` | `Sequence[str \| Sequence[str]]` | Columns whose non-null values must not repeat, such as a business key; whole-row duplicates miss a reused key whenever another column differs (0.14+). An ordered group such as `["country", "year"]` checks a key over several columns, profiled with `unique_keys` (0.15+) |
| `max_date_age` | `dict[str, int]` | Days a column's newest date may lie before the timeliness reference date the report recorded, so a feed that stopped moving fails: `{"published_at": 3}`. Names its columns; there is no `"*"` form (0.14+) |
| `max_date_gap` | `dict[str, int]` | Days the largest gap between a column's consecutive distinct dates may span, so a daily file that lost a period from its middle fails: `{"published_at": 1}` allows no missing day. Names its columns; there is no `"*"` form (0.14+) |
| `min_value` | `dict[str, float]` | Inclusive lower bound for a numeric column's reported minimum: `{"amount": 0}`. Names its columns; there is no `"*"` form (0.15+) |
| `max_value` | `dict[str, float]` | Inclusive upper bound for a numeric column's reported maximum: `{"amount": 1e6}`. Names its columns; there is no `"*"` form (0.15+) |
| `column_types` | `dict[str, str]` | Expected type per column (`"string"`, `"identifier"`, `"integer"`, `"float"`, `"date"`, `"boolean"`, `"nested"`): `{"id": "integer"}`. Needs no baseline and has no `"*"` form (0.15+) |
| `allowed_values` | `dict[str, list[str \| int \| float \| bool]]` | Allowed canonical non-null values per named column: `{"status": ["active", "closed"]}`. Needs the column profiled with `value_counts`; has no `"*"` form |
| `require_metrics` | `list[str]` | Metrics that must have been analyzed: `"quality"`, or a dimension name |
| `scope` | `str` | `"full_source"` (default) or `"observed"` |
| `baseline` | `ProfileReport` | A saved report to measure change from |
| `allow_missing_baseline` | `bool` | When true and `baseline` is absent, record change rules as `not_applicable`. Defaults to false |
| `max_quality_score_drop` | `float` | How many points the overall score may fall below the baseline's, 0--100 |
| `max_dimension_score_drops` | `dict[str, float]` | The same per ISO 25012 dimension |
| `max_null_percentage_increase` | `dict[str, float] \| float` | How many points a column's null percentage may rise above the baseline's, 0--100. `"*"` covers every other column both reports profiled |
| `max_null_count_increase` | `dict[str, int] \| int` | How many nulls a column may gain over the baseline's, decided on the exact `null_count` of both sides (0.14.1+). Same shape as `max_null_percentage_increase` |
| `forbid_value_changes` | `list[str]` | Columns whose canonical values must match the baseline |
| `forbid_new_values` | `list[str]` | Columns that must not hold non-null values absent from the baseline's complete full-scan `value_counts` map; disappearing values pass |
| `forbid_date_format_changes` | `list[str]` | Fail when one value has a date format the baseline does not hold. Slash dates may take either order while the baseline proves none. Names its columns; there is no `"*"` form (0.17+) |
| `forbid_date_regression` | `list[str]` | Date columns whose newest date (`max_datetime`) must not move earlier than the baseline's (0.15.1) |
| `max_date_lag_increase` | `dict[str, int]` | How many calendar days a date column's lag (`reference_date - max_datetime`) may exceed the baseline's carried lag; no `"*"` form |
| `max_unchanged_days` | `int` | How many calendar days the whole content may stay the same, counted from when the baseline first saw it. Needs no date column |
| `max_distinct_drop` | `dict[str, float] \| float` | How far a column's distinct count may fall, in percent (0--100) of the baseline's count; fails only when its distinct share of non-null values fell as far (0.14+). Same shape as `max_null_percentage_increase` |
| `max_mean_change` | `dict[str, float]` | How far a numeric column's mean may move, up or down, in percent (0 or more) of the baseline's mean: `{"amount": 10}`. Names its columns; there is no `"*"` form (0.17+) |
| `max_row_count_drop` | `float` | How far the row count may fall, in percent (0--100) of the baseline's `rows_processed` (0.14+) |
| `max_row_count_growth` | `float` | How far the row count may grow, in percent of the baseline's, 0 or more (0.14+) |
| `require_columns` | `list[str]` | Columns this report must have; needs no baseline |
| `exact_columns` | `list[str]` | Exact set of columns this report's source must have (order ignored); fails on missing or extra columns; needs no baseline |
| `forbid_removed_columns` | `bool` | Every column the baseline profiled must still be profiled |
| `forbid_added_columns` | `bool` | No column the baseline did not profile: a closed schema |
| `forbid_findings` | `list[str]` | `findings()` codes the report must not hold, such as `"locale_numbers"`; needs no baseline (0.14+) |
| `groups` | `dict[str, Any]` | Rules applied to each group of a report profiled with `group_by`: `{"max_date_age": {"date": 3}, "overrides": [{"group": "west", "max_date_age": {"date": 21}}], "exclude": ["2019"], "require": ["EMEA"], "forbid_removed": True}`. See [Rules per group](#rules-per-group) |
| `timeliness_clock` | `str` | `"fixed"` (default) or `"rolling"`: how the timeliness reference dates of the baseline and this report may differ (0.14+) |

Thresholds are percentages on the same 0--100 scale the report reports, not
0--1 ratios. A score, its bounds, a null percentage and the threshold are
compared at the 2-decimal precision the check shows them at, so a score shown
as `66.67` meets a floor of `66.67`, and a saved report reaches the verdict the
live one did (0.13+). The price is that a zero null-percentage limit is a
rounded endpoint: one null in 20,001 rows shows as `0.0` and passes it. For a
no-null rule on a key or required column, use `max_null_count={"column": 0}`,
which compares the exact count and needs no rounding. Like `max_duplicate_rows`,
it fails a truncated or sampled scan that already counted more nulls than
allowed, and otherwise leaves a full-source rule unevaluated on such a scan.

`unique_columns=["order_id"]` (0.14+) checks a business key directly.
`max_duplicate_rows=0` counts whole rows, so it passes a reused key whenever
another column differs. When a loader adds columns such as a load timestamp or
a random row ID to every row, those columns also hide a table loaded twice;
name them in `row_ignore_columns` (0.17+) so `duplicate_rows`, the
`duplicate_rows` finding, `max_duplicate_rows` and `max_unchanged_days` leave
them out (see [Leaving loader columns out of whole-row measures](#leaving-loader-columns-out-of-whole-row-measures)). Each named
column gets a `unique_column` check that observes its non-null values minus
its distinct values against an allowance of zero, read from the exact
distinct count. Nulls never repeat; pair it with
`max_null_count={"order_id": 0}` for a key that must also be present. A repeat the scan witnessed fails
whatever the scan missed, and none passes under `"full_source"` only when
every row was read. A distinct count that is an estimate, past one million
distinct values or sooner under memory pressure, settles neither direction
(`approximate_count`). For a column with more than one million distinct values
in Python, profile with `unique_count_exact_limits={"order_id": 2_000_000}`
before calling `check()`; `python -m dataprof.check` sets this automatically up
to 10,000,000 distinct values per named single column.
`unique_columns` is a gate requirement, while `identifier_columns=` is a
profiling option that picks the key the uniqueness score and the
`key_duplicates` finding read. Neither implies the other: a pipeline that
wants both scores and gates its key names it in both.

For a key spanning several columns, request the group while profiling and
check it on the resulting report.

```python
import dataprof as dp

key = ["country", "year"]
report = dp.profile_file("annual_totals.csv", unique_keys=[key])
result = report.check(unique_columns=["id", key])
print(result.verdict)
```

Each group gets a `unique_key` check from the report's `composite_keys` block.
An explicit one-column group such as `["id"]` uses the same tuple tracker.
A group skips all-null tuples and counts tuples with at least one non-null
value. A repeat fails even on a partial scan or when the tracker exceeded
its distinct limit. The check puts repeated rows in `observed` and the
distinct repeat count and up to five sample tuples in `key.repeats`, or
`samples_withheld` when a column of the group looks sensitive. These
counts are lower bounds on a partial scan or after the limit is exceeded.
Passing requires an exact count, and under `scope="full_source"` a complete
scan, as for a single column.
A report that did not count the group leaves it unevaluated. If the count
exceeded its limit without witnessing a repeat, profile again with a higher
`unique_keys_exact_limit`.

With `date_forms="two_digit_years"`, the Python `%y` pivot maps `00` through
`68` to 2000 through 2068 and `69` through `99` to 1969 through 1999.
For example, `01/01/68` means January 1, 2068 and `01/01/69` means January 1,
1969. Slash dates follow the column order (`1/15/24`, `15/1/24`).
Dashed and dotted dates require two digits each for day and month, day first
(`15-01-24`, `15.01.24`). These numeric dates can include a time after a
space, such as `15/01/24 10:30`. English, Italian, German and French month
names work with a day (`15-Jan-24`, `Jan 15, 24`, `15 gennaio 24`).
Use four digits for a leading year or a year without a day.

A year and month without a day denotes the **first day of the month**.
For example, on September 4, `2026-09` is three days old. This also applies
to `2026/09`, `09/2026`, `09-2026` and month names such as `Sep 2026` and
`Sep-2026`. Numeric months require two digits. Gaps count calendar days
between the first days of successive months.

`max_date_age` reads the column's `max_datetime` against the reference date
the report's timeliness clock recorded: the `reference_date=` of the profiling
call, or the run's date when none was given. The age is counted in calendar
days, a date after the reference date is fresh, and a saved report decides as
the run did. A newest date read on part of a source can only be overtaken by
a newer one, so under `"full_source"` a fresh date passes on any scan of a
column whose source declared a date type (an Arrow date or timestamp, a pandas
`datetime64`, a database date or timestamp). A date column typed from text
(CSV, JSON, strings in memory) passes only on a scan of every row: on a capped
or sampled read it is `evidence_incomplete`, since the rows not read may hold
values that type the column as text. A stale date fails only when every row
was read and the column's date statistics saw every value. Slash dates
(`01/10/2026`) are read in a day and month order decided from the column's
values, so a fresh one is also `evidence_incomplete` while values the
statistics left out could still change that order. The date statistics cover
every value read (`metric_semantics["date_statistics"]`), so a stale date on a complete scan
fails at any size. A report saved before that record computed them from the
retained sample, and on a file larger than the sample a stale date there is
`evidence_incomplete` (`quality_sampled`). A column not typed as a date, or with no dates, is
`not_assessed`; the clock is recorded with the quality assessment, so a run
without quality is `quality_unavailable`.

`max_date_gap` reads the column's `largest_gap`: the longest stretch between
two consecutive distinct days among every value read, in calendar days, with
the days on either side (`1` on a contiguous daily column, `0` on one holding a
single day). A datetime counts on its UTC day. The rows that were not read can
fill a gap or open a longer one at either edge of the range, so under
`"full_source"` the rule decides only on a complete scan whose date statistics
saw every value, and is `evidence_incomplete` otherwise, whichever way the
dates read point. A column not typed as a date, with no dates, profiled before
0.14, or whose dates span more than 10,000 distinct years (where the profiler
stops tracking days) is `not_assessed`. The rule needs no quality assessment.

To count violations, name the bounds when profiling. Each pair holds an
inclusive minimum and maximum. Either can be `None`, but at least one must
be set. The command derives these pairs from its flags and policy, including
rules for each group.

```python
report = dp.profile(b"amount\n5\n-3\n-9\n7\n", format="csv",
                    value_bounds={"amount": (0, None)})
failure = report.check(min_value={"amount": 0}).violations[0]
assert failure.observed == -9
assert failure.violation_count == report["amount"].value_bounds["below_min"] == 2
```

A failed check reports a count only for the same threshold on the same side.
On a partial scan the message limits the count to the rows scanned.
Columns without numeric statistics and columns whose values were withheld
have no violation counts. Withholding value counts does not hide numeric
minima and maxima. A check can still report an extreme as `observed`.

`min_value` and `max_value` bound a numeric column's reported minimum and
maximum. Bounds are inclusive: a column whose minimum equals `min_value`
passes. A value witnessed outside the bound fails under either scope and on any
evidence, because unread rows cannot retract a value already read and excluded
invalid values cannot make a witnessed violation pass. A value within the bound
passes on a complete scan or under `"observed"` scope only when `invalid_count`
is `0`. If non-null values failed to parse as numbers and were excluded from
the numeric statistics (for example, a locale-formatted `47.385.107` or
`-999,99` in a numeric column), or the report did not record `invalid_count`,
the check is `not_assessed` under either scope and names the excluded count.
Otherwise it is `evidence_incomplete` under `"full_source"` when the scan left
rows out (sampling, truncation, or skipped records). Integer and decimal
columns that carry exact order statistics (`stats.exact`) compare their exact
string against the bound without rounding through `f64`, so `9007199254740993`
fails `max_value={"id": 9007199254740992}`. Float columns compare at the 4
decimals the report shows, so a live report and one loaded from JSON agree (for
example, `-0.00001` shows as `0.0` and passes `min_value={"x": 0}`).
Non-numeric columns (text, date, boolean, nested) and columns with no numeric
statistics (all null, zero rows, statistics skipped) are `not_assessed`; dates
are out of scope here (`max_date_age` and `max_date_gap` cover date columns).
The bound is compared as its shortest decimal form, the way Python prints the
float, so `0.1` matches a decimal `0.10`. A bound that form does not spell
(`2**53 + 1`, `2**60` or `2.0**60`, a `Decimal` with more digits than a float
keeps), a non-finite bound, or `min_value > max_value` on the same column
raises `ValueError`; so do `min_value` and `max_value` keys of a policy file,
whose decimals are read exactly. Add `max_invalid_count={"x": 0}` to fail
explicitly when unparsed values appear. The rule needs no quality assessment.

`max_invalid_percentage` bounds the percentage (0--100) of a column's non-null
values that did not parse as its type, read from `invalid_count`. A numeric
column with more than 80% numbers is typed `float` and counts its text
placeholders (such as `x`) in `invalid_count`; `max_invalid_percentage={"votes": 0}`
fails it. A column its source declares as text (an Arrow, Parquet or polars
string, a pandas `str`) is typed `string` as soon as one value is not a number,
so the check is `not_assessed` there; use `column_types={"votes": "integer"}`
to require numbers. Null markers such as `N/A` count as nulls, not invalid values, so
bound them with `max_null_count`. When `invalid_count` is `None` (statistics skipped, or a string,
identifier, boolean, or nested column) or the column has no non-null values,
the check is `not_assessed`, never a pass; `0` over non-null values passes. The
percentage and limit are compared at two decimals, and under `"full_source"` a
partial scan is `evidence_incomplete`. The rule needs no quality assessment.
Above 20,000 values a zero percentage lets one through, so for "every value
parsed" use `max_invalid_count={"votes": 0}`, decided on the exact count. More
rows can change a column's type and so its invalid-value count, so under
`"full_source"` a partial scan is `evidence_incomplete` either way. `None` is
`not_assessed` here too.

`column_types` checks each named column's reported type against a declared type
contract, needing no baseline. Valid type names are `"string"`, `"identifier"`,
`"integer"`, `"float"`, `"date"`, `"boolean"`, and `"nested"`; an unknown name
raises `ValueError`. Exact match applies with one exception: a declared
`"string"` also passes for `"identifier"` (the type every
non-nested column named in `identifier_columns` gets, whatever its values, so
declare `"identifier"` or `"string"` for such a column), whereas a declared `"identifier"` requires
`"identifier"` exactly. An absent column is `column_not_profiled`, and an
all-null or zero-row column is `not_assessed` because it establishes no type.
For a type set by a recorded identifier hint, the message names
`identifier_columns`. For an inferred type it names the column's `native_type`
when recorded (for example, `"inferred as float from arrow decimal128(12, 2)"`).
When the check fails on a column with `invalid_count > 0`, the message also
names the count of non-null values that did not parse.
Under `"full_source"`, a column whose source declared a fixed non-text type
(such as Arrow `int64`, `decimal128`, or `timestamp`, or pandas `int64`,
`Int64`, or `datetime64`) decides on any scan, because unread rows cannot
change its type. A column inferred from text (CSV, JSON, Arrow `string`, pandas
`object` or `string`) decides only on a complete scan and is
`evidence_incomplete` on a partial scan, for both match and mismatch. Under
`"observed"`, the rule decides on what was read. The rule needs no quality
assessment.

A policy that cannot be evaluated as written -- a threshold
outside the range, an unknown dimension, no requirement at all -- raises
`ValueError` rather than failing the dataset: a misconfigured gate is not a
bad extract. A threshold must be a real number: text is refused even when it
spells one (`"90"`), and so is a number too large for a float. Numpy scalars,
`Decimal` and `Fraction` are accepted.

The gate is evaluated in Rust, the same code a Rust caller uses. It reads a
profiled report or one loaded from the JSON `save()` and `to_json()` write. A
report loaded from a flat `to_dict()` summary raises `ValueError`: the summary
does not record the provenance the gate decides on.

**The verdict has three values, not two.**

| `result.verdict` | Meaning |
|---|---|
| `"fail"` | At least one requirement was conclusively violated |
| `"inconclusive"` | Nothing was violated, and something could not be checked |
| `"pass"` | Every applicable requirement was evaluated and met |

`result.passed` is True only for `"pass"`, so an unanswerable gate never reads
as a green one. `"fail"` wins over `"inconclusive"`: a witnessed violation is a
decision.

**Which build decided (0.14+).** `result.generator` is the build that wrote
the report evaluated, the one whose metrics the verdict reads, and
`result.source_identity` the caller's version of its source; each is `None`
when the report did not record it, and `to_dict()` writes both keys either
way. With a baseline, `result.baseline["reports"]` carries the same for both
reports, and `same_build` as in `compare()`. A stored `verdict.json` then
says which build passed which version without the report beside it.

A requirement goes unevaluated -- and lands in `result.unevaluated` -- when:

- the report carries no quality assessment (`reason: quality_unavailable`,
  carrying the report's own `quality_status`, so "you did not ask for this" is
  distinguishable from "this broke");
- the dimension or column had nothing to measure (`reason: not_assessed`);
- the report holds no profile for a named column (`reason:
  column_not_profiled`) -- it was projected away or it is not in the source,
  and a report does not record which, so it is not decided either way;
- the evidence does not reach as far as the requirement does (`reason:
  evidence_incomplete`).

`require_metrics` is how a caller turns the first of those into a failure,
which is usually what a pipeline wants when quality is supposed to be
configured on.

**Scope and evidence.** `scope="full_source"` states the requirements about the
entire source. A ratio or an average computed over a truncated scan, a sampled
scan, or a bounded quality sample bounds nothing about the rows that were not
read, so such a requirement is left unevaluated rather than passed. The
exception is a witnessed count: rows already seen as duplicates do not stop
being duplicates when more rows are read, so an exact duplicate count above the
allowance fails conclusively even on a partial scan -- while a count at or
below it is still not a pass, and an estimated count settles neither direction.

`scope="observed"` limits the requirements to the analyzed population.
Missing or unassessed metrics can still leave requirements unevaluated.
An estimated count leaves a count check unevaluated under either scope.

Each check records its own `evidence`, which can be weaker than the scan's:
`report.quality_sampled_dimensions` names the components computed from a
retained sample, and a fully read file can still have them. Provenance is
resolved per component, so a completeness score from exact column counters is
decided on its value, and the overall score only counts as sampled when a
sampled component actually reaches it (a dimension the score weights exclude
cannot move the aggregate).

**Sampled scores on a fully read source (0.12+).** Completeness, consistency,
precision, accuracy range/sign rules, timeliness (outside the wide-table
start/end pair cap fallback), and exact uniqueness counts cover every scanned
row on every route; the outlier component of accuracy and pattern-based
validity are still computed over a uniform sample of up to 10,000 values per
column, so they are estimates once an outlier-eligible numeric column or a
patterned column holds more than 10,000 non-null values. The threshold is per
column, not per source: 40,000 rows whose numeric column has 200 non-null values
stay exact. Dicts and lists of records use the same sample as files, CSV bytes
and Arrow tables. The profiler samples present values before parsing numbers,
so invalid values can take a place in the sample. Each column weighs as many values
as it holds in the source, not as many as its sample kept, so a sampled score
lies within its own interval (`metric_semantics.sampled_score_estimator`). The
report bounds them: `report.quality_score_bounds` gives an interval per sampled
dimension and for the overall score that hold, all at once, with probability
`confidence_level` (0.999). Validity fixes each column's detected pattern from
the sample, while accuracy covers the outlier fences a full scan draws from the
source's quartiles. Exact dimensions carry no interval (`None` in
`dimension_scores`) while contributing their point scores to `overall_score`,
and when no assessed dimension is sampled `quality_score_bounds` is `None`. When
the scan read the whole source and the only gap is the
quality sample, a `min_quality_score` or `min_dimension_scores` requirement is
decided on that interval: it passes when the whole interval meets the minimum,
fails when none of it does, and stays `evidence_incomplete` only when the
minimum falls inside it. The check records the interval it used as `bounds`
next to `evidence`, which still says `quality_sampled`. On a clean column of
10,000 sampled values the interval is about 0.15 points wide; at 5% failures,
about 2 points.

A `max_quality_score_drop` or `max_dimension_score_drops` rule reads the
same intervals (0.14+): a sampled score on either side of a fully read
comparison stands for its interval, an exact one for its value, and the drop
is decided when every change the two allow lies on one side of the allowance.
The check records the report's interval as `bounds` and the baseline's as
`baseline["bounds"]`. Two sampled runs of the same file still leave an
allowance of 0 inconclusive, because their intervals overlap; a few points of
allowance settle it. Each side's intervals hold with its `confidence_level`,
so a decision over two sampled sides holds with at least the sum of the two
minus one (0.998). A score whose coverage is unrecorded keeps its gap, and its
stored bounds are not read, as the minimum score rules do not read them.

Past a million distinct values the key count and the duplicate-row count are
estimates rather than samples. They are bounded with certainty instead of at
0.999: when an exact count is dropped, the distinct values it held are a floor
the true count cannot go under. Uniqueness then gets an interval from those
floors, wide on a source far past a million rows (the floor is a million of
its rows), and the overall score is bounded again. A `max_duplicate_rows`
requirement under either scope stays unevaluated with reason
`approximate_count` when the count is estimated. The check's `evidence`
describes the coverage of the scan.

To let `max_duplicate_rows` decide on a larger source, raise the exact limit
when profiling: `profile(path, duplicate_rows_exact_limit=30_000_000)`, or
`--duplicate-rows-exact-limit 30000000` on `python -m dataprof.check`. The
limit is a row count, so the verdict does not depend on the machine: the row
tracker keeps its exact set up to the limit even past `memory_limit_mb`, at 10
to 20 bytes per distinct row (about 400 MB for 27 million rows). The report
records the limit as `quality.uniqueness["duplicate_rows_exact_limit"]`. An
unevaluated check reports how many rows it checked. Use at least that many
for an exact count over those rows.
The exact count compares 64-bit fingerprints of the rows, so two different
rows read as one duplicate with probability about `n^2 / 2^65` over `n`
distinct rows: 3e-8 at one million, 2e-5 at 27 million.

Set `unique_count_exact_limits={"order_id": 2_000_000}` when profiling to
let `unique_columns=["order_id"]` decide after the usual streaming distinct
count becomes approximate. `python -m dataprof.check` raises the limit
automatically to 10,000,000 distinct values for each single column named in
`unique_columns` (from `--unique-column` or a policy file). It covers the whole
table only: with `--group-by`, each group still counts exactly up to 10,000.
An explicit `--unique-count-exact-limit order_id=N` always wins for that
column, even when `N` is smaller, and applies inside groups too. Each named column keeps an in-memory set of
XXH3-128 fingerprints outside `memory_limit_mb`, using about 19 to 39 bytes
per distinct non-null value before temporary growth costs. At the 10,000,000
automatic limit, one fully distinct column holds about 272 MiB in its final
table and peaks at about 408 MiB during the final resize (about 440 MiB total
process peak RSS for a single-column file). Once a column
exceeds its limit, the report estimates its distinct count and the gate
returns `approximate_count`. Each explicit limit must be positive and name a
profiled column. On a complete scan, a passing uniqueness check proves there
are no repeats. A failing check can count a collision as a repeat.

The report records the requested map in
`analysis_settings["unique_count_exact_limits"]`. `compare()` shows differences
in the map under `configuration`. `max_distinct_drop` compares exact counts
across limits and returns `approximate_count` when either count is estimated.

Set `unique_keys=[["country", "year"]]` to count repeated keys over several
columns. Each group is counted over every row read, and the report holds one
entry per group in `report.composite_keys`: the columns, rows counted, rows
skipped because every key cell was null, distinct keys, repeated rows, distinct
repeated keys, `is_exact`, and up to five repeated keys as samples. If a column
of the group matches a sensitive pattern (contact, financial, US SSN, or codice
fiscale), no sample is listed and `samples_withheld` names the column and the
pattern; the counts stay. A row whose
key is null in every column is skipped; a partly null key counts, so
`("IT", None)` twice is a repeat. Each group keeps up to
`unique_keys_exact_limit` distinct keys (one million by default) as XXH3-128
hashes outside `memory_limit_mb`, about 90 MiB at one million keys; past it the
counts become lower bounds and `is_exact` is `False`.

Key cells are compared by value, not by spelling: `1.5` and `1.50`, or `1`
and `1.0`, are one key value, and a CSV cell matches the same value read from
a typed Parquet or Arrow column. A column's own `unique_count` compares the
cells as written, so a one-column group such as `unique_keys=[["amount"]]` can
count fewer distinct keys than `report["amount"].unique_count` when the column
spells one value in two ways. A zero-padded code such as `007` stays distinct
from `7`. An ambiguous slash date such as `01/02/2024` reads in the order the
column's other values settle, day first when they settle none or both. When two
columns of a group settle on opposite orders and both hold ambiguous dates, the
entry has `slash_order_conflict: True` and a gate on it is `slash_order_conflict`,
not evaluated. A group with ambiguous dates can keep up to twice as many
hashes. `compare()` shows
changed groups under `configuration`. Use `check(unique_columns=[group])` to
gate a group stored in the block.

Set `value_counts=["status"]` (default cap 64) or
`value_counts={"country": 300}` (cap 1 to 1,024) to record exact canonical
non-null value counts on each named column as `report["status"].value_counts`:
`{"state": "complete", "limit": 64, "values": [{"value": "active", "count": 812}, ...]}`
ordered by count descending then value, `{"state": "exceeded", "limit": 64}`
once more than `limit` distinct canonical values are seen (dropping all held
values), or `{"state": "withheld", "limit": 64, "reason": "Email"}` when the
rows or the distinct values match a sensitive pattern (contact, financial, US
SSN, or codice fiscale), regardless of whether the `patterns` pack ran.
When the table withholds a column's values, its groups also withhold them.
If either `value_counts` or `group_by` withholds a column, repeated keys
that include it keep their counts but omit samples. Values stay
out of `to_llm_context()`, `to_html()`, `repr()`, and `findings()`, which
show only the state and count. Cells use the same canonical encoding as
`unique_keys` (`1`, `1.0`, and `1e0` collapse to `"1"`; `"01"` stays
separate; booleans normalize to `"true"`/`"false"`; text preserves case and
surrounding spaces), so the number of listed values can be fewer than
`unique_count`, which compares cells as written. Slash dates are listed as ISO
dates, with `slash_date_order` naming the order they were read in; an allowed
slash date is read in that same order. Use
`check(allowed_values={"status": ["active", "closed"]})` or
`check(baseline=previous, forbid_new_values=["supplier"])` to gate on them;
allowed values pass through the same encoding (`1`, `1.0`, and `"1"` are
equivalent). Under `python -m dataprof.check`, pass
`--allowed-values COLUMN=V1,V2,...`, `--forbid-new-values COLUMN`, and
optionally `--value-counts-limit COLUMN=LIMIT`.

Set `group_by="region"` (default cap 64) and optionally `group_limit=300` (cap
1 to 1,024) to attach one group profile per canonical value of that column as
`report.groups`:
`{"columns": ["region"], "state": "complete", "limit": 64, "items": [{"key": ["EMEA"], "rows": 4120, "column_profiles": [...]}, {"key": [None], "rows": 12, "column_profiles": [...]}]}`.
Rows with a null in the grouping column (native null, null token, custom
`null_values`, or missing field) form one group with key `[None]` and count
towards `group_limit`. Keys use the same canonical encoding and slash-date
resolution as `value_counts`, and items are ordered by key (non-null keys in
lexicographic order, `None` last) so row order does not change the report.
Each group holds its row count and column profiles only (no quality score,
duplicate rows, composite keys, or row fingerprint), typed from its own rows,
with exact distinct counts up to 10,000 before switching to the estimate
(`unique_count_exact_limits` still overrides it). The whole-table report stays
unchanged. Once more than `group_limit` distinct groups are seen, all group
states are dropped and `state` becomes `"exceeded"` with `items` absent; if
the grouping column matches a sensitive pattern (contact, financial, US SSN,
or codice fiscale), `state` becomes `"withheld"` with `reason` naming the
pattern and `items` absent, regardless of whether the `patterns` pack ran.
Group keys never appear in `to_llm_context()`, `to_html()`, `repr()`, or
`findings()`, which show only the state and group count. `max_rows`, stop
conditions, and sampling apply to the whole source, so group row counts add up
to `report.rows`. A missing group means the group was absent only on a full
scan with `state == "complete"`; under a partial scan (`source_exhausted` is
`False` or `sampling_applied` is `True`), skipped records (`error_count` above
0), `state == "exceeded"`, or
`state == "withheld"`, a missing group is not observed rather than shown to
have zero rows.

Memory grows with groups times columns: a column with 10,000 or more distinct
values in every group takes about 0.7 MB per group, so 64 groups of 8 such
columns add about 370 MB. On a wide table, pass `columns=` or lower
`group_limit`.

When comparing a group with a separate profile of its rows, use the same
distinct limit. A separate profile may list values that the full table
withheld. In a pandas `object` column that mixes lists or dicts with text,
the whole column becomes text before grouping, so a group holding only
lists is `string` where its slice is `nested`.

#### Rules per group

`groups=` applies `check()` rules to each group, so a file that looks healthy as
a whole fails when one region stops moving:

```python
report = dp.profile("daily.csv", group_by="region")
result = report.check(
    baseline=previous,                    # also profiled with group_by="region"
    groups={
        "max_date_age": {"date": 3},      # an existing rule, one check per group
        "max_row_count_drop": 20,
        "require": ["EMEA", "APAC"],      # these groups must have rows
        "forbid_removed": True,           # so must every group of the baseline
    },
)
for check in result.violations:
    print(check.code, check.group, check.column, check.message)
```

- **Rules.** `min_rows`, `max_null_percentage`, `max_null_count`,
  `max_invalid_percentage`, `max_invalid_count`, `unique_columns` (single
  columns), `max_date_age`, `max_date_gap`, `min_value`, `max_value`,
  `column_types`, `allowed_values`, and against a baseline
  `max_null_percentage_increase`, `max_null_count_increase`,
  `max_distinct_drop`, `max_mean_change`, `max_row_count_drop`,
  `max_row_count_growth`, `forbid_value_changes`, `forbid_new_values` and
  `forbid_date_regression`.
  Each takes the value it takes outside `groups` and decides as if the group
  were a file of its own. A rule about the whole table, such as a score, a
  finding or the column set, is refused.
- **Keys.** `check.group` is the group's key, `("EMEA",)`, and `None` on a check
  about the table. `require` keys are read as the cells are, so `1.0` names the
  group `1`, and `None` names the group of rows with a null key. A key the null
  vocabulary covers, such as `"NA"` for Namibia, has no group of its own, and
  `require` says so. Profile with
  `null_values={"country": dp.NullValues.replace([""])}` to keep it as text. A
  plain list adds to the default tokens.
- **Overrides.** `overrides` gives named groups their own limits, merged per
  rule and per column on top of the shared rules:

  ```python
  result = report.check(
      groups={
          "max_date_age": {"date": 7, "seen": 3},
          "overrides": [{"group": "west", "max_date_age": {"date": 21}}],
      }
  )
  ```

  Here `"west"` gets 21 days for `date` and keeps 3 days for `seen`. In a
  wildcard map (`"*"`), naming a column replaces that column's limit and `"*"`
  replaces `"*"`; a single-value rule is replaced; an override may also add a
  rule the shared rules do not state. Removing a shared rule for one group is
  not supported here (use `exclude` to skip all rules for a group). An override
  key with no matching group fails (`override_group`), with the same null-token
  hint as `require`. On a partial scan it is `evidence_incomplete` under
  `scope="full_source"` and fails under `scope="observed"`.
- **Exclusions.** `exclude` leaves named groups out of the per-group rules and
  `forbid_removed`, for example older years where a column was never filled or
  a retired region:

  ```python
  result = report.check(
      groups={
          "max_null_percentage": {"id": 50},
          "exclude": ["2019", None],
      }
  )
  ```

  Omit `exclude` when there are no exclusions. An empty list is refused.
  Each excluded group stays visible as one `exclude_group` check with status
  `not_applicable` (never `passed`), whether it has rows or not. The check is
  `not_evaluated` when the report lists no groups, or when a partial scan leaves
  the day and month order of a date key open. `require` still holds for an excluded group. The same key cannot appear in both
  `exclude` and `overrides`, nor twice in `overrides` (`1`, `1.0` and `"1"` are
  one key). Two overrides, or an override and an exclusion, that only turn out
  to name one group when the report is read (such as an ambiguous slash date and
  its ISO form) leave that group `not_evaluated` (`group_key_conflict`) rather
  than picking by list order.
- **Slash dates in names.** A name such as `01/02/2026` is read in the day and
  month order of the report it is matched with: the new data for `require` and
  the per-group rules, the baseline for `forbid_removed`. With a rule about
  change, a report with no slash dates in the grouping column takes the order of
  the other report. Names in `require` that turn out to be one group give one check.
- **Groups that were not seen.** The `groups_listed` check says whether the
  report lists every group in scope. Its count includes excluded groups.
  Under `scope="full_source"`, a partial scan leaves it, and any missing
  required group, `evidence_incomplete`. Groups that were not requested, exceeded
  `group_limit` or were withheld are `groups_unavailable`. Neither reads as a
  group with no rows.
- **Against a baseline.** Groups pair by key. The change rules of a group that
  is new are `not_applicable`; `forbid_new_values` on the grouping column, outside
  `groups`, catches a new one. A baseline without the same groups is
  `not_in_baseline`.

`python -m dataprof.check` takes the rules from the policy file's `groups` object
and the column from `--group-by COLUMN` (`--group-limit N` raises the cap):

```console
python -m dataprof.check daily.csv --policy policy.json --group-by region
```

`min_rows` reads the report's `execution.rows_processed`. Rows already read do
not go away when more are read, so a scan that read at least `min_rows` rows
passes even when it stopped early or sampled. One that read fewer fails when it
covered the whole source, or under `scope="observed"`; under `"full_source"` a
scan that stopped early leaves it `evidence_incomplete`, since the rows it did
not read may make up the difference.

A duplicate-row scan over a sample, on engines without a row tracker, has no
bound, and a requirement that reads it stays unevaluated. Start/end date ordering is
compared only between columns whose samples hold the same rows, so a pair
where either date column has nulls is not compared. When no pair is compared,
the `temporal_order_violations` finding reads `not_assessed`.
`scope="observed"` is unchanged and decides on the sampled score itself.

A report loaded from a document written before dataprof recorded this says
nothing about how its numbers were obtained. Unknown coverage is a third answer
rather than "nothing was sampled", so `quality_sampled_dimensions` is `None`
and a full-source check reports `coverage_unrecorded`. Both language layers
answer the same way for such a report. The same holds for the overall score
of a report written by a later release that sampled a dimension this release
does not know: that dimension's weight is in the stored score, so
`min_quality_score` and `compare()` both read it as `coverage_unrecorded`,
while each known dimension keeps its own coverage. A component the report
computed but lists neither as exact nor as sampled has no recorded coverage
either: `check()`, `compare()` and `findings()` read it, and any score that
weighs it, as `coverage_unrecorded`. No release writes such a report. A
flat `to_dict()` summary records the exact list from 0.14 on, and
`compare()`, a summary baseline and `findings()` apply the same rule to it; a
summary written before 0.14 has no exact list, so it keeps reading a
component that is not sampled as exact.

**Rules about change (0.13+).** With `baseline=`, a gate also judges how far
this report moved from a saved one, read through the same delta `compare()`
returns, at the serialized precision on both sides:

```python
baseline = dp.ProfileReport.load("baseline.json")
result = dp.profile("daily_drop.csv").check(
    baseline=baseline,
    max_quality_score_drop=2,
    max_null_percentage_increase={"customer_id": 0, "*": 5},
)
```

The allowance is compared at the same 2-decimal precision as the change, so
the decision matches the numbers the result shows. A change is decided only
when both reports measured the same thing the same way. Otherwise the rule is
unevaluated, with one of these reasons:

- `not_in_baseline`: the baseline did not assess the score, did not profile
  the column, or read no values for it, or, for the row count rules, read no
  rows or is a summary that does not record `rows_processed`;
- `approximate_count`, for `max_distinct_drop`, when either side's distinct
  count is an estimate (past a million distinct values the count spills into
  a sketch) or a document does not record whether it is exact;
- `zero_baseline`, for `max_mean_change`, when the baseline's mean is 0 and
  this report's is not, so the change has no size in percent;
- `schema_changed`, for a score, when the two reports profiled different
  columns. A score has the column set as its subject, so a
  column that appeared or vanished changes what is measured. A column's own
  rule is not affected and still decides the verdict, and a new column gets a
  rule only when the policy names it: `"*"` covers the columns both reports
  have. When they share none, a `"*"` rule leaves one `not_evaluated` check with
  no column (0.15+). The row count rules are decided on any column set (0.15+), since
  rows are counted the same way whatever the columns are;
- `dimensions_changed`, for the overall score, when a dimension was assessed
  on one side only, since the overall score averages the assessed ones;
- `definition_not_comparable`, with the `metric_semantics` key the rule
  depends on (`null_tokens` for every rule but the row count ones,
  `pattern_match_count` also for
  validity and the overall score, `range_rule_count` also for accuracy and the
  overall score, `key_uniqueness_units` also for uniqueness and the overall
  score, `key_column_source` also for uniqueness and the overall score,
  `accuracy_comparison` also for accuracy and the overall score,
  `json_number_reading` also for consistency, precision, uniqueness, accuracy,
  the overall score, the distinct count and the mean, `sampled_score_estimator` also for
  consistency, accuracy, timeliness, validity, precision and the overall
  score, `date_forms` also for consistency, timeliness and the overall score), when
  the two reports do not both record it identically. A
  baseline saved before 0.13 records neither. The last three are compared
  only on runs they can move: `json_number_reading` when either source may
  hold a JSON number (JSON, JSONL, a database, or a format not recorded),
  `sampled_score_estimator` when either score was computed over a sample of
  the values the scan read, and `date_forms` when either side has a
  date column or a text column with a value at least as long as the
  shortest changed form. The lengths for steps ending at
  `spaced_iso_datetimes`, `minute_datetimes`, `single_digit_dates`,
  `month_name_dates`, `year_month_dates` and `two_digit_years` are 20, 12, 8, 10, 7 and 6 characters
  respectively. The gate
  uses the shortest length across the steps between the reports. The
  minutes, month-name, year-month and two-digit year steps also reach numeric and boolean columns
  that hold text or date-shaped values. Other reachable columns include those named by
  `temporal_columns` or `temporal_pairs`, or a column whose type or lengths
  were not recorded. A scan that stopped early
  reaches none of them by itself;
- `setting_changed` or `setting_unrecorded`, with the setting, when a setting
  that moves the score on unchanged data differs or is not recorded on a side:
  the score weights for the overall score, `identifier_columns` (in the order
  given, since the first one present is the uniqueness key) for every score
  but completeness, `positive_columns` for accuracy, `temporal_columns` and
  `temporal_pairs` for timeliness, and `pattern_locale` for validity. The
  overall score reads them all. From 0.14 a report records the pairs
  themselves (see `analysis_settings`), compared as pairs with their direction;
  a report saved before records only the columns the pairs named, so against
  one a non-empty `temporal_pairs` reads as `setting_unrecorded`, and so does
  the locale on a report saved before 0.13, which did not record it. Timeliness, and the overall score when both
  sides assessed timeliness, also read `timeliness_clock` (0.14+), as the
  next paragraph describes. Uniqueness, and the overall score when
  uniqueness has weight in it on both sides, also read `row_ignore_columns`
  (0.17+). When both reports record their `metric_packs`
  (0.14+) and only one ran the `patterns` pack, the validity score, and the
  overall score when validity is assessed on one side only, read
  `setting_changed` on `metric_packs` rather than `not_assessed`,
  `not_in_baseline` or `dimensions_changed`;
- `evidence_incomplete`, under `scope="full_source"`, when either side does
  not cover its whole source. The row count rules are decided more often, as
  the next paragraph describes.

**A row count that falls or grows (0.14+).** `max_row_count_drop=10` fails
when the row count fell by more than 10% of the baseline's `rows_processed`,
as a truncated extract that lost one year or one page and kept its header and
its null shares, which every other rule passes. `max_row_count_growth=10`
fails when it grew by more than 10%, as a join that matched twice or a file
published twice. Growth has no upper end, so `150` allows a source to more
than double. Both rules compare the exact row counts using the limit's
shortest round-tripping decimal representation. A change exactly at the
limit passes. `observed` and the baseline's `observed` are the two row counts.
`change` shows their relative change in percent, rounded to two decimals
(`-15.68` for 6,963 rows to 5,871). A change that rounds to zero can still fail.
A scan that stopped early (`max_rows`, sampling, skipped records)
read a lower bound of its source's rows, so under `scope="full_source"` it
still settles the outcome that its unread rows could not reverse, as
`min_rows` does:

| | `max_row_count_drop` | `max_row_count_growth` |
|---|---|---|
| this report's scan incomplete | a pass is decided, a failure is `evidence_incomplete` | a failure is decided, a pass is `evidence_incomplete` |
| the baseline's scan incomplete | a failure is decided, a pass is `evidence_incomplete` | a pass is decided, a failure is `evidence_incomplete` |
| both incomplete | `evidence_incomplete` | `evidence_incomplete` |

The one exception is `max_row_count_drop=100`, which passes whatever the scans
missed, since a count cannot fall by more than all of it.

From 0.15 both rules are decided when the column set changed too, since rows
are counted the same way whatever the columns are. A file wiped to a blank
line fails `max_row_count_drop` instead of leaving the run inconclusive, and
so does a republish that renamed a column and lost rows. `result.baseline`
still names the columns added and removed.

**A null count that rises (0.14.1+).** `max_null_percentage_increase`
compares percentages at two decimals, so from about 30,000 rows one new null
rounds to a change of 0.00 and passes an allowance of 0.
`max_null_count_increase={"customer_id": 0}` compares the exact `null_count`
of both reports instead, so one new null fails at any row count. The allowance
is a whole number of nulls. `observed` and the baseline's `observed` are the
two null counts, and the baseline's `change` is their difference in nulls
(negative when the count fell). A column with no values read has a null count
of 0. A baseline summary that does not record `null_count` and `total_count`
for the column leaves the rule `not_in_baseline`.

**A distinct count that collapses (0.14+).** `max_distinct_drop={"customer_id":
10}` fails when the column's distinct count fell by more than 10% of the
baseline's, as a key that suddenly repeats. Fewer rows alone are not a
collapse: 10 distinct keys over 10 rows against 100 over 100 passes, because
the distinct share of non-null values held. The check fails only when that
share fell by more than the same percentage of the baseline's share too.
Both comparisons use exact distinct and non-null counts and the limit's
shortest round-tripping decimal representation.
`observed` and the baseline's `observed` are the two distinct counts, and the
baseline's `change` shows the count's relative change in percent, rounded to
two decimals (`-90.0` for 100 to 10). A column with no non-null values in this
report is `not_assessed`. More rows over the same distinct values is not a fall in
the count, so this rule does not read it.

**Values that shrink or grow together (0.17+).** `max_mean_change={"occupied":
10}` fails when the column's mean moved, up or down, by more than 10% of the
baseline's. It catches a file whose rows, nulls and distinct values all look
healthy while its numbers were cut, summed twice or changed unit:

```python
before = dp.profile({"day": [1, 2, 3, 4], "occupied": [800, 820, 810, 830]})
after = dp.profile({"day": [1, 2, 3, 4], "occupied": [330, 340, 335, 345]})
result = after.check(baseline=before, max_mean_change={"occupied": 10})
check = result.violations[0]
print(check.observed, check.baseline["observed"], check.baseline["change"])
# 337.5 815.0 -58.59
```

The rule suits a source whose values keep their level, such as a file that is
replaced by a like period or that grows slowly. A long file dilutes a change in
its newest rows, so a slow undercount stays inside the limit. Name the columns whose level means something: the mean of an identifier
or a counter moves on healthy data. For that reason there is no `"*"` form, and
`starter_policy()` does not include the rule.

Both means are compared as the report shows them (4 decimals, at most 12
significant digits), so a saved baseline decides as the live one did. Four
cases have a fixed answer:

- A baseline mean of 0 has no percentage. A mean that is still 0 passes, and
  any other leaves the rule `zero_baseline`. Bound such a column with
  `min_value` and `max_value`.
- A mean near 0, as of a column of gains and losses, is compared as it is, so a
  small move can be a large percentage.
- A mean under about 0.01 keeps only one or two digits in the report, so its
  rounding alone can fail the rule: 0.000149 and 0.000151 are shown as 0.0001
  and 0.0002, a change of 100%. Profile such a column in a smaller unit.
- A mean that left out values that are not finite numbers, such as `n.d.` or
  `inf`, in either report, is `not_assessed`, and the message gives their
  number. Declare text that stands for a missing value in `null_values`.

**The timeliness clock (0.14+).** Timeliness counts dates later than a
reference date and dates older than a maximum age, so the same data scores
differently against another date. `timeliness_clock` declares which
difference between the two recorded clocks still measures the same thing:

- `"fixed"`, the default: both reports must record the same
  `reference_date`, as when every run passes the same `reference_date=`;
- `"rolling"`: two rolling clocks, each read on its own run day, may record
  different dates, and the scores are compared as measured. A daily
  checkpoint that does not pass `reference_date=` wants this one. A fixed
  clock on either side still needs the same date on both.

Under either, the time zone and `max_data_age_years` must match. A
difference the rule does not allow is `setting_changed`, and a clock either
side did not record (a report saved before 0.14) is `setting_unrecorded`,
both on the setting `timeliness_clock`. Without the declaration, two daily
runs that read today's date leave the timeliness and overall drop rules
unevaluated whenever their dates differ:

```python
result = dp.profile("daily_drop.csv").check(
    baseline=baseline,
    max_quality_score_drop=2,
    timeliness_clock="rolling",
)
```

Each such check carries `baseline`, holding the baseline's `observed` value,
its `evidence`, and `change` (this report minus the baseline, in points), and
its `expected` is `{"comparison": "change_at_least", "value": -2.0}` for a
drop or `change_at_most` for an increase. For `max_null_count_increase`,
`change` and `value` are whole numbers of nulls. `max_distinct_drop`,
`max_mean_change` and the row count rules are relative instead: `change` is in
percent of the baseline's value, and `expected` is `{"comparison": "relative_change_at_least", "value":
-10.0}` for a drop, `relative_change_at_most` for growth, or
`relative_change_within` for a mean, which may move either way. The limit in
`expected` keeps its precision. `result.baseline` names both reports
(`a` is the baseline), the `schema` change between them, and the
`timeliness_clock` rule the score rules read. The baseline may be
loaded from a flat `to_dict()` summary; what it did not record reads as
unrecorded.

**Unchanged column values.** Use
`report.check(baseline=baseline, forbid_value_changes=["country_code"])` for
columns whose value counts must stay the same, including nulls. Names are
literal. The rule works with a live baseline, a saved report, or a flat
summary containing the fingerprint and its definition. Equal fingerprints
pass and different fingerprints under the same definition fail. The rule
ignores row order and equivalent decimal scales. It detects accidental
changes. A producer can craft rows to evade it.

As with `max_null_count_increase`, a missing current column is
`column_not_profiled` and a missing baseline column is `not_in_baseline`.
An unavailable fingerprint leaves the check `not_evaluated`, even under
`scope="observed"`. The check names the affected side and describes the
cause when the report records enough information. Incomplete reads, mixed
slash-date order, decimals outside the exact range, nested values, database
binary columns and types without a fingerprint encoding can all leave the
fingerprint absent. Incompatible definitions give `definition_not_comparable`,
naming `column_fingerprint`, or `date_forms` when the two reports read dates
with different grammars, since a value read as a date encodes as one.
The gate is `inconclusive` if no other check fails. On a first run with
`allow_missing_baseline=True`, the rule is `not_applicable`.

**Date formats against a baseline (0.17+).** A reader expecting ISO dates
may break on the first `1/16/2026` even when the underlying day is unchanged.

```python
result = after.check(baseline=before, forbid_date_format_changes=["date"])
```

The rule compares each format in `date_formats` with the baseline. Removing
a format or changing the shares passes. Padding, offsets, time precision
and a space versus `T` are ignored. Adding a time or changing year width
counts. Slash order matters when the values prove it. An ambiguous baseline
allows either order alone. Seeing both orders against it fails.

Two format names hold several spellings, so a change inside them passes:
`month_name` (`15-Jan-26`, `January 15, 2026`) and `year_month` (`2026-01`,
`01/2026`). The day and month order of dashed and dotted dates is not compared.

`observed` counts dates in new formats. On failure, `unexpected_values.samples`
lists format names and counts. Promote a new baseline if the old one lacks
`date_formats` (`not_in_baseline`). A baseline with no dates also gives
`not_in_baseline`. A native date on either side, an all-null current column or
a current column no longer typed `date` gives `not_assessed`. Native dates are
looked for first, so they give `not_assessed` whatever the other side holds. Pair with
`column_types` to catch a type change. The baseline column may be text: the
formats of the dates it holds are the ones compared. Different `date_forms` definitions
give `definition_not_comparable`. Under `full_source`, unread baseline rows
can prevent a failure and unread current rows can prevent a pass
(`evidence_incomplete`). Unread baseline rows also prevent a pass that rests
on the baseline never proving a slash order. A new format seen against a complete baseline
still fails. This rule applies to the table only.

**No date regression against a baseline.** Use
`report.check(baseline=baseline, forbid_date_regression=["published_at"])` to
fail whenever a named date column's newest date (`max_datetime`) moves earlier
than the baseline's. Equal and later dates pass; an earlier date fails with the
negative calendar-day delta in `baseline["change"]` and `YYYY-MM-DD` dates in
`observed` and `baseline["observed"]`. The rule reads `ColumnStats::DateTime`
directly, so it needs no `quality` pack and ignores `timeliness_clock`. Under
`scope="full_source"`, reading more rows can only push the newest date later
once a column's type and slash-date order are settled, so a pass requires
complete baseline evidence plus a settled current column, and a failure requires
complete current evidence plus a settled baseline column; under
`scope="observed"`, partial reads decide directly. A text-typed column (such
as `YYYY-MM`) leaves the check not evaluated, with the reason `not_assessed`
when the current run reads it as text, or `not_in_baseline` when only the
baseline did (a migration from text to ISO dates) or when an older flat summary
baseline carries no date statistics; canonical `0.15.0` baselines and current
flat `to_dict()` summaries work without re-baselining.

For lagged feeds, pair `max_date_age` with `forbid_date_regression`: size
`max_date_age` to the source's normal publication lag plus its refresh cadence
to catch frozen feeds without false alarms, and add `forbid_date_regression` to
catch a newest date that rolls back inside that window.

```python
result = report.check(
    baseline=baseline,
    max_date_age={"published_at": 14},        # normal lag + refresh cadence
    forbid_date_regression=["published_at"],  # catches rollbacks inside the window
)
```

**Content that stopped changing (0.16+).** A reference list or an export with no
date column gives the date rules nothing to read. `max_unchanged_days` fails when
the content itself has stayed the same for longer than the source's refresh
interval:

```python
baseline = dp.ProfileReport.load("accepted.json")
report = dp.profile("reference_list.csv")
result = report.check(baseline=baseline, max_unchanged_days=35)  # monthly, plus slack
if result.passed:
    report.for_promotion(baseline).save("accepted.json")
```

The content is the same when both reports record the same `content_sha256`, or
the same row count, columns and whole-row fingerprint. Moving a value to a
different ID counts as a change even if each column still has the same values.
If only the column fingerprints match, the check is inconclusive.
Every column the report reads takes part, so a value the loader writes on each
run (a load id, a load timestamp, a generated row key) counts as a change, and
a frozen table then passes. Name such columns in `row_ignore_columns` (0.17+),
described below. `columns=` does not replace this option: when nothing differs
between two reports on a selection of columns, the check is inconclusive unless
their `content_sha256` values are equal.
Row order does not count as a change, and neither does rewriting the same rows
as different bytes. Every saved report records `content_seen`, with the `first`
and `last` day its content was seen. `for_promotion()`, and `--promote` on the
command line, keep `first` while the content stays the same. Days follow
`reference_date` when the run sets it, and the UTC date otherwise.

#### Leaving loader columns out of whole-row measures

Loaders such as dlt, Airbyte and Fivetran add columns to every row, for example
a load ID, a sync timestamp or a random row ID. Those columns differ on every
load, so a table loaded twice shows zero `duplicate_rows`, passes
`max_duplicate_rows=0`, and a frozen `replace` table passes
`max_unchanged_days`.

Name those columns in `row_ignore_columns` (0.17+), or pass
`--row-ignore-column COLUMN` (repeatable) to `python -m dataprof.check`:

```python
report = dp.profile(
    twice_loaded_table,
    row_ignore_columns=["_load_id", "_row_id"],
)
report.quality.uniqueness["duplicate_rows"]  # 200
report.check(max_duplicate_rows=0).verdict   # "fail"
```

Every whole-row measure leaves those columns out: `duplicate_rows` (with its
finding, `max_duplicate_rows` and its part of the uniqueness and overall
scores) and the whole-row fingerprint behind `max_unchanged_days`. The ignored
columns stay in the report and in every single-column, key and completeness
measure (`null_count`, `unique_columns`, `unique_keys`, `key_uniqueness` and
`complete_records_ratio`).

Naming a column absent from the source is an error, and so is ignoring every
column. There is no default list. Use the same list on the baseline and on each
new report: with different lists, `max_dimension_score_drops` for `"uniqueness"`,
`max_quality_score_drop` when uniqueness has weight in the overall score, and
`max_unchanged_days` (unless `content_sha256` matches) are inconclusive
(`setting_changed` on `row_ignore_columns`). When a report compares a column that its baseline
ignored, `max_unchanged_days` counts from the baseline's last run. Read reports
with `row_ignore_columns` using 0.17 or later, since 0.16 does not know the
field.

Schedule the check on its own, reading the published file, since a refresh job
that fails before it publishes never runs a check of its own. There is no
default limit: it depends on how often the source refreshes.

Under either `scope`, the check is unevaluated when nothing differs and
a partial read, selection or missing fingerprint prevents a comparison.
Equal `content_sha256` values still establish unchanged content. If the
content is known to be unchanged but the baseline lacks `content_seen`
(as in a flat `to_dict()` summary), the reason is `not_in_baseline`.
A change starts a new count.

**Rules about the column set (0.13+).** `require_columns` names columns the
report must have, and `exact_columns` states the exact set of columns the source
must have (order ignored), neither needing a baseline. With a baseline,
`forbid_removed_columns=True` requires every baseline column and
`forbid_added_columns=True` allows no new one:

```python
result = dp.profile("orders.csv").check(
    baseline=baseline,
    require_columns=["order_id", "customer_id"],
    exact_columns=["order_id", "customer_id", "amount"],
    forbid_removed_columns=True,
    forbid_added_columns=True,
)
```

Each makes one check per column: per name for `require_columns`, per declared
column plus each extra profiled column in sorted name order for `exact_columns`,
per baseline column for `forbid_removed_columns`, per column of this report for
`forbid_added_columns`, with `expected` `{"comparison": "present"}`,
`{"comparison": "absent"}` (for extra columns outside `exact_columns`), or
`{"comparison": "in_baseline"}`. An empty `exact_columns` list is refused.
A missing column fails only when the side
without it shows its source lacks it: it recorded its column selection
(`analysis_settings["columns"]`, from 0.13), the selection included the column,
and its column set covers the whole source. A CSV header, a Parquet schema, a
DataFrame or a query result lists every column however few rows were read.
CSV, Parquet and Arrow streams also declare their columns, so capped runs can
decide column-presence checks. For JSON, JSONL and a list of records (0.15+),
only a scan of every record decides under `scope="full_source"`. Flat `to_dict()` summaries written from
0.14 record `source_format`, so capped CSV and Parquet baselines can decide
schema checks. Older file summaries need complete scan coverage, and so do
dataframe summaries written before 0.15, which do not record
`columns_declared`. Otherwise the
check is unevaluated, with `setting_changed` or `setting_unrecorded` on the
setting `columns`, `column_not_profiled` for a required column the run did not select, or
`evidence_incomplete`.

`exact_columns` and `forbid_added_columns` check the columns this report
profiled, so under `scope="full_source"` a report whose profiled columns may
not be all of its source's gets one more check, with no `column`, left
unevaluated: a `columns=` projection (`column_not_profiled`), a report saved
before the selection was recorded (`setting_unrecorded`), or a column set
covering part of the source, such as a JSON, JSONL, or list-of-records run
stopped by `max_rows` (`evidence_incomplete`). The verdict is then inconclusive
rather than a pass, while an extra column already observed still fails.

`forbid_removed_columns` is about the columns the baseline recorded. A column
its source held but it did not profile, because of a projection or a key past
a partial read, is not one it can require; profile the baseline in full when
that matters.

`result.baseline["diagnostics"]` lists the schema changes from the baseline,
whatever the policy states, at most one per column: the baseline's columns in
order, then the added ones. A diagnostic is a warning and never moves the
verdict; it is `[]` when nothing changed.

| `code` | When |
| --- | --- |
| `column_added` | The report profiled a column the baseline did not. A rule about change that names it is `not_in_baseline`; absolute rules still read it |
| `column_removed` | The baseline profiled a column the report has no profile for |
| `column_type_changed` | The column holds values on both sides and its inferred type differs; `data_type` gives both, `a` first. A column whose values are all null establishes no type |
| `column_all_null` | The column held values in the baseline and every value read for it now is null. Decided on the counts, so one value in 100,000, shown as `100.0` percent null, is not all null |

Column order is not compared. A flat summary that does not record a column's
counts reports neither of the last two for it.

For an added or removed column, the side without it says why, from its
`analysis_settings["columns"]`. With no `reason`, that side profiled every
column it selected and this one was not in what it read: for CSV and Parquet
the source's header or schema, for JSON and JSONL the keys of the records read,
so a scan that did not reach the end (the `evidence` of `reports.a` or
`reports.b`) may have missed a key that appears later. With `"reason":
"setting_changed"` and `"setting": "columns"`, its `columns=` selection left
the column out; `setting_unrecorded` when it was saved before 0.13, which did
not record the selection.

The type is the inferred one, so a setting can change it on unchanged data.
`identifier_columns` gives a column the `identifier` type, and a type change
to or from `identifier` under a hint that differs carries `"reason":
"setting_changed"` and `"setting": "identifier_columns"`
(`setting_unrecorded` when a side did not record its hints). An input path
that types the same data differently is not recorded, so it is not named.

```python
{"code": "column_type_changed", "column": "amount",
 "data_type": {"a": "integer", "b": "string"},
 "message": "this column holds values on both sides, and its inferred type differs"}
```

**Forbidden findings (0.14+).** `forbid_findings` turns a
`findings()` code into a rule. A 1% defect moves the quality
score half a point, so a score floor lets it through; the finding names it:

```python
result = dp.profile("payments.csv").check(
    forbid_findings=["locale_numbers", "records_skipped", "key_duplicates"],
)
```

Each code gets one `forbid_finding` check, in code order, with `"finding"`
naming the code, `expected` `{"comparison": "at_most", "value": 0}`, and
`observed` the number of findings. A failed check lists them under
`findings`, each with its column and evidence, as `findings()` returns them.
The findings use the `findings()` default thresholds. An unknown code is a
`ValueError`.

Under `scope="full_source"`, how far a partial scan answers the rule depends
on what the finding is about:

| Finding | On a truncated or sampled scan |
| --- | --- |
| How the source was read: `partial_scan`, `delimiter_ambiguous`, `header_not_split`, `nested_records` | Decided either way. `nested_records` is inconclusive on a JSON document left unread under `max_rows=0` |
| Something rows witness: `duplicate_rows`, `key_duplicates`, `future_dates`, `temporal_order_violations`, `ragged_rows`, `records_skipped`, `unterminated_quote` | A finding fails; no finding is `evidence_incomplete` |
| A share of a column's values: `null_heavy`, `all_null`, `constant_column`, `mixed_types`, `locale_numbers`, `ambiguous_dot_grouping`, `numeric_dates`, `sensitive_pattern` | `evidence_incomplete` either way |

`mixed_types`, `locale_numbers`, `ambiguous_dot_grouping` and `numeric_dates` count every value
read, so a scan of every row decides them on any source. `sensitive_pattern` reads the patterns, which
also count every value read: it is decided when each column's
`pattern_values_checked` reaches its non-null count, and stays
`evidence_incomplete` otherwise.

`scope="observed"` applies the rules to the rows read. A rule `findings()`
lists in `not_evaluated`, such as `duplicate_rows` with an estimated count
or without a quality assessment, leaves the check `finding_not_evaluated`
when it found nothing, with that rule's entries under `rules`.

**`result.to_dict()` / `to_json()`** serialize the whole result, identical to
what the Rust `QualityPolicy` writes for the same report and policy:

```python
{
  "verdict": "fail",
  "scope": "full_source",
  "evidence": {"coverage": "complete"},
  "checks": [
    {
      "code": "max_null_percentage",
      "column": "customer_id",
      "expected": {"comparison": "at_most", "value": 0.0},
      "observed": 16.67,
      "scope": "full_source",
      "evidence": {"coverage": "complete"},
      "status": "failed",
      "message": "this column's null percentage is above the allowance",
    }
  ],
}
```

A score decided on its interval also carries `bounds`:

```python
{
  "code": "min_quality_score",
  "expected": {"comparison": "at_least", "value": 90.0},
  "observed": 97.41,
  "scope": "full_source",
  "evidence": {"coverage": "incomplete", "reason": "quality_sampled"},
  "bounds": {"lower": 96.87, "upper": 97.93, "confidence_level": 0.999},
  "status": "passed",
  "message": "the overall quality score was computed over a sample, and its whole-source interval meets the required minimum",
}
```

Read `observed` and `expected` for the numbers of a check, so that nothing
depends on how one was formatted into a sentence. `message` is for people and
can hold details of its own: a failed score floor names its worst
contributions, and a date gap its days and dates.

**Combining verdicts across several sources.** When one pipeline run checks
several tables or partition files, `dp.combine_verdicts(results)` reduces an
iterable of `QualityGateResult` objects to a single verdict using the same
precedence a single result applies across its checks: `"fail"` if any result
failed, otherwise `"inconclusive"` if any result was inconclusive, otherwise
`"pass"`. Passing an empty iterable raises `ValueError`, and passing a single
`QualityGateResult` or a non-result element raises `TypeError`.

```python
results = [dp.profile(path).check(min_quality_score=90) for path in paths]
verdict = dp.combine_verdicts(results)  # "pass", "fail", or "inconclusive"
```

See [`python/examples/etl_quality_gate.py`](../../python/examples/etl_quality_gate.py)
for a runnable gate over four drops, and
[`python/examples/baseline_checkpoint.py`](../../python/examples/baseline_checkpoint.py)
for one that judges each drop against the last accepted report, promotes only
on a pass, and shows a schema change, a metric that was not analyzed and a
baseline written by an older release reaching their verdicts.

### `python -m dataprof.check` -- CI entrypoint (0.12+)

Evaluate the same policy from a shell or CI job over one source, several
positional sources, or a directory:

```bash
python -m dataprof.check daily_drop.csv --min-quality 90 --max-null-count 'customer_id=0' --json
python -m dataprof.check daily_drop.csv --policy quality-policy.json --json > verdict.json
python -m dataprof.check partitions/*.parquet --min-rows 1 --max-null '*=5' --json
python -m dataprof.check partitions/ --one-dataset --min-rows 100 --report release.json
python -m dataprof.check drop_dir/ --recursive --policy quality-policy.json --json > verdict.json
```

Repeat `--null-value` to [add null markers](#null-markers-by-source-and-column).
Use `=` for negative numbers and `--null-value=` for blanks.

```bash
python -m dataprof.check feed.csv --null-value ND --null-value=-200 --max-null-count forn=0
python -m dataprof.check regions.csv --null-values-mode replace --null-value= --min-rows 1
python -m dataprof.check records.parquet --null-values-mode replace --min-rows 1
```

Explicit `--null-values-mode add` requires at least one token. The second
example keeps `NA` and matches only blanks in addition to typed missing
values. The third counts only typed missing values. One vocabulary applies
to all sources in the invocation. Run separate commands for different
vocabularies or use Python for per-column rules. These profiling flags leave
starter policy derivation unchanged. Policy files do not accept `null_values`.

To keep the full profile behind the verdict, add `--report PATH` (0.13+, single
source file only):

```bash
python -m dataprof.check daily_drop.csv --min-quality 90 --report profile.json --json > verdict.json
```

The path must end in `.json`; reload it with `dp.ProfileReport.load()`. It is the
report the verdict was computed from, written on `pass`, `fail` and
`inconclusive`, and not when profiling or the comparison with a baseline fails. An existing file is overwritten; a
write failure exits `3` and names the path. `--json` stdout is unchanged.
The report path must not refer to the source, policy or baseline file, including
through symbolic links, hard links or case-insensitive path aliases.
`--source-version VERSION` (0.14+) records the version of the source being
checked in that report and in each `QualityGateResult.source_identity`, as
`source_version=` does for `profile()`. `--content-digest` opts local Parquet
files into whole-file SHA-256 hashing under `source_identity.content_sha256`
(CSV, JSON, and JSONL files already compute it in-pass by default).

Use `--reference-date YYYY-MM-DD` to measure timeliness and `--max-date-age`
against a fixed calendar date. The default is the run's UTC date.
Each semantic hint flag can be repeated to supply the same hints as
`profile_file()`.

| Flag | Profiling option | Effect |
|---|---|---|
| `--identifier-column COLUMN` | `identifier_columns` | Treat a column as an identifier. |
| `--temporal-column COLUMN` | `temporal_columns` | Include the column's dates in staleness checks. |
| `--positive-column COLUMN` | `positive_columns` | Expect the column's numeric values to be non-negative. |
| `--temporal-pair START,END` | `temporal_pairs` | Compare the columns as a start/end pair. |
| `--row-ignore-column COLUMN` | `row_ignore_columns` | Leave the column out of whole-row measures (`duplicate_rows` and `--max-unchanged-days`, 0.17+). |

Use CSV double quotes around a pair member that contains a comma, and pass the
pair as one shell argument, for example `--temporal-pair '"start,date",end'` in
Bash. Double any literal double quotes within a quoted name.

The reference date and hints apply to every source profiled by the command.
These profiling options are flags only. An invalid date or hint exits `3`.

The policy file is a UTF-8 JSON object containing the `check()` keywords above
and the `promote` checkpoint option, described by the
[quality policy schema](../schema/README.md#quality-policy-json-schema). A
leading byte-order mark (BOM) is accepted. A Rust service can gate on the same
file with `PolicyDocument::from_path`.
Thresholds are JSON numbers; a quoted one such as `"90"` is a policy error
(exit 3). Commit it alongside the pipeline so threshold changes can be reviewed:

```json
{
  "min_rows": 1,
  "min_quality_score": 90,
  "max_null_count": {"customer_id": 0},
  "max_null_percentage": {"*": 20},
  "max_duplicate_rows": 0,
  "unique_columns": ["id", ["country", "year"]],
  "require_metrics": ["quality"],
  "scope": "full_source"
}
```

Python code can gate on the same file in-process with `report.check(policy=...)`,
which reads it through the same strict loader (unknown keys, duplicate keys, and
quoted thresholds raise `ValueError` naming the file, and a leading BOM is
accepted). `policy=` also takes a mapping with the same keys, such as
`baseline.starter_policy()`. Every keyword passed alongside `policy=` with a
value other than `None` replaces the file's value for that key, even when it
equals the default (an explicit `scope="full_source"` wins over
`"scope": "observed"` in the file); a keyword passed as `None` keeps the file's
value, and `baseline=` combines with it. A file that sets the CLI `promote` checkpoint
option raises `ValueError`; save the passing report with `report.save(path)`
instead:

```python
report = dp.profile("daily_drop.csv")
baseline = dp.ProfileReport.load("baseline.json")
result = report.check(policy="quality-policy.json", baseline=baseline, min_rows=10)
if result.passed:
    report.for_promotion(baseline).save("baseline.json")
```

Because unknown keys are refused (exit 3), a `"$schema"` key inside the policy
file itself is currently rejected. Map policy files in your editor settings
instead, for example in VS Code `.vscode/settings.json`:

```json
{
  "json.schemas": [
    {
      "fileMatch": ["quality-policy.json", "*.policy.json"],
      "url": "https://andreabozzo.github.io/dataprof/schema/quality-policy.v1.schema.json"
    }
  ]
}
```

Flags replace the corresponding policy-file key in full. For example,
`--max-null '*=10'` replaces the entire `max_null_percentage` mapping, including
any column-specific entries. Repeat `--max-null COLUMN=PERCENT`,
`--max-null-count COLUMN=COUNT` (0.13.1+), `--max-invalid-percentage COLUMN=PERCENT`, `--min-dimension NAME=PERCENT`,
`--require-metric NAME`, `--require-column NAME`, `--exact-column NAME`, `--unique-column NAME` (0.14+),
or `--forbid-finding CODE` (0.14+) to supply multiple entries; the last occurrence of a repeated mapping key wins.
`--unique-key country,year` is repeatable and requests a group from each
source before evaluating it. Combine it with `--unique-column id` for both
forms. Together these flags replace the policy file's `unique_columns` entry.
`--unique-column` accepts a literal comma in a name. For groups whose column
names contain commas, use nested arrays in the policy file.
Use `--unique-keys-exact-limit LIMIT` to raise the per-group tracking limit.
`--max-date-age COLUMN=DAYS` (0.14+) is repeatable too, and measures against the
report's reference date.
`--max-date-gap COLUMN=DAYS` (0.14+) is repeatable as well.
`--min-value COLUMN=VALUE` and `--max-value COLUMN=VALUE` are repeatable and
set inclusive numeric bounds per column (`min_value` and `max_value` in a
policy file).
`--column-type COLUMN=TYPE` is repeatable and requires a column's reported type
to match `TYPE` (`column_types` in a policy file).
`--min-rows`, `--min-quality`, `--max-duplicate-rows`, and `--scope` cover the
other policy keywords. Empty policies, unknown keywords, and duplicate JSON keys (including
inside dimension or column mappings) are policy errors (exit 3).

`--format`, `--encoding`, `--max-rows`, `--duplicate-rows-exact-limit ROWS`
(0.14+), `--unique-count-exact-limit COLUMN=LIMIT`, `--unique-keys-exact-limit LIMIT`, `--threads COUNT`,
and repeatable `--metric PACK` pass through to `profile_file()`. Single columns
named in `unique_columns` automatically use an exact distinct limit of
10,000,000 for the whole table unless overridden by `--unique-count-exact-limit`. As with the library, capped or sampled evidence may leave a
full-source requirement inconclusive. `--scope observed` explicitly limits the
claim to the analyzed population. A threshold on an unavailable metric stays
unevaluated; an explicit `--require-metric` requirement fails if it is absent.
If the duplicate-row count is estimated, `--max-duplicate-rows` stays
unevaluated under either scope. An inconclusive run exits 2. Profile again
with `--duplicate-rows-exact-limit` set to at least the number of rows checked
to obtain an exact count over those rows.

Use `--encoding latin-1` or `--encoding windows-1252` to read legacy CSV files.
UTF-8 remains the default. An explicit encoding applies to every source being
checked and requires CSV input. A profile saved with `--report` records the
canonical name at `data_source.csv_metadata.encoding`.

Use `--csv-skip-lines N` (0.17+) when an export writes lines above the header, such as
`# exported 2026-12-05T10:00:00Z`. It applies to every source being checked and
requires CSV input.

| Exit code | Single source | Multiple sources or directory |
|---|---|---|
| `0` | Every applicable requirement passed. Also used by `--help` and `--version` | Every source passed (via `combine_verdicts()`) |
| `1` | The gate found a proven violation, even if other checks are unevaluated | Every source was read and at least one failed |
| `2` | The gate is inconclusive: a threshold could not be evaluated | Every source was read, none failed, and at least one was inconclusive or a source with a baseline is missing |
| `3` | An argument, policy, source, or baseline could not be read or used, or a report could not be written or promoted | An argument or policy error occurred, or at least one source or directory could not be read, yielded no supported files or has an unusable baseline, or the promotion failed |

Human summaries go to stderr and include the verdict, checks that did not
pass with the values they observed and expected, and any schema-change
diagnostics. Failed checks come first, then the undecided ones. Excluded groups
share one line that names up to five of them, and excluded names with no rows
share another. The JSON result lists every check. With `--json`, a single-source
check writes the `QualityGateResult.to_json()` document to stdout. It starts
with `"schema_version": 1` from 0.15 and follows the
[gate result schema](../schema/README.md#gate-result-json-schema);
`"baseline_missing": true` appears when `--allow-missing-baseline` took effect. Top-level
errors (exit `3`) write an error object instead of a result
document:
`{"error": {"kind": "argument" | "policy" | "input" | "baseline" | "output", "message": "...", "path": "..."}}`,
where `path` is present when the error names a file. A `policy` error without
`path` comes from a command-line flag (for example `--min-quality 150`), not
from the policy file. Without `--json`, errors
go to stderr and stdout stays empty; an argument error prints a one-line usage
and the error. `--help` prints usage to stdout and lists
every flag and code. `--version` prints `dataprof <version>` to stdout and exits 0.

#### Starter policy from a baseline (0.16+)

When `--baseline PATH` is given without `--policy` or any rule flag, `python -m dataprof.check` derives a deterministic starter policy
from the baseline report:

```bash
# Zero-config checkpoint: run 1 bootstraps with min_rows=1 and promotes accepted.json;
# later runs derive change rules from accepted.json automatically.
python -m dataprof.check orders.csv \
  --baseline accepted.json --allow-missing-baseline --promote accepted.json

# Save the derived policy to a file so you can inspect, edit, and commit it.
python -m dataprof.check orders.csv --baseline accepted.json --write-policy policy.json
```

The same derivation is available in Python as `baseline.starter_policy()`,
which returns a plain dict of `check()` keywords. Passing an explicit `--policy`
file (including an empty `{}`) or any rule flag disables automatic derivation.

The starter policy includes only rules the baseline has enough evidence to
evaluate under `scope="full_source"`:

- `min_rows: 1` (when the baseline has at least one row; also the bootstrap rule when `--allow-missing-baseline` runs before a baseline exists)
- `forbid_removed_columns: true` (when the baseline has at least one column)
- `column_types` for each column with at least one non-null value, except a `float` column with a declared source type and invalid values in a baseline written before 0.16, which may be typed `string` now
- On a full (unsampled, untruncated) baseline read:
  - `max_row_count_drop: 5.0`
  - `unique_columns` for non-null, exact-distinct `integer`, `date` and declared `identifier` columns with at least 50 rows, and `max_null_count_increase: 0` for the same columns when the baseline records its null-token definition
  - `max_null_percentage_increase: 5.0` for every other column with no nulls over at least 50 rows, when the baseline records its null-token definition, so a column that loses its values fails by name
  - `forbid_date_regression` for each `date` column with recorded date bounds, when the baseline records its date-form definition
  - `forbid_findings: ["ragged_rows"]` for CSV baselines with zero ragged rows

A column literally named `*` gets no per-column rule, because `*` means every column in the null rules.

Measured over 321 consecutive refresh pairs across seven public datasets, the
starter policy caught 16 of 24 incidents and failed 12 of the other 297 pairs
(4.0%): five intentional column renames or removals, four pairs where a column
that was always filled gained nulls, two row drops and one retyped column. On
six more public files (929 pairs, not labelled one by one) it failed 16 pairs,
three of them from an always-filled column losing values.

A second measurement used the rules above, as built from the development branch
of 0.17, on 876 refresh pairs from twelve other public files, several of them
pandemic series. The starter policy of 0.16.0 differs, so its results can too.
The policy failed 21 pairs: 10 were incidents, 9 were deliberate changes by the
publisher and 2 stayed unclear.
Leaving out the known incidents, it failed 9 of 864 pairs on a good change
(1.0%), or 11 (1.3%) if the unclear ones count too. Of the 855 pairs that passed,
40 were checked: 2 held damage the policy missed (an impossible date, and 22 rows
absent for one version) and 2 were unclear. The rest were not checked, so this
sample gives no catch rate. The two samples hold different data, so the lower
figure does not show that the policy improved.

What the starter policy does not cover:

- **Frozen feeds** that republish unchanged data (add `max_date_age` sized to the source's cadence plus lag, or `max_unchanged_days` for a source with no date column).
- **Live-snapshot tables** whose row count shrinks normally as items expire (raise or remove `max_row_count_drop`).
- **Domain value bounds and sentinels** such as `-999.99` (add `min_value` and `max_value`).
- **Repeated text keys** such as order codes: text is often distinct by chance, so the policy does not treat it as a key (pass `--identifier-column` on every run, for the baseline and for each refresh, or add the column to `unique_columns` in a saved policy file, which needs no hint).
- **Null spikes in columns that already held nulls**, and rises of 5 points or less elsewhere (add `max_null_percentage_increase` or `max_null_count_increase` in a saved policy file).

#### Several sources and directories

Use `--one-dataset` with a single [Parquet directory](#parquet-directories)
to run one check across all parts. It accepts the single-source options.

Passing two or more positional paths (including shell globs) or a directory
without `--one-dataset` evaluates the same policy against every source in order and combines
their verdicts with `dp.combine_verdicts()`.

- **Directories.** A directory argument checks its supported files in sorted
  name order: `.csv`, `.tsv`, `.txt`, `.json`, `.jsonl`, `.ndjson`, and `.parquet`
  (case-insensitive). Recursion into subdirectories is opt-in via `-r` /
  `--recursive`; symlinked directories are not traversed.
- **Uninferrable files.** When `--format` is not given, files whose extension
  does not map to a supported format (such as `README.md` or `_SUCCESS`) are not
  checked and are reported rather than skipped silently, on stderr and in the
  JSON `"skipped"` array with reason `format_not_inferred`. The rule is the same
  for files inside a directory and for positional files in a run of several
  sources, so `drop/*` and `drop/` check the same files. When `--format` is
  given, every regular file is checked with that format. A directory with no
  supported files is reported as an input error for that directory, and a run in
  which every source was skipped exits `3` with verdict `"error"`.
- **Not regular files.** A directory entry that is not a regular file (a named
  pipe, a socket, a device) is skipped with reason `not_a_regular_file`, since
  reading it could block the run.
- **Per-source errors.** A source that cannot be read or parsed records an
  `"error"` entry for that path without stopping the remaining sources. Any
  per-source error sets the combined verdict to `"error"` and exits `3`, while
  every other source's result still appears in stdout and stderr.
- **Column-scoped rules.** Rules naming a column (such as `--max-null amount=5`)
  follow single-source behavior on each source: a source lacking that column
  leaves the check `not_evaluated` with reason `column_not_profiled`, making
  that source (and therefore the combined verdict, unless another source failed
  or errored) `"inconclusive"`. Use `*=` wildcards or dataset-level rules when
  checking heterogeneous tables under one policy.
- **Baselines.** `--baseline` and `--promote` take a directory with one report
  per source: see [Baselines for several sources](#baselines-for-several-sources-017).
- **Single-source-only options.** `--report` and `--write-policy` are rejected as
  argument errors (exit `3`) when checking multiple sources or a directory.
  `--source-version` applies to every source in the run.

With `--json`, a multi-source or directory run writes one JSON document to
stdout:

```json
{
  "verdict": "fail",
  "sources": [
    {
      "path": "drop/orders.csv",
      "result": {
        "schema_version": 1,
        "verdict": "pass",
        "scope": "full_source",
        "evidence": {"coverage": "complete"},
        "checks": [ ... ],
        "generator": { ... },
        "source_identity": null
      }
    },
    {
      "path": "drop/customers.csv",
      "result": {
        "schema_version": 1,
        "verdict": "fail",
        "scope": "full_source",
        "evidence": {"coverage": "complete"},
        "checks": [ ... ],
        "generator": { ... },
        "source_identity": null
      }
    }
  ],
  "skipped": [
    {
      "path": "drop/README.md",
      "reason": "format_not_inferred"
    }
  ]
}
```

When a source cannot be read, its entry in `"sources"` carries `"error"` instead
of `"result"`:

```json
{
  "path": "drop/corrupt.json",
  "error": {
    "kind": "input",
    "message": "..."
  }
}
```

Top-level `"verdict"` is `"pass"`, `"fail"`, `"inconclusive"`, or `"error"` (when
at least one source entry holds an `"error"`, no source was checked, or a requested
promotion could not be written), mapping directly to exit codes
`0`, `1`, `2`, and `3`. `"skipped"` is always a list (`[]` when no files were
skipped).

#### Against a baseline (0.13+)

`--baseline PATH` compares the run with a report an earlier run saved, through
`ProfileReport.check(baseline=...)`. The rules about change need it:

| Flag | Policy key |
|---|---|
| `--max-quality-drop POINTS` | `max_quality_score_drop` |
| `--max-dimension-drop NAME=POINTS`, repeatable | `max_dimension_score_drops` |
| `--max-null-increase COLUMN=POINTS`, repeatable, `*=POINTS` for every column both reports profiled | `max_null_percentage_increase` |
| `--max-null-count-increase COLUMN=N`, repeatable, `*=N` for every column both reports profiled (0.14.1+) | `max_null_count_increase` |
| `--max-distinct-drop COLUMN=PERCENT`, repeatable, `*=PERCENT` for every column both reports profiled | `max_distinct_drop` |
| `--max-mean-change COLUMN=PERCENT`, repeatable (0.17+) | `max_mean_change` |
| `--max-row-drop PERCENT` | `max_row_count_drop` |
| `--max-row-growth PERCENT` | `max_row_count_growth` |
| `--forbid-removed-columns` | `forbid_removed_columns` |
| `--forbid-added-columns` | `forbid_added_columns` |
| `--forbid-value-change COLUMN` (repeatable) | `forbid_value_changes` |
| `--forbid-new-values COLUMN` (repeatable) | `forbid_new_values` |
| `--forbid-date-format-change COLUMN` (repeatable, 0.17+) | `forbid_date_format_changes` |
| `--forbid-date-regression COLUMN` (repeatable, 0.15.1) | `forbid_date_regression` |
| `--max-date-lag-increase COLUMN=DAYS` (repeatable) | `max_date_lag_increase` |
| `--max-unchanged-days DAYS` | `max_unchanged_days` |
| `--timeliness-clock fixed\|rolling` | `timeliness_clock` |

A rule about change without `--baseline` is a policy error (exit `3`). The
baseline is a `.json` report that `--report`, `--promote` or `save()` wrote, or a flat `to_dict()` summary,
which leaves what it did not record unrecorded. A baseline that cannot be read,
is not a report, or cannot be compared exits `3` with an error of kind `baseline`
naming the path.
The baseline keeps its recorded reference date and hints. For timeliness score
comparisons on a fixed clock, use the same `--reference-date` when profiling the
baseline and the current source.
When the two reports did not measure the same thing the same way (a changed
metric definition or setting, a schema change behind a score, or incomplete
evidence under `full_source`), the rule is unevaluated and the run exits `2`, with
the reason in the check. `--json` output then carries `baseline`: both reports,
how their columns differ, and diagnostics that never move the verdict.

#### First run and promotion

Use `--allow-missing-baseline` or set `"allow_missing_baseline": true` in the
policy. It requires `--baseline PATH`. If the path is absent, the absolute
rules decide the verdict and the result includes `"baseline_missing": true`
with no `baseline` comparison. The change rules are recorded as
`not_applicable`, with one check per named subject and one check per wildcard
or schema rule. A change-only policy passes on this first run. An absolute rule
with insufficient evidence can still make the verdict inconclusive. An
existing baseline is loaded and evaluated normally, and any error reading or
comparing it still exits `3`.

In Python, `report.check(allow_missing_baseline=True, ...)` makes the same
explicit decision when `baseline` is `None`. `result.unevaluated` continues
to contain just the checks with status `not_evaluated`.

`--promote PATH` or `"promote": "PATH"` in the policy writes the full profile
to a `.json` file only on a pass, using a temporary file in the target directory
and an atomic replace. Relative paths are resolved from the current working
directory. The promotion path can be the baseline path. If you also use
`--report`, give it a distinct path from both the baseline and the promotion
target. The report is written first, for all three verdicts. Either write
failing exits `3`, and a failed write leaves the promotion target untouched.

A report that could not serve as the next baseline is not promoted (0.17+). The run
exits `3`, says why and leaves the target untouched. This covers a report
without the evidence one of the change rules needs: a row count from a read that
`--max-rows` stopped, under the `full_source` scope, or an estimated distinct
count for `max_distinct_drop`. Earlier versions saved such a report, and later
runs of the same rules against it were inconclusive.

Use the same command on the first and subsequent runs.

```bash
python -m dataprof.check orders.csv --min-quality 90 \
  --baseline baseline.json --allow-missing-baseline --promote baseline.json \
  --max-quality-drop 5 --max-null-increase '*=2' --forbid-removed-columns \
  --report candidate.json --json > verdict.json
```

#### Baselines for several sources (0.17+)

With several sources or a directory, `--baseline` and `--promote` name a
directory that holds one report per source. The same command serves the first
run and the later ones:

```bash
python -m dataprof.check drop/ --max-row-drop 5 --forbid-removed-columns \
  --baseline baselines/ --allow-missing-baseline --promote baselines/
```

- **Names.** The report of a file in a directory argument keeps its relative
  path: `drop/it/orders.csv` in `drop/` is `baselines/it/orders.csv.json`. A file
  argument uses its file name, so `drop/*` and `drop/` agree for the
  files directly in `drop/`. With `--recursive`, pass `drop/` on every run: `drop/*`
  makes `drop/it` an argument of its own, whose files are named without `it/`. Two
  sources that would share a name are an argument error.
- **Rules.** Each source is compared with its own baseline. Without `--policy` or
  a rule flag, the [starter policy](#starter-policy-from-a-baseline-016) is
  derived for each source.
- **New sources.** With `--allow-missing-baseline`, a source without a baseline
  is on its first run, and the others are compared as usual. Without it, that
  source is an error of kind `baseline`.
- **Missing sources.** A baseline whose source is not in the run is listed under
  `"missing"` and on stderr, and turns a pass into `inconclusive` (exit `2`).
  Delete the baseline when the source is retired. Another `.json` file
  in the directory, such as `policy.json`, is ignored unless it holds a report or
  is named like a baseline (`export.csv.json`). To check only some of the
  sources, name each baseline file: `drop/orders.csv --baseline baselines/orders.csv.json`.
- **Promotion.** The reports are saved only when the combined verdict is `pass`.
  Otherwise every baseline stays as it was, also when one of the writes fails or
  one report could not serve as a baseline.

An existing directory can have any name, including one ending in `.json`.
Create a new baseline or promotion directory whose name has a suffix before
running the check. Promotion can create a new directory without a suffix.
The directory must be separate from the sources. A single file with a directory
baseline is checked in this mode and prints the multi-source document.
`--one-dataset` takes a `.json` file.

The JSON document gains these keys. `"baseline"` is `null` on a source's first
run, and absent for a source with an `"error"`. `"missing"` is present with `--baseline`, and `"promotion"` with `--promote`,
where `"status"` is `"saved"`, `"withheld"` (the verdict was not `pass`) or
`"error"`:

```json
{
  "verdict": "inconclusive",
  "sources": [
    {"path": "drop/customers.csv", "baseline": "baselines/customers.csv.json", "result": { ... }}
  ],
  "skipped": [],
  "missing": [
    {"name": "orders.csv", "baseline": "baselines/orders.csv.json"}
  ],
  "promotion": {
    "directory": "baselines",
    "status": "withheld",
    "message": "the verdict of the run is inconclusive"
  }
}
```

#### Checkpoint examples

The [baseline checkpoint example](../../examples/README.md#4-baseline-checkpoint)
runs this cycle over seven drops, including the ones that must not become the
baseline, and shows it as a CI job that keeps the baseline in the repository.

The [file publication CI recipe](../../examples/README.md#check-a-file-before-publishing-it-in-ci)
uses a pinned 0.16.0 wheel, required columns and a per-column null limit, and
retains both the profile and verdict on a rejected run. To run the current
checkout instead, build the extension with `uv sync --no-install-project` and
`uv run --no-sync maturin develop`, then invoke the module with
`uv run --no-sync python -m dataprof.check ...`.

### `compare()`

`a.compare(b)` returns what changed from `a` to `b`, such as a saved baseline
and today's run. It is computed by the Rust `ReportDelta`, so both languages
return the same document:

```python
baseline = dp.ProfileReport.load("baseline.json")
delta = baseline.compare(dp.profile("orders.csv"))

delta["quality_score"]                  # {"a": 91.2, "b": 88.75, "abs": -2.45, "rel_pct": -2.69, "evidence": {...}}
delta["dimensions"]["completeness"]     # the same shape, for each of the seven dimensions
delta["columns"]["email"]               # {"null_pct_a": 1.0, "null_pct_b": 4.5, "null_pct_delta": 3.5,
                                        #  "data_type_a": "string", "data_type_b": "string",
                                        #  "native_type_a": None, "native_type_b": None,
                                        #  "fingerprint_changed": True,
                                        #  "statistics": {"null_count": {...}, "unique_count": {...}}}
delta["columns"]["amount"]["statistics"] # {"null_count", "unique_count", "min", "max", "mean", "std_dev"}
delta["schema"]                         # {"added": [...], "removed": [...], "common": [...]}
delta["groups"]                         # only when a side was profiled with group_by; see Groups below
delta["metric_semantics"]["comparable"] # False when a definition both record differs; else True, or None when either side predates the record
delta["reports"]["b"]                   # {"id", "timestamp", "source", "rows_processed", "evidence",
                                        #  "generator", "source_identity"}
delta["reports"]["same_build"]          # True, False, or None when it cannot tell
```

- **Signs.** Every change is `b - a`. A positive score change is an
  improvement; a positive `null_pct_delta` is more nulls.
- **Precision.** Each side is compared at its serialized precision (2 decimals
  for scores and percentages, 4 decimals settled for `min`/`max`, 4 decimals
  with at most 12 significant digits for `mean`/`std_dev`, exact integers for
  `null_count`/`unique_count`), so a report and its saved file compare alike.
- **Column statistics.** Each column carries `statistics`, keyed in order by
  `null_count`, `unique_count`, `min`, `max`, `mean`, `std_dev` (entries absent
  on both sides are omitted). Each entry has `a`, `b`, `delta`, `rel_pct` and
  `evidence`. `null_count` and `unique_count` are integers with a signed
  integer `delta`, and `unique_count` adds `approximate` (`{"a", "b"}` from
  `unique_count_is_approximate`). `min` and `max` add `exact` (`{"a", "b"}`
  canonical decimal strings) when at least one side recorded it, and compute
  `delta` from the exact decimal difference when both sides have exact strings.
- **No invented numbers.** A score either side did not assess, or a column one
  side lacks or that holds no values, leaves the change `None`. `rel_pct` is
  `None` when `a` is 0. On `min` and `max` with `exact` on both sides it is
  computed from the exact values, so an `a` displayed as 0 at 4 decimals but
  not zero still has a `rel_pct`.
- **Types.** `data_type_a` and `data_type_b` are each side's inferred
  type, `None` on a side that lacks the column or read no value for it that
  is not null: an all-null column establishes no type, so two different
  names are exactly what `check()` reports as `column_type_changed`.
  `native_type_a` and `native_type_b` are the type each source declared
  (`native_type` on the column), kept for an all-null column too, and `None`
  where the source declared none. A Parquet column that moved from
  `decimal128(12, 2)` to `double` shows there while both sides read `float`.
- **Value fingerprints.** `fingerprint_changed` is `True` when the fingerprints
  differ, `False` when they match and `None` when either is absent or the reports
  lack an identical `metric_semantics.column_fingerprint` definition or an
  identical recorded `date_forms`, which decides whether a text value encodes as a date. This
  field detects accidental changes to canonical values and their multiplicities,
  including nulls. Reordering rows or changing only a decimal's written scale
  leaves it `False`. A producer can craft rows to evade this check.
- **Evidence.** Each score carries the coverage behind it on both sides, with
  the reasons `check()` uses (`truncated`, `sampled`, `records_skipped`,
  `quality_sampled`, `coverage_unrecorded`). A change between an exact
  baseline and a sampled or truncated run can be a sampling difference.
- **Definitions.** Only `comparable: True` means a change in a measurement
  is a change in the data. Text lengths counted UTF-8 bytes through 0.11, so
  across that boundary a changed `max_length` on non-ASCII text can be the
  unit rather than the data. `comparable` covers how dataprof measures, not
  how each report was configured.
- **Builds (0.14+).** Each side of `reports` names its `generator`, the
  build that wrote it (see `report.generator`), and its `source_identity`,
  the caller's version of the source; each is `None` where the side did not
  record it. `same_build` reads the two builds in order and stops at the
  first answer: `None` when either side recorded no build; `False` when the
  versions differ; `None` when either side recorded no commit; `False` when
  the commits differ; `None` when either side recorded no dirty flag; then
  `True` when both are clean, `False` when one is dirty, and `None` when
  both are dirty builds of one commit. A known difference therefore gives
  `False` even when a later field is missing. A change between two builds can come from a definition that changed between
  them rather than from the data.
- **Groups.** When either side was profiled with `group_by`, `groups` pairs
  their groups by key: `columns` and `state` of each side, the keys `added` and
  `removed`, and `common`, where each entry has its `key`, its `rows`
  (`{"a", "b"}`) and `columns` in the shape above. A group one side lists and
  the other did not observe (a partial scan, `group_limit` exceeded, withheld
  keys, other null rules, or dates that cannot be matched) is in `not_observed` under the side
  that did not see it, never in `added` or `removed`. A side without groups, or
  two different grouping columns, gives no lists.
- **Configuration.** `configuration` lists the recorded settings that move a
  score on unchanged data: `score_weights`, `semantic_hints` (the columns
  named by `positive_columns`, `identifier_columns`, `temporal_columns` and
  `temporal_pairs`), `pattern_locale` (see `analysis_settings`),
  `timeliness_clock` (the `clock` in `quality.timeliness`), `columns`
  (each side's `columns=` selection, as in `analysis_settings`; `same` ignores
  the order a list gives, and `all` differs from a list naming every column)
  `metric_packs` (the packs each side computed, as in `analysis_settings`),
  `temporal_pairs` (the pairs each side declared, as in
  `analysis_settings`; `same` compares the pairs with their direction, not the
  order or repetition of a list), `duplicate_rows_exact_limit` (from
  `quality.metrics.uniqueness.duplicate_rows_exact_limit`) and
  `row_ignore_columns` (present when either side ignored columns in whole-row
  measures). Each has `a`, `b` and `same`, which is `None` when a side did not record the
  setting: weights on a summary saved before 0.12, hints on one saved before
  0.10, the locale and the selection on one saved before 0.13, the clock, the
  packs and the pairs on one saved before 0.14, the clock also with no timeliness assessment. Two rolling clocks read on different days differ. A
  score that moved while `same` is `False` may reflect the setting rather than
  the data. Settings not recorded here, such as `quality_dimensions`, still need
  the same options on both sides.

Either side may be a report loaded from a flat `to_dict()` summary, including
one saved before 0.12; its `id` and `timestamp` are `None`, and coverage it
did not record reads as `coverage_unrecorded`. The shape is stable: later
releases may add keys, but do not remove or rename them.

### `save()`

```python
report.save("report.json")      # full report as JSON
report.save("profiles.csv")     # column profiles as CSV (no extra deps)
report.save("profiles.parquet") # column profiles as Parquet (requires pyarrow)
report.save("report.html")      # HTML fragment (same as to_html())
report.save("report.md")        # markdown table (same as to_markdown())
```

## Async code and URLs

`dataprof` is synchronous and local. To run profiling inside an `async` function without blocking the event loop, offload `dp.profile()` with `asyncio.to_thread()`:

```python
import asyncio
import dataprof as dp

async def profile_in_background(path: str) -> dp.ProfileReport:
    return await asyncio.to_thread(dp.profile, path, max_rows=10000)
```

To profile remote data, fetch it with your HTTP client (`httpx`, `requests`, `urllib`) and pass the downloaded bytes (with `format=`) or temporary file path to `dp.profile()`:

```python
import dataprof as dp
import httpx

response = httpx.get("https://example.com/data.csv")
response.raise_for_status()
report = dp.profile(response.content, format="csv")
```

## Database Query Results Through ADBC

Databases reach `dataprof` as Arrow streams or tables. An
[ADBC](https://arrow.apache.org/adbc/) driver (or DuckDB / ConnectorX) runs the query and returns the
result as an Arrow `RecordBatchReader`, which `profile()` reads as a stream (see
[Arrow Interop](#arrow-interop)). dataprof compiles in no database code on this
route: the driver owns the connection, credentials and transaction.

```python
import adbc_driver_sqlite.dbapi as sqlite  # pip install adbc-driver-sqlite pyarrow
import dataprof as dp

with sqlite.connect() as conn, conn.cursor() as cur:
    cur.execute("CREATE TABLE orders (id INTEGER, amount REAL, label TEXT)")
    cur.executemany(
        "INSERT INTO orders VALUES (?, ?, ?)",
        [(1, 9.5, "a"), (2, None, "b"), (3, 12.0, None)],
    )
    conn.commit()

    cur.execute("SELECT id, amount, label FROM orders")
    report = dp.profile(cur.fetch_record_batch(), name="sqlite:orders")

result = report.check(max_null_percentage={"amount": 50})
```

PostgreSQL works the same way with `adbc_driver_postgresql.dbapi.connect(uri)`.
The drivers declare pyarrow as optional, but `fetch_record_batch()` needs it:
install it next to the driver.

Pass `cur.fetch_record_batch()`, not `cur.fetch_arrow_table()`. The reader is
consumed one batch at a time, so memory stays bounded; a table holds the whole
result first. Measured on PostgreSQL 17 with five columns, profiling the
reader peaked at about 60 MiB over baseline from 1M to 16M rows, while the
table route reached 481 MiB at 16M rows.

Known limits of this route:

- A PostgreSQL `numeric` arrives as an opaque string extension and is typed
  float, so values with more significant digits than an `f64` holds report
  rounded extrema and quantiles, with no `exact` sub-object (#1358). Arrow
  `decimal128`/`decimal256` columns, as DuckDB returns them, keep their exact
  extrema and quartiles in `exact`.
- Arrays exported as Arrow lists profile as `nested`, as do structs and maps.

The matrix behind these notes, per database type and driver version, is in
[dataprof-adbc-matrix](https://github.com/AndreaBozzo/dataprof-adbc-matrix).

## Arrow Interop

`profile()` also accepts one-shot producers implementing the
[Arrow C Stream capsule protocol](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html#arrowstream-export):

```python
import pyarrow as pa
import dataprof

batches = [pa.record_batch({"id": [1, 2]}), pa.record_batch({"id": [3, 4]})]
reader = pa.RecordBatchReader.from_batches(batches[0].schema, iter(batches))
report = dataprof.profile(reader, max_rows=3)
assert report.rows == 3
assert report.source_type == "stream"

# With DuckDB installed, pass a relation directly:
# report = dataprof.profile(duckdb.sql("select * from my_table"), max_rows=1000)

# With Polars installed, stream a LazyFrame without collecting it:
# report = dataprof.profile(lf.collect_batches(chunk_size=10_000), max_rows=1000)
```

dataprof consumes and releases each batch before fetching another; it does not
call `to_arrow_table()` or collect the stream. Producer batch buffers and the
bounded profiling accumulators determine memory use. A producer may itself
materialize data when exporting; dataprof cannot control that allocation.
PyArrow and DuckDB remain optional producer dependencies.

`max_rows` stops at the requested row boundary, including zero, without asking
for a subsequent batch. Reaching the cap sets `truncation_reason` even if that
row happened to be the stream's last: end-of-stream was not checked. An uncapped
or shorter stream is complete only after its producer signals the end. The
report uses engine `columnar`, source type `stream`, and source system
`arrow_c_stream`; the name identifies one profiling operation covering the whole stream (`batch_id="all"`).
The stream is one-shot: use a fresh reader for another profile.

Metric packs, quality dimensions, locale, semantic hints, and column selection
work as on Arrow tables. Unsupported file/transport controls raise `ValueError`
before capsule export. Duplicate names are rejected before any batch is read,
even with column selection. Structs, lists and maps have the same row and
null counts as on Arrow tables. Use `columns=` to select or skip them.
An empty stream with a schema retains its columns and unassessed quality.
Batch/schema failures abort the call; no partial report is returned. The C
interface carries producer error text, which is retained as `__cause__`, rather
than the original Python exception object. Existing Table, C Array, pandas
DataFrame, and polars DataFrame adapters retain their behavior.

To export column statistics to Arrow, use `report.to_arrow()`:

```python
import dataprof as dp

table = dp.profile("data.csv").to_arrow()
```
