# dataprof 0.16.0 · One way in

<!-- release-body:start -->

By 0.15, dataprof had grown several front doors. It had database connectors with their own drivers, an async module that could also fetch URLs, a partial-analysis API that guessed a schema from a prefix, a second CSV engine that could sample, and an `interop` module that did what `profile()` already did. Each one read data a little differently, and each new rule had to be taught to every one of them. The report on the same rows could depend on which door they came through.

0.16 has one way in. `dp.profile()` takes a file, bytes, a reader, a pandas, polars or Narwhals frame, an Arrow table, batch or C stream, and now an iterable of any of those. Behind it, one engine reads CSV, and one scan driver feeds every column from every route. Databases arrive as Arrow through ADBC or DuckDB, a URL arrives as the bytes you fetched, and async code calls `asyncio.to_thread`. The removed names raise errors that say what to use instead.

Less code to keep in step left room for the rules that pipelines asked for. A source can be checked for content that stopped changing, a feed that falls behind its usual lag, values that did not parse, and a newest date that moved back under a rolling baseline. A policy file is one JSON document with a schema, read by the same loader in Rust, Python and `python -m dataprof.check`, and `check(policy=...)` takes it directly. You can name your own null tokens. Year-month dates, two-digit years and compact `YYYYMMDD` stamps are read as dates, and a digit column that only looks numeric because it holds dates says so.

```python
import dataprof as dp

# a dlt relation, a chunked read_csv, or a list of Arrow tables: one report
report = dp.profile(relation.iter_arrow(chunk_size=10_000), null_values=["n/a", "-"])
result = report.check(baseline=dp.ProfileReport.load("baseline.json"), policy="policy.json")
result.verdict  # 'pass', 'fail' or 'inconclusive'
```

Before the tag, three rounds of external audit went through the candidate, and the findings we ranked release-blocking are fixed here. We also replayed the recorded pilot incidents from the publishers' own file versions: every verdict held. The same run found one more incident. A public commodity price file had been published for fifteen months with 64 header names over 95 fields per row, so every column after the date held another series than its name. `check(forbid_findings=["ragged_rows"])` fails it on every version, and no other rule saw it.

Three people besides the maintainer contributed: @prasannah-i added Narwhals frame support (#1543), @tondad80-dev added explicit CSV encodings to `profile()` and `--encoding` to `dataprof.check` (#1548, #1595), and @Beehtrix made a decimal and a float compare by exact value (#1579). Thank you.

## Install

```bash
# Python
pip install --upgrade dataprof==0.16.0

# Rust
cargo add dataprof@0.16.0
```

Wheels cover standard CPython 3.11 to 3.15 on Linux, macOS and Windows; Rust 1.96 remains the minimum supported version. The build no longer pulls in SQLx, library code no longer uses `anyhow`, and PyO3 moves to 0.30.

## Highlights

- **Iterables, frames and dlt** (#1618, #1543, #1645). `dp.profile()` takes a list, tuple or generator of Arrow tables or batches, as a dlt resource yields them, or of pandas frames, as `pd.read_csv(..., chunksize=)` does, and profiles it as one source with no extra pyarrow step. Each pandas frame is converted like a single frame, so its dtypes are recorded and its mixed `object` columns keep their typed values. Narwhals frames are accepted directly.
- **Rules for feeds** (#1546, #1533, #1514). `max_unchanged_days` fails a source whose rows stopped changing for too long, counted from a whole-row fingerprint that ignores row order. `max_date_lag_increase` fails a date column that falls further behind than its usual publication lag, and the lag carries over each promoted baseline, so a stalled feed cannot creep past it one run at a time. `max_invalid_percentage` and `max_invalid_count` bound the values that did not parse as the column's type, and `min_value`/`max_value` no longer pass over them.
- **One policy file everywhere** (#1404, #849, #1623, #1528). Rust, Python and `python -m dataprof.check` read a policy file through one strict loader that refuses unknown keys and impossible values. The file has a JSON Schema for editors, `report.check(policy="policy.json")` reads it with keywords taking precedence, and `dataprof.check --baseline old.json --write-policy policy.json` writes a starter policy from a baseline you trust.
- **Your null tokens** (#846). `null_values=["n/a", "-"]` and `--null-value` add tokens, `dp.NullValues.replace([...])` sets the whole vocabulary, and the report records which one it used, so a baseline compares like with like.
- **Dates where they hide** (#815, #433). Year-month (`2026-03`) and two-digit-year text columns read as dates. Digit columns that read as compact dates or epoch seconds are reported with `numeric_date_count`, and those that are all compact timestamps type as text instead of integer. A float column whose every value is one dot group, such as `1.234`, gets a finding, since it is more likely a grouped thousand than a fraction.
- **One profile, whatever the route** (#884, #886, #1556, #1594). Bytes and readers follow the file rules: ragged rows and unclosed quotes are kept and counted, and limits and progress callbacks work. Dicts, rows, Arrow and every file format share one scan, so Boolean counts, identifier lengths, variance ties and NaN duplicates agree across routes.

Also new: an unknown file extension is refused instead of being read as CSV, and bzip2, xz, ORC, Avro and legacy Office files are named when refused (#511, #891). Profiling skips pattern and quality work when you request only the schema (#1563). The report data model is `#[non_exhaustive]` in Rust, so a later field is not a breaking change (#1162).

## Upgrading from 0.15

Re-record your baselines once. A 0.15 report records an older date grammar, and for every date column whose values the new grammar could read differently, `forbid_date_regression` and the fingerprint rules are `not_evaluated` against it. The verdict is then `inconclusive` (exit 2 from `dataprof.check`), never a false pass or fail. Columns the grammar change cannot reach still decide. On the pilot feeds we watch daily, 9 of 24 went inconclusive on their 0.15.1 baselines. `--promote` saves a report only on a pass, so save the first 0.16 report by hand after checking it: `dp.profile(source).save("baseline.json")`.

| If you rely on… | What changed | What to do |
| --- | --- | --- |
| a 0.15 baseline | New definitions in `metric_semantics`: `date_forms` (two-digit years), `decimal_separator_values`, `declared_text_typing`, `row_fingerprint`. Date-dependent rules can be inconclusive, as above. | Save a 0.16 report as the new baseline. |
| `analyze_database_async` and the database features | Removed with the `dataprof-db` crate and SQLx (#511). | Fetch Arrow: `dp.profile(cursor.fetch_record_batch())` with an ADBC driver, or `dp.profile(duckdb.sql(q).arrow())`. |
| `dataprof.asyncio`, `profile_url`, remote Parquet | Removed (#511). | `await asyncio.to_thread(dp.profile, path)`; fetch a URL yourself and pass the bytes with `format=`. |
| `interop`, `ProfilerConfig`, `column_to_dict`, `RecordBatch` | Removed (#511). `dp.interop` names the replacement; `import dataprof.interop` raises `ModuleNotFoundError`. | `dp.profile(...)` with keywords or `dp.Profiler`; `report.to_arrow()`, `to_dict()`. |
| `infer_schema`, `quick_row_count`, `analyze_structure`, `list_patterns` | Removed with the partial-analysis API (#511). | `dp.profile(path, metrics=["schema"])` and `report.rows`. |
| `engine=`, `sampling=`, `chunk_size=`, `StopCondition.schema_stable` | Removed with the incremental CSV engine (#1567). The error names the fix. | Drop the argument; `max_rows=` profiles a prefix. |
| a file with an unusual extension read as CSV | Refused (#511). | Pass `format="csv"`. |
| an integer rule on digit ids that look like dates | A column whose every value reads as a compact timestamp, such as 10-digit `YYYYMMDDHH` game ids, types as text on CSV and JSON (#815). Parquet, Arrow and pandas integer columns keep their type. | Read such a column from a typed source, or change the `column_types` rule, and re-baseline. |
| a declared text column holding numbers and words | Stays text, without numeric statistics (#1551). | Rules that need numbers on it become inconclusive; `column_types` still decides. |
| year-month or two-digit-year text | Typed as dates, which moves consistency, timeliness and statistics (#815). | Re-baseline. |
| dict or row input with pandas or NumPy missing values | `pd.NA`, `pd.NaT` and NumPy `NaT` count as nulls, as on frames and Arrow (#1560). | Null rules may now fire on them. |
| catching `RuntimeError` for malformed Parquet or Arrow | It is now a `ValueError` (#719). | Catch `ValueError`. |
| the Rust API | The report types are `#[non_exhaustive]` and gain `new(...)` constructors (#1162). `MetricsCalculator::calculate` takes a `MetricsRequest` and replaces the four `calculate_*` methods (#926). The `dataprof-db`, `dataprof-partial` and `dataprof-engines` crates and the `database`, `postgres`, `mysql`, `sqlite`, `all-db`, `async-streaming`, `parquet-async` and `python-async` features are gone; `From<anyhow::Error>` is removed. | Adjust the callers; the compiler lists them. |

Fields added in 0.16 are additive: `row_fingerprint`, `content_seen`, `date_lag_days`, `numeric_date_count` and `numeric_date_form`, `dot_grouped_count`, `bytes_consumed` on more routes, and the recorded null vocabulary.

## Numbers that move

We profiled 539 cached files from the pilot replays with 0.15.1 and 0.16.0. Row counts were identical on every file. The quality score rose on 130 files and fell on none. Twelve columns moved from text to `date`, all year-month series. Five moved from integer to text: four compact timestamp columns and one column of 10-digit game ids, the case in the table above. New findings flagged numeric dates on 39 columns, possible dot grouping on 22 and mixed types on 6.

The test corpus behind the parity suite (1,804 file and route pairs) differs from 0.15.1 almost everywhere, because of the new fields. Across input routes, 0.16 introduces no new disagreement and resolves 110 of the ones 0.15.1 had. These notes were reviewed by a human. The human was biased.

## In the Action

[dataprof-action](https://github.com/AndreaBozzo/dataprof-action) v2.3 installs the newest 0.16 patch by default. On v2.2, set `dataprof-version: '0.16'`. A policy file with the new keys works through the `policy` input.

## Known limitations

Shipping with these; each has an issue.

- **No rule groups by an entity column** (#1154), and **a new category value** has no rule yet (#1067).
- **A CSV with a line before its header** reads that line as the header (#1510), and **values with surrounding whitespace** are not counted (#1511).
- **Patterns, validity and native types lag the new date grammar** (#1628), and **epoch timestamps with a fraction** are not disclosed (#1620).
- **Decimal commas and dot grouping** are reported, not parsed (#1629).
- **Nested columns** are refused on Arrow C streams and in iterables of frames, though a single table or frame profiles them (#1537).
- **A multi-part Parquet dataset is not one source** (#1355), and **durations** report statistics in their storage unit (#823).

<!-- release-body:end -->

The full list of changes is in the [changelog](CHANGELOG.md).
