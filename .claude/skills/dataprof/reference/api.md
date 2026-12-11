# dataprof API reference for agents

The surface an agent needs. Full documentation lives in the project's
`docs/guides/`; this file is the working subset.

## Contents

- Entry points
- Profiler builder (when keyword arguments are not enough)
- ProfileReport: execution metadata
- ProfileReport: output formats
- ColumnProfile fields
- DataQualityMetrics fields
- StructureReport fields
- Capabilities fields
- Persisting reports
- AgentGuard and SandboxPolicy

## Entry points

```python
import dataprof as dp

dp.capabilities()                          # -> Capabilities
dp.analyze_structure(path, max_rows=None)  # -> StructureReport
dp.profile(source, ...)                    # -> ProfileReport
dp.profile_file(path, ...)                 # -> ProfileReport
dp.list_patterns(locale=None)              # -> list[dict]
dp.infer_schema(path)                      # -> SchemaResult
dp.quick_row_count(path)                   # -> RowCountEstimate
```

`dp.profile()` accepts a path, a URL, bytes, a pandas/polars DataFrame, or an
Arrow table, subject to `capabilities()`.

Keyword arguments: `engine`, `chunk_size`, `memory_limit_mb`, `format`,
`max_rows`, `name`, `csv_delimiter`, `csv_flexible`, `jsonl_on_error`,
`sampling`, `stop_condition`, `on_progress`, `progress_interval_ms`,
`quality_dimensions`, `metrics`, `locale`, `positive_columns`,
`identifier_columns`, `temporal_columns`, `temporal_pairs`, `source_version`
(the caller's version of the source, such as a table snapshot ID, recorded
verbatim in `report.source_identity`).

## Profiler builder (when keyword arguments are not enough)

```python
report = (
    dp.Profiler()
    .engine("auto")
    .max_rows(100_000)
    .metrics(["schema", "quality"])
    .quality_dimensions(["completeness", "uniqueness"])
    .identifier_columns(["customer_id"])
    .profile("data.csv")
)
```

Every builder method returns the profiler, so calls chain. Other methods:
`chunk_size`, `memory_limit_mb`, `format`, `name`, `csv_delimiter`,
`csv_flexible`, `sampling`, `stop_condition`, `stop_when`, `on_progress`,
`progress_interval_ms`, `locale`, `positive_columns`, `temporal_columns`,
`temporal_pairs`, `source_version`.

## ProfileReport: execution metadata

Read these before reporting any number. See the trust-signal step in SKILL.md.

| Field | Meaning |
| --- | --- |
| `report.source` / `report.source_type` | what was profiled |
| `report.engine` | engine that produced the numbers |
| `report.rows` / `report.columns` | shape actually analyzed |
| `report.sampling_applied` / `report.sampling_ratio` | whether numbers describe a sample |
| `report.truncation_reason` | non-`None` means the read stopped early |
| `report.source_exhausted` | `False` means the source was not read to the end |
| `report.low_sample_warning` | too few rows to trust distributions |
| `report.error_count` | rows that failed to parse |
| `report.ragged_row_count` | rows whose field count did not match the header |
| `report.unterminated_quote` | `True` when a CSV quote was never closed and the last record swallowed the rows after it; `None` when not checked |
| `report.csv_metadata` | the CSV delimiter used and, when detected, `delimiter_detection`; a `runner_up` or `unlisted_delimiter` there means the columns may be split wrong (`findings()` warns), so set `csv_delimiter` |
| `report.execution_time_ms` / `report.throughput` / `report.memory_peak_mb` | cost |
| `report.semantic_hint_bindings` | which columns the semantic policies bound to |
| `report.metric_semantics` | how measurements were defined; `None` = written before 0.12, unknown |
| `report.generator` | the build that wrote it: `version`, and `commit`/`dirty` where recorded; `None` = written before 0.13 |
| `report.source_identity` | which data it describes: `{"version": ...}` from `source_version=`; `None` = nothing recorded |

## ProfileReport: output formats

```python
report.to_llm_context(max_tokens=1000, include_samples=False)  # redacting; prefer this
report.to_markdown()                                           # column table
report.quality_summary()                                       # single-row dict
report.findings()                                              # coded findings + evidence; no raw values
report.check(...)                                              # declarative quality gate -> QualityGateResult
report.to_dict()                                               # full; "columns" grows with width
report.to_json(indent=2)
report.to_html()
report.compare(other)                                          # -> dict of deltas
```

Interop, subject to `capabilities()`: `report.to_dataframe()`,
`report.to_polars()`, `report.to_arrow()`, `report.describe()`.

Per column: `report["email"]`, `report.column_profiles()`, `report.profiles()`,
`"email" in report`, `len(report)`, and iteration yields column names.

## ColumnProfile fields

`name`, `data_type`, `total_count`, `null_count`, `null_percentage`,
`unique_count`, `uniqueness_ratio`, `unique_count_is_approximate`,
`is_approximate`, `patterns`, `min`, `max`, `mean`, `median`, `mode`, `std_dev`,
`variance`, `quartiles`, `skewness`, `kurtosis`, `coefficient_of_variation`,
`outlier_count`, `invalid_count`, `min_length`, `max_length`, `avg_length`,
`true_count`, `false_count`, `true_ratio`.

`is_approximate` and `unique_count_is_approximate` are provenance, not noise:
when set, the number came from an estimator rather than an exact count. Say so.

## DataQualityMetrics fields

Reach it with `report.quality`. Each dimension is a **dict of its own evidence**,
not a bare number:

```python
q = report.quality

q.assessed_dimensions()   # -> list of dimensions actually computed
q.dimension_scores()      # -> {dimension: score or None}
q.overall_quality_score() # -> weighted total, or None when nothing was assessed
q.score_weights()         # -> the weights behind that total
q.low_sample_warning      # -> too few rows to trust distributions

q.completeness["missing_values_ratio"]
q.uniqueness["duplicate_rows"]
```

A dimension missing from `assessed_dimensions()` was not assessed; its entry in
`dimension_scores()` is `None`, never zero. When `assessed_dimensions()` is
empty, `overall_quality_score()` is `None` too — report "not assessed", never a
zero.

`report.quality_status` is `computed` exactly when `report.quality` holds an
assessment — the two always agree, and a report that pairs them any other way
fails to load. When quality is `None`, the status says why: `not_requested`,
`no_data`, `withheld_by_projection`, `unrecorded`, or `failed` — the last
meaning the computation was asked for and broke, with the message in
`report.quality_error`. Read it before concluding a run skipped quality.

| Dimension | Keys |
| --- | --- |
| `completeness` | `missing_values_ratio`, `complete_records_ratio`, `null_columns`, `total_cells` |
| `consistency` | `data_type_consistency`, `format_violations`, `encoding_issues`, `values_checked` |
| `uniqueness` | `duplicate_rows`, `duplicate_rows_approximate`, `duplicate_rows_exact_limit`, `key_uniqueness`, `key_column`, `key_values_checked`, `high_cardinality_warning`, `rows_checked` |
| `accuracy` | `outlier_ratio`, `outlier_values_checked`, `range_violations`, `negative_values_in_positive`, `numeric_values_checked`, `rule_values_checked`, `rule_violating_values` |
| `timeliness` | `future_dates_count`, `stale_data_ratio`, `temporal_violations`, `invalid_date_values`, `date_values_checked`, `temporal_pairs_checked` |
| `validity` | `valid_values_ratio`, `invalid_values`, `values_checked` |
| `precision` | `decimal_places_consistency`, `inconsistent_precision_values`, `numeric_values_checked` |

`key_column` names the declared key, the first `identifier_columns` entry the
source has, and is `None` without one; `key_values_checked` is then absent and
`key_uniqueness` carries no signal.

<details>
<summary>Old patterns: flat evidence accessors</summary>

Flat evidence accessors were removed in 0.12 and raise `AttributeError`.
Read the nested dimension dicts listed above, checking for `None` first.
See the [migration table](https://github.com/AndreaBozzo/dataprof/blob/v0.12.0/docs/release-notes.md#removed-flat-quality-accessors).

</details>

## StructureReport fields

`source`, `format`, `delimiter`, `row_count`, `rows_sampled`, `columns`,
`truncated`, `truncation_reason`, `source_exhausted`, `warnings`.

Each entry in `columns` is a `StructureColumnSummary`: `name`, `data_type`,
`total_count`, `null_count`, `null_ratio`, `unique_count`, `uniqueness_ratio`,
`distinct_count_approximate`, `provenance`.

A counter is present only when it describes the whole file. For CSV/JSON/JSONL
that is the structural sample, so check `truncated` before reporting one as a
dataset value. For Parquet the counts come from the file footer and cover every
row -- they hold even when `truncated` is true, which there refers to the rows
read to infer types. Parquet reports no distinct counts (`unique_count` and
`distinct_count_approximate` are `None`): the footer carries none, and a
sampled one would not describe the file. `provenance` names the source of the
column's **type**, not of its counters.

## Capabilities fields

`version`, `local_csv`, `local_json`, `local_jsonl`, `local_parquet`,
`pandas_interop`, `pandas_installed`, `polars_interop`, `polars_installed`,
`arrow_interop`, `pyarrow_installed`, `async_streaming`, `url_profiling`,
`remote_parquet`, `database`, `database_connectors`, `commit`, `dirty`.

The `*_interop` flags mean dataprof was compiled with the bridge; the
`*_installed` flags mean the third-party package is importable. Both must be
true for that path to work.

## Persisting reports

```python
report.save("profile.json")
restored = dp.ProfileReport.load("profile.json")
```

Also `dp.ProfileReport.from_dict(d)` and `dp.ProfileReport.from_json(text)`.
Saved reports carry `dp.REPORT_SCHEMA_VERSION`; a report written by a newer
schema version is rejected rather than silently misread.

## AgentGuard and SandboxPolicy

```python
from dataprof.agent import AgentGuard, SandboxPolicy

guard = AgentGuard(SandboxPolicy(roots=["/srv/data"]))
guard.analyze_structure("customers.csv")
report = guard.profile("customers.csv")
guard.llm_context(report, max_tokens=1000, include_samples=False)
```

`SandboxPolicy` fields and defaults: `roots` (required), `max_file_bytes`
(256 MiB), `max_rows` (1,000,000), `max_bytes` (256 MiB), `timeout_seconds`
(30.0), `follow_symlinks` (`False`), `allow_network` (`False`), `allow_samples`
(`False`).

Rejections raise `AgentSecurityError` subclasses — `PathNotAllowedError`,
`ResourceLimitExceededError`, `AgentTimeoutError` — whose messages are safe to
return to a model verbatim.
