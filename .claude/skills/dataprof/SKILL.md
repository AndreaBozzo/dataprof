---
name: dataprof
description: Profiles CSV, JSON, JSONL, and Parquet files with dataprof to report schema, null rates, detected patterns, and data-quality scores. Use when inspecting an unfamiliar dataset, debugging data quality, comparing two dataset versions for drift, or preparing compact evidence for a data-cleaning or pipeline decision.
---

# dataprof

`dataprof` is a local, deterministic profiler. It reports on data; it never
transforms, cleans, or moves it. It emits structured signals — interpreting them
is your job, not dataprof's.

## Fast path

For the common cases, run the bundled script instead of writing the code. It is
executed, not read, so it costs nothing but its output, and it never prints raw
cell values:

```bash
python scripts/dp_context.py data.csv                    # summary + quality + caveats
python scripts/dp_context.py data.csv --column email     # one column
python scripts/dp_context.py data.csv --structure-only   # cheap first look
python scripts/dp_context.py before.csv --compare after.csv
python scripts/dp_context.py data.csv --root /srv/data   # untrusted path
```

Write Python directly when you need something the script does not cover —
narrowing metric packs, semantic policies, sampling strategies, or feeding a
DataFrame. The workflow below is that path.

## Workflow

### 1. Check what this installation can do

Optional features are compiled in, not always present. Unsupported must not be
reported to the user as broken.

```python
import dataprof as dp

caps = dp.capabilities()
```

Fields include `local_csv`, `local_json`, `local_jsonl`, `local_parquet`,
`pandas_interop`, `polars_interop`, `arrow_interop`, `pandas_installed`,
`polars_installed`, and `pyarrow_installed`. Check the one you need before
profiling Parquet or a DataFrame; a database query result read through an ADBC
driver (`profile(cursor.fetch_record_batch())`) or DuckDB
(`profile(conn.sql(...).arrow())`) needs only `arrow_interop` and
`pyarrow_installed`. Otherwise skip this step.

### 2. Cheap schema-only pass

```python
report = dp.profile("data.csv", metrics=["schema"])
```

Use this first on an unfamiliar dataset. It answers "what shape is this?"
without paying for full statistics, pattern detection, or quality metrics.

### 3. Full profile

```python
report = dp.profile("data.csv")
```

`profile()` computes every metric pack by default. Pass `metrics=[...]` only to
*narrow* the work — the packs are `schema`, `statistics`, `patterns`, `quality`:

```python
report = dp.profile("data.csv", metrics=["schema", "quality"])
```

Quality has seven selectively requestable dimensions: `completeness`,
`consistency`, `uniqueness`, `accuracy`, `timeliness`, `validity`, `precision`.
Narrow them with `quality_dimensions=[...]`.

Semantic policies must be explicit when the data alone cannot establish them:
`positive_columns`, `identifier_columns`, `temporal_columns`.

### 4. Check the trust signals before you report a single number

**Do this every time.** A profile of a truncated, sampled, or partly failed read
still returns confident-looking numbers. Reporting those without the caveat is
the worst failure mode available here — a plausible wrong number.

```python
report.sampling_applied     # True -> numbers describe a sample, not the dataset
report.sampling_ratio       # fraction actually read
report.truncation_reason    # non-None -> the read stopped early, and why
report.source_exhausted     # False -> the source was not read to the end
report.low_sample_warning   # True -> too few rows to trust distributions
report.error_count          # rows that failed to parse
report.ragged_row_count     # rows whose field count did not match the header
report.unterminated_quote   # True: a CSV quote was never closed and swallowed the rows after it
report.csv_metadata         # the delimiter used; a caveat only if delimiter_detection has runner_up or unlisted_delimiter
```

If any of these signals a problem (for `csv_metadata`, only a `runner_up` or `unlisted_delimiter` in `delimiter_detection`; the delimiter alone is routine), say so in the same breath as the numbers.

### 5. Summarize

`to_llm_context()` is the preferred summary for chat. It is the only export that
enforces redaction: when a column carries a detected sensitive pattern (email,
phone, identifier, financial, geographic, network, file path) it reports the
pattern name and counts, never the values.

```python
print(report.to_llm_context(max_tokens=500))
```

`include_samples=True` is an explicit opt-in for non-sensitive numeric extrema
only. Do not enable it for data that might be sensitive.

Structured alternatives:

```python
report.to_markdown()      # markdown table of column profiles
report.quality_summary()  # single-row quality dict
report.explain()          # columns costing each quality dimension its points
report.findings()         # coded findings with evidence, never raw values
```

`findings()` lists what deserves attention as data: each finding has a stable
`code`, a `severity`, the `column`, and the `evidence` behind it. Rules it could
not evaluate are in `.not_evaluated` with a reason; report those as unchecked,
not as clean.

`to_dict()` embeds a full per-column entry under `["columns"]`, so it grows with
table width. Select top-level fields instead of surfacing the whole dict:

```python
d = report.to_dict()
summary = {k: d[k] for k in ("source", "source_type", "execution", "quality")}
```

For one column, index the report directly: `report["email"]`.

### 6. Compare for drift

```python
before = dp.profile("data_before.csv")
after = dp.profile("data_after.csv")
delta = before.compare(after)
```

Use this for before/after cleaning, pipeline changes, or version drift. Do not
re-read and eyeball two files by hand.

### 7. Gate a batch

For pass/fail decisions in a pipeline or CI job, evaluate explicit requirements
and inspect both `violations` and `unevaluated`:

```python
result = report.check(
    min_rows=1,
    max_null_count={"customer_id": 0},
    max_invalid_count={"amount": 0},
    unique_columns=["order_id"],
    baseline=before,
    max_row_count_drop=5,
    forbid_removed_columns=True,
    forbid_date_regression=["order_date"],
)
assert result.passed, result
```

In CI, `python -m dataprof.check` runs the same rules with exit codes `0`
(pass), `1` (fail), `2` (inconclusive), and `3` (error). Use
`max_invalid_count` (exact) or `max_invalid_percentage` (two decimals) to fail
numeric or date columns carrying unparsed placeholders (counted in
`invalid_count`); `min_value`/`max_value` are
inconclusive (`not_assessed`) rather than passing when `invalid_count > 0`.

## Reading the output honestly

- **`None` means "not analyzed"; empty means "analyzed, found nothing."** Never
  present a `None` score as perfect, and never replace it with zero. This holds
  across every metric, not just quality dimensions.
- **`report.quality` itself can be `None`.** When quality is omitted (for example
  `metrics=["schema"]`) or unavailable, `report.quality.overall_quality_score()`
  raises `AttributeError` where `report.quality_score` simply returns `None`.
  Check before dereferencing, and report "not assessed" rather than a number.
- **`report.quality_status` says *why* it is `None`.** `not_requested`,
  `no_data`, `withheld_by_projection`, `unrecorded` — or `failed`, where the
  computation was asked for and broke and `report.quality_error` carries the
  message. Never report a `failed` run as a skipped one.
- A quality score is a measurement, not a verdict. Say what drove it.
- **A high score on a messy-looking column deserves a second look.** Consistency
  is measured against the column's type, and a `string` column is scored on the
  share of values in its largest lexical class (numeric, date, boolean, text).
  A perfect score therefore means the column holds one kind of value — for a
  `string` column, ordinary text — not that the text is fit for your purpose. And
  the score is symmetric around a 50/50 mix: 20% junk and 80% junk both report
  80.
- **`data_type` alone does not tell you whether a column is uniform.** A column
  of names and a column that is 60% numbers are both `string`. The per-column
  evidence is `type_homogeneity` — counts of non-null values by lexical class —
  and `to_llm_context()` renders it as a `mixed types` flag once at least 5% of
  the values fall outside the dominant class:

  ```
  flags (1):
  - amount_eur: mixed types (60% numeric, 40% text)
  ```

  Report that mixture rather than the type. The counts come from the values the
  profiler retained, so on a large source they describe the 10k reservoir
  sample; the flag says `sampled N of M values` when that is the case, and
  summing the counts against `total_count - null_count` tells you directly.

- **A `string` column of `1.234,56` holds numbers dataprof did not read.**
  Decimal commas and digit grouping are not parsed, so such values are in no
  numeric statistic. `locale_number_count` counts them, and the
  `locale_numbers` finding and a `to_llm_context()` flag name the column
  once they are at least half of its text values. Report the column as
  unread numbers, and do not guess the convention: `1,234` is ambiguous.

- **A `nested` column was counted, not analyzed.** Structs, lists and maps
  report `total_count` and `null_count` only; the absent distinct count, stats
  and patterns mean "not analyzed", not "none found". Say that the column's
  contents were not profiled rather than reading the absences as findings.
  `report.quality_columns_without_value_checks` lists them, and the
  `to_llm_context()` caveat line names them next to the score: a 100 over
  such a report says nothing about what those columns hold.

Before interpreting a specific dimension, an approximate count, a detected
pattern, or a comparison, read [reference/interpretation.md](reference/interpretation.md).
It covers what each signal does and does not mean — including the ones that are
easy to report backwards, like validity on unpatterned columns.

## When the path came from a model or an end user

If the dataset path was chosen by an LLM or supplied by an untrusted caller —
rather than written by the developer — go through the guard instead of calling
`dp.profile()` directly. It resolves paths against a sandbox root, bounds the
work one call can do, and keeps file contents and host paths out of error
messages.

```python
from dataprof.agent import AgentGuard, SandboxPolicy

guard = AgentGuard(SandboxPolicy(roots=["/srv/data"]))
report = guard.profile("customers.csv")     # resolved under /srv/data
print(guard.llm_context(report))            # redacted by construction
```

`SandboxPolicy` bounds `max_file_bytes`, `max_rows`, `max_bytes`, and
`timeout_seconds`, and refuses symlink escape, network schemes, and raw samples
by default. Every rejection raises an `AgentSecurityError` subclass whose
message is safe to hand back to a model verbatim.

## Guardrails

- Prefer aggregates, schema summaries, and quality metrics over raw row dumps.
- Do not paste large raw datasets into the conversation.
- Do not infer data quality from the first few visible rows — that is what the
  profiler is for.
- State the source path, metrics requested, and any sampling or max-row limit.
- If the dataset may be sensitive, keep the work local and share only derived
  summaries.

## Reference

- `scripts/dp_context.py` — run it (see **Fast path**); `--help` lists the flags.
- [reference/api.md](reference/api.md) — the full agent-relevant API surface:
  every field on `ProfileReport`, `ColumnProfile`, `DataQualityMetrics`,
  and `Capabilities`; the `Profiler` builder; persistence;
  `SandboxPolicy` defaults.
- [reference/interpretation.md](reference/interpretation.md) — what each signal
  means and does not mean, dimension by dimension.
