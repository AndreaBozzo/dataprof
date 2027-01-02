# Examples Cookbook

Copy-pasteable recipes for common dataprof tasks, organized by interface.
These examples focus on the current Rust crate and Python package; pre-0.8 CLI
usage lives in the archived guide.

Recipes marked **0.14** need dataprof 0.14 or later.

## Python Recipes

### Basic file profiling

```python
import dataprof as dp

report = dp.profile("data.csv")
print(f"{report.rows} rows, {report.columns} columns")
print(report.explain())  # the columns that cost each quality dimension its points
```

### Access columns directly

```python
import dataprof as dp

report = dp.profile("data.csv")

# Dict-like access
col = report["age"]
print(f"mean={col.mean}, nulls={col.null_percentage}%")

# Check if a column exists
if "email" in report:
    print(f"email patterns: {report['email'].patterns}")

# Iterate column names
for name in report:
    print(name, report[name].data_type)
```

### Profile a pandas DataFrame

```python
import pandas as pd
import dataprof as dp

df = pd.read_csv("data.csv")
report = dp.profile(df)

for name in report:
    col = report[name]
    print(f"{col.name}: {col.data_type}, {col.null_percentage:.1f}% null")
```

Only `df.columns` are profiled; the index (including named indexes and
`MultiIndex`) is excluded. Call `df.reset_index()` first to profile index levels
as data.

### Profile ad-hoc notebook data

```python
import dataprof as dp

# Column-oriented scratch data, like pandas.DataFrame({...})
report = dp.profile({"age": [31, 42, 29], "city": ["Rome", "Milan", "Rome"]})

# Row-oriented records, common after API calls or lightweight transforms
report = dp.profile([
    {"age": 31, "city": "Rome"},
    {"age": 42, "city": "Milan"},
])

print(report.rows, report.columns, report["city"].unique_count)
```

### Profile in-memory file bytes

```python
import io
import dataprof as dp

csv_bytes = b"age,city\n31,Rome\n42,Milan\n"

# The sync byte path needs an explicit format because there is no filename.
report = dp.profile(io.BytesIO(csv_bytes), format="csv")
```

### Profile a Polars DataFrame

```python
import polars as pl
import dataprof as dp

df = pl.read_csv("data.csv")
report = dp.profile(df)
```

### Profile a PyArrow table

```python
import pyarrow.parquet as pq
import dataprof as dp

table = pq.read_table("data.parquet")
report = dp.profile(table)
```

### Profile a prefix of a large file

```python
import dataprof as dp

# The first 50,000 rows. The report records that the read stopped early.
report = dp.profile("huge.csv", max_rows=50_000)
print(f"Read {report.rows} rows, truncation: {report.truncation_reason}")
```

`sampling=` and `SamplingStrategy` were removed in 0.16: every strategy read
the whole file before sampling it. Use `max_rows` or a `StopCondition`.

### Early termination with stop conditions

```python
from dataprof import StopCondition

# Stop after 10k rows or 50 MB
stop = StopCondition.max_rows(10000) | StopCondition.max_bytes(50_000_000)
report = dp.profile("stream.csv", stop_condition=stop)
print(f"Truncated: {report.truncation_reason}")
```

### Selective profiling for speed

```python
# Compute only basic statistics, skip patterns and quality
report = dp.profile("huge.csv", metrics=["schema", "statistics"])

# Use the Profiler builder
report = (dp.Profiler()
          .metrics(["schema", "statistics"])
          .max_rows(10000)
          .profile("huge.csv"))
```

### Boolean Data Analysis

```python
report = dp.profile("data.csv")
active_col = report["is_active"]

if active_col.data_type == "boolean":
    print(f"True: {active_col.true_count} ({active_col.true_ratio:.1%})")
    print(f"False: {active_col.false_count}")
```

### Progress callbacks

```python
import dataprof as dp

def show_progress(event):
    if event.percentage is not None:
        print(f"\r{event.percentage:.0f}% ({event.rows_processed} rows)", end="")

report = dp.profile("large.csv", on_progress=show_progress)
print()  # newline after progress
```

### Selective quality dimensions

```python
# Only compute completeness and uniqueness (faster)
report = dp.profile("data.csv", quality_dimensions=["completeness", "uniqueness"])
print(report.quality.completeness)     # has data
print(report.quality.consistency)      # None (not requested)
```

### Quick pandas-like summary with describe()

```python
import dataprof as dp

report = dp.profile("data.csv")
print(report.describe())
#          col_a   col_b   col_c
# count    1000    1000    1000
# null%    0.0     2.1     0.0
# unique   45      800     3
# mean     34.5    None    None
# std      12.1    None    None
# ...
```

### Export to pandas, polars, or Arrow

```python
import dataprof as dp

report = dp.profile("data.csv")

# pandas DataFrame with all stats
df = report.to_dataframe()
print(df[["name", "data_type", "null_percentage", "mean", "std_dev"]])

# polars DataFrame (no pandas needed)
pl_df = report.to_polars()
high_null = pl_df.filter(pl.col("null_percentage") > 5.0)

# PyArrow Table (no pandas needed)
table = report.to_arrow()
```

### Save and reload reports

```python
import json
import dataprof as dp

report = dp.profile("data.csv")

# Save as JSON (full report)
report.save("report.json")

# Save column profiles as CSV (no extra deps)
report.save("profiles.csv")

# Save column profiles as Parquet (requires pyarrow)
report.save("profiles.parquet")

# Later: reload JSON and inspect
with open("report.json") as f:
    data = json.load(f)
print(data["execution"]["rows_processed"])
```

### Track quality over time

```python
from pathlib import Path
import pandas as pd
import dataprof as dp

files = sorted(Path("warehouse/daily/").glob("orders_*.csv"))
rows = [dp.profile(str(f)).quality_summary() for f in files]
history = pd.DataFrame(rows)
print(history[["source", "rows", "quality_score", "completeness"]])
```

### Async file profiling

```python
import asyncio
import dataprof as dp

async def main():
    report = await asyncio.to_thread(dp.profile, "data.csv", max_rows=10000)
    print(f"{report.rows} rows")

asyncio.run(main())
```

### URL profiling via HTTP client

```python
import dataprof as dp
import httpx

response = httpx.get("https://example.com/data.csv")
response.raise_for_status()
report = dp.profile(response.content, format="csv")
print(f"{report.rows} rows from remote source")
```

### Schema-only profile

```python
import dataprof as dp

report = dp.profile("data.csv", metrics=["schema"])
print(f"{report.rows} rows, {report.columns} columns")
for col in report.profiles:
    print(f"  {col.name}: {col.data_type}")
```

---

## Data Engineering Integration Recipes

### Validate incoming data in an ETL pipeline

```python
import sys
import dataprof as dp

report = dp.profile("s3_landing/orders_2024-03-17.csv")

result = report.check(
    min_rows=10,
    max_null_count={"order_id": 0},
    unique_columns=["order_id"],
    max_duplicate_rows=0,
    require_metrics=["quality"],
)
report.save("candidate.json")
for check in [*result.violations, *result.unevaluated]:
    print(check.code, check.column, check.observed, check.message)
print(result.verdict)
sys.exit({"pass": 0, "fail": 1, "inconclusive": 2}[result.verdict])
```

The gate retains missing or incomplete evidence as unevaluated. Only a pass
exits zero. For a shell job, `python -m dataprof.check` also returns `3` on an
argument, policy, input, baseline or output error.

### Checkpoint and volume changes

Compare against the last accepted report, then promote only a passing
candidate. One policy serves the first run too: `allow_missing_baseline`
(**0.14.1**) records the rules about change as `not_applicable` while no
baseline exists. The row-count rules below need **0.14** and measure changes as
percentages of the baseline's count.

```python
import os
from pathlib import Path
import dataprof as dp

baseline_path = Path("baseline.json")
candidate_path = Path("candidate.json")
report = dp.profile("orders.csv")
report.save(candidate_path)
# lexists: a dangling symlink is a broken baseline, so load() raises on it.
baseline = dp.ProfileReport.load(baseline_path) if os.path.lexists(baseline_path) else None
result = report.check(
    min_rows=1,
    max_null_count={"order_id": 0},
    baseline=baseline,
    allow_missing_baseline=True,
    max_null_percentage_increase={"*": 5},
    max_row_count_drop=10,
    max_row_count_growth=20,
    forbid_removed_columns=True,
)
print(result.verdict)
for check in result.violations:
    print(check.code, check.message)
for check in result.unevaluated:
    print(check.code, check.message, check.reason)
if result.passed:
    candidate_path.replace(baseline_path)
```

`definition_not_comparable` means an affected metric definition changed or
was not recorded. Review the reason before refreshing the baseline on purpose.
The [runnable checkpoint](../../python/examples/baseline_checkpoint.py) covers
older reports and schema changes too. `min_rows` gives an absolute floor;
relative row-count checks catch loss or growth even when null shares stay the
same. In CI, their flags are `--max-row-drop 10` and `--max-row-growth 20`,
and `--allow-missing-baseline --promote baseline.json` replaces the rename.

### Check a dlt load in local DuckDB

The [dlt checkpoint](../../examples/dlt_quality_checkpoint.py) appends
API-style JSON orders to a temporary DuckDB database. After each load it reads
back only that load's rows, filtered on dlt's `_dlt_load_id` and streamed in
chunks with `iter_arrow()`, so the check costs the size of the load, not of the
table. The rules live in [`dlt_orders_policy.json`](../../examples/dlt_orders_policy.json),
which both dlt scripts pass to `check(policy=...)`, the same strict loader as
`python -m dataprof.check --policy`: at least one row, no null or repeated order IDs,
and at most 25% fewer rows than the last accepted load. A passing load's report
is saved in the pipeline's working directory, next to dlt's own state, and
becomes the baseline for the next load. The demo runs in a temporary
directory, so each invocation starts without one; a real pipeline keeps its
working directory, and the report with it, between runs.

```bash
uv run examples/dlt_quality_checkpoint.py
uv run examples/dlt_quality_checkpoint.py --scenario short-load
uv run examples/dlt_quality_checkpoint.py --scenario empty-load
uv run examples/dlt_quality_checkpoint.py --scenario partial-scan
```

The healthy load exits `0`. The short load exits `1` because the row-count drop
violates the policy. The empty load exits `1` too: the source returned no rows,
so dlt made no load to read back, and the script checks zero rows against
`min_rows`. The partial scan exits `2` because it cannot establish the full row
count. Every nonzero exit stops downstream work. The checkpoint runs
after the load, so use a staging dataset if downstream publication depends on
the verdict. To keep a rejected batch out of DuckDB, see the
[pre-load checkpoint below](#gate-an-arrow-batch-before-loading-it-with-dlt).

Two rules need more than the load's own rows:

- **A stalled source** may send no rows at all, and then a date rule on the load
  has no newest date to read. Run `max_date_age` or `max_date_lag_increase` on
  the destination table's date column, on a schedule of its own:
  `dp.profile(table.select("updated_on").iter_arrow(chunk_size=50_000))`.
- **A `replace` table that stopped changing** still gets new `_dlt_load_id` and
  `_dlt_id` values on every load, so `max_unchanged_days` sees new content each
  time and passes, and a twice-loaded table hides its duplicate rows behind the
  same columns. Pass both names in `row_ignore_columns` (0.17+), for the
  baseline and for each new report. On an older version, leave them out in the
  relation's `select(...)`. `dp.profile(columns=...)` does not replace either: a
  report on a selection of columns cannot show that the whole content stayed the
  same, and the check is inconclusive.

The script uses Python 3.11–3.14 and pins dlt 1.33.0, which supports Python
3.10–3.14. Streaming `iter_arrow()` needs dataprof 0.16. The pipeline runs locally with telemetry disabled. The first `uv run`
may fetch Python and packages. With those cached, use `uv run --offline`.

For other pipeline frameworks, use the same pattern. Put generated input and
pinned framework dependencies in a single script with PEP 723 metadata, read
the loaded data through the framework's own API, and use its normal failure
mechanism for a failed check. Document how inconclusive evidence affects the
run and smoke-test the script in CI with isolated framework dependencies.

### Gate an Arrow batch before loading it with dlt

The [pre-load checkpoint](../../examples/dlt_preload_checkpoint.py) wraps a
paginated source as a dlt resource that yields one Arrow table per page.
dataprof profiles the pages as one stream (`dp.profile(pages)`), checks them
against the shared policy file and the last accepted batch, and only a pass
calls `pipeline.run()` with the same pages. The accepted report is kept in the
pipeline's working directory.

```bash
uv run examples/dlt_preload_checkpoint.py
uv run examples/dlt_preload_checkpoint.py --scenario short-batch
uv run examples/dlt_preload_checkpoint.py --scenario partial-scan
```

The healthy batch exits `0` and replaces the orders in `staging.orders`. The
short batch exits `1` for violating the row-count limit. The partial scan
exits `2` because it cannot establish the full row count. Both nonzero exits
leave the previous orders in DuckDB. The script reads the table back and
prints the order IDs so you can see which batch reached it.

This example pins dlt 1.33.0, uses Python 3.11–3.14 and needs dataprof 0.16
to profile the pages directly. It runs locally with
telemetry disabled. Once the interpreter and packages are cached, run it with
`uv run --offline`.

### Block a Dagster asset on a failed check

The [Dagster example](../../examples/dagster_blocking_check.py) turns a verdict
into a [blocking asset check](https://docs.dagster.io/guides/test/asset-checks).
The check profiles the staged file and returns:

```python
return dg.AssetCheckResult(
    passed=result.verdict == "pass",
    severity=dg.AssetCheckSeverity.ERROR,
    metadata={"verdict": result.verdict, "rows_profiled": report.rows},
)
```

With `blocking=True` on the check, Dagster skips the downstream asset for `fail`
and for `inconclusive`. The metadata keeps the two apart.

```bash
uv run examples/dagster_blocking_check.py
uv run examples/dagster_blocking_check.py --scenario missing-customer
uv run examples/dagster_blocking_check.py --scenario partial-scan
```

The scenarios exit `0`, `1` and `2`. Both nonzero exits leave the previously
published orders in place. Dagster logs a stack trace for a check that blocks;
the verdict follows it. The example pins Dagster 1.13.35, uses Python 3.11–3.14
and runs in one process with telemetry disabled.

### Check a Sling extract before loading it

The [Sling example](../../examples/sling_staged_check.py) extracts a table to
Parquet, checks the file, and loads that same file on a pass. Extracting once
matters: reading the source again for the load could bring in rows that were
never checked.

```bash
uv run examples/sling_staged_check.py
uv run examples/sling_staged_check.py --scenario missing-customer
uv run examples/sling_staged_check.py --scenario partial-scan
```

The scenarios and exit codes match the Dagster example. The `sling` package is
licensed under GPL-3.0 and downloads its command-line binary, and a DuckDB one,
on first use, so the first run needs a network connection.

### Check an Iceberg snapshot

[PyIceberg](https://py.iceberg.apache.org/) scans a table as an Arrow reader.
Name the snapshot in both places, so the report says which one it describes:

```python
import dataprof as dp
from pyiceberg.catalog import load_catalog

table = load_catalog("local").load_table("sales.orders")
snapshot = table.current_snapshot().snapshot_id
report = dp.profile(
    table.scan(snapshot_id=snapshot).to_arrow_batch_reader(),
    source_version=str(snapshot),
)
result = report.check(min_rows=1, max_null_count={"order_id": 0})
print(result.verdict)
```

A table without snapshots has no data yet, and `current_snapshot()` returns
`None`. For Delta Lake, see
[`source_version` in the Python guide](../python/README.md).

### Check a Hugging Face dataset

A [`datasets`](https://huggingface.co/docs/datasets) dataset yields one dict per
row. Ask for Arrow batches instead, and dataprof streams them:

```python
import dataprof as dp
from datasets import load_dataset

ds = load_dataset("csv", data_files="train.csv", split="train")
report = dp.profile(ds.with_format("arrow").iter(batch_size=1000))
result = report.check(min_rows=1, max_null_count={"label": 0}, max_duplicate_rows=0)
print(result.verdict)
```

This works for `streaming=True` too. Token lists such as `input_ids` can stay
in the batches. They profile as `nested` and contribute to duplicate row checks.
For checks specific to training data, see
[gate a training set](#gate-a-training-set-before-a-training-run).

### Freshness and missing days

These rules need **0.14**. This example fixes the clock so its result does not
depend on when you run it:

```python
import dataprof as dp

report = dp.profile(
    {"published_at": ["2026-06-01", "2026-06-02", "2026-06-10"]},
    reference_date="2026-06-10",
)
result = report.check(
    max_date_age={"published_at": 3},
    max_date_gap={"published_at": 1},
)
for check in result:
    print(check.code, check.status, check.observed)
# max_date_age passed 0
# max_date_gap failed 8
```

`max_date_age` reads the newest date against the report's recorded reference
date. `max_date_gap` reads the largest gap between consecutive distinct UTC
days, in calendar days. A contiguous daily column has
a gap of `1`. Under `full_source`, a partial scan leaves the gap rule
inconclusive because unread rows could fill or extend a gap.

Inferred date columns contribute to timeliness automatically. For explicit
roles and a start/end relation, pass hints when profiling:

```python
report = dp.profile(
    "contracts.csv",
    temporal_columns=["reviewed_at"],
    temporal_pairs=[("valid_from", "valid_until")],
    reference_date="2026-06-10",
)
print(report.quality.timeliness)
```

`temporal_violations` counts compared rows whose start follows their end.
Without `reference_date`, profiling uses the run's UTC day and records it in
`quality.timeliness["clock"]`. For baseline score comparisons, use the same
fixed date on both runs or `timeliness_clock="rolling"` for two rolling clocks.
The CLI offers `--max-date-age published_at=3` and
`--max-date-gap published_at=1`. To measure timeliness at the batch date and
include a column in staleness checks, pass `--reference-date 2026-06-10` and
`--temporal-column reviewed_at`. Use `--temporal-pair valid_from,valid_until`
for a declared start/end pair.

For feeds with a normal publication lag, size `max_date_age` to the source's
usual lag plus its refresh cadence, and pair it with `forbid_date_regression`
(`--forbid-date-regression published_at`) against a rolling baseline to catch a
newest date that moves backwards inside that window:

```python
result = report.check(
    baseline=baseline,
    max_date_age={"published_at": 14},
    forbid_date_regression=["published_at"],
)
```

### Value bounds (catching sentinel values)

A feed column whose missing values arrive as `-999.99` stays non-null and
numeric, so null and schema checks pass it. Bound the column directly with
`min_value` and `max_value`:

```python
import dataprof as dp

report = dp.profile(
    {
        "date": ["2025-01-17", "2025-01-18", "2025-01-19"],
        "value": [425.12, -999.99, 426.05],
    }
)
result = report.check(min_value={"value": 0}, max_value={"value": 1000})
for check in result:
    print(check.code, check.status, check.observed)
# min_value failed -999.99
# max_value passed 426.05
```

Bounds are inclusive. A value witnessed outside a bound fails even on a sampled
or truncated scan, because unread rows cannot retract it; a value within the
bound needs `invalid_count == 0` under either scope and a complete scan under
`full_source`. If non-null values failed to parse as numbers and were excluded
from the numeric statistics (such as `47.385.107` or `-999,99` with a decimal
comma), a bound within the parsed extremes is `not_assessed` rather than a pass
and names the excluded count. Integer and decimal columns compare their exact
extremes (`stats.exact`); float columns compare at the 4-decimal precision the
report serializes (so `-0.00001` shows as `0.0` and passes
`min_value={"value": 0}`). Dates are out of scope here (`max_date_age` and
`max_date_gap` cover date columns). Pair with `max_invalid_count` to fail
explicitly on unparsed values. On
the command line, pass `--min-value value=0 --max-value value=1000` and
`--max-invalid-count value=0` (or `min_value` / `max_value` /
`max_invalid_count` in a policy file).

### Column type contracts

To fail when a column's inferred type drifts from what downstream code expects,
declare `column_types` directly (no baseline needed):

```python
import dataprof as dp

report = dp.profile({"id": [1, 2, 3], "amount": ["10.50", "pending", "25.00"]})
result = report.check(column_types={"id": "integer", "amount": "float"})
for check in result:
    print(check.code, check.column, check.status, check.observed)
# column_type amount failed string
# column_type id passed integer
```

Valid type names are `"string"`, `"identifier"`, `"integer"`, `"float"`,
`"date"`, `"boolean"`, and `"nested"`. A declared `"string"` also accepts an
`"identifier"`, while `"identifier"` requires `"identifier"` exactly.
An all-null column is `not_assessed` because it establishes no type. On a
partial scan under `full_source`, a declared non-text Arrow, Parquet, or pandas
column still decides, whereas a text-inferred column is `evidence_incomplete`.
On the command line, pass `--column-type id=integer --column-type amount=float`
(or `column_types` in a policy file).
Use `--identifier-column id --column-type id=identifier` to declare and check
the identifier type.

### Whole-row duplicates and unique keys

In **0.14**, the whole-row tracker can keep a larger exact set. This does not
raise the separate per-column distinct-count limit.

```python
import dataprof as dp

report = dp.profile(
    "orders.csv",
    identifier_columns=["order_id"],
    duplicate_rows_exact_limit=2_000_000,
)
result = report.check(
    max_duplicate_rows=0,
    unique_columns=["order_id"],
    max_null_count={"order_id": 0},
    forbid_findings=["key_duplicates"],
)
print(result.verdict)
print(report.quality.uniqueness)
```

`max_duplicate_rows` compares complete rows; `unique_columns` checks repeated
non-null values in each named column, even when another column differs.
`identifier_columns` selects the first present key for the uniqueness score
and the `key_duplicates` finding. `forbid_findings` lets a detected finding fail
the gate. The example names the key in both places to show the two APIs; the
direct uniqueness rule suffices to enforce the key.

The row tracker defaults to 1,000,000 distinct rows and can estimate earlier
under memory pressure. An explicit `duplicate_rows_exact_limit` retains its
set even past the memory budget, at about 10 to 20 bytes per distinct row.
Read `duplicate_rows_approximate` in the uniqueness metrics. Estimated counts
leave `max_duplicate_rows` unevaluated. A per-column estimated distinct count,
marked `unique_count_is_approximate`, leaves `unique_columns` unevaluated too.
Both rules apply under either scope.

```bash
python -m dataprof.check orders.csv --unique-column order_id \
  --max-null-count order_id=0 --max-duplicate-rows 0 \
  --duplicate-rows-exact-limit 2000000
```

For order lines, profile the pair and require that each tuple occur once.

```python
import dataprof as dp

key = ["order_id", "line_no"]
report = dp.profile_file("order_lines.csv", unique_keys=[key])
result = report.check(unique_columns=[key])
print(result.verdict)
```

The CLI requests the group when it profiles each file.

```bash
python -m dataprof.check order_lines.csv --unique-key order_id,line_no
```

The [Rust gate example](../../examples/etl_quality_gate.rs) shows the same
flow with `QualityPolicy::unique_keys` and `Profiler::unique_keys_from_policy`.

### Gate a training set before a training run

A training set fails in the same ways as any other load: a missing label, a
repeated example, a stale extract. One more failure is specific to models:
a feature recorded after the label it predicts. The rules below catch all of
them with the gate you already use for pipelines.

```python
import dataprof as dp

key = ["user_id", "event_date"]
report = dp.profile(
    "train.csv",
    unique_keys=[key],
    temporal_pairs=[("feature_time", "label_time")],
)
result = report.check(
    min_rows=1,
    max_null_count={"user_id": 0, "event_date": 0, "label": 0},
    max_duplicate_rows=0,
    unique_columns=[key],
    forbid_findings=["temporal_order_violations"],
)
print(result.verdict)
for check in result.violations:
    print(check.code, check.message)
```

`temporal_pairs` declares that `feature_time` must not fall after
`label_time` in the same row; a row where it does raises the
`temporal_order_violations` finding, and `forbid_findings` turns that into a
failure. `unique_columns=[key]` fails on any repeated `(user_id, event_date)`
pair. To catch a set that shrank or lost a column since the last accepted run,
add the baseline rules from
[checkpoint and volume changes](#checkpoint-and-volume-changes).

A training set and its test set must not share examples. Check each set on
its own first, then profile the union of their key columns: a repeat in the
union is then a key that occurs in both.

```python
import pandas as pd

train = pd.read_csv("train.csv")
test = pd.read_csv("test.csv")
both = pd.concat([train[key], test[key]], ignore_index=True)
overlap = dp.profile(both, unique_keys=[key]).check(unique_columns=[key])
print(overlap.verdict)
for check in overlap.violations:
    print(check.key["repeats"]["sample_repeated_keys"])
```

This loads both key columns into memory. A check that compares two sources
without the union is tracked in
[issue 1417](https://github.com/AndreaBozzo/dataprof/issues/1417).

### Inspect schema drift and declared decimals

`forbid_removed_columns=True` rejects a removed column against a baseline.
Retyping is reported as a diagnostic; it does not itself fail a gate.

```python
import dataprof as dp

baseline = dp.ProfileReport.load("baseline.json")
report = dp.profile("orders.csv")
print(baseline.compare(report)["schema"])
result = report.check(baseline=baseline, forbid_removed_columns=True)
print(result.baseline["diagnostics"])
```

In **0.14**, `native_type` records the source's declaration independently of
the inferred `data_type`. Arrow and Parquet decimals and database
`NUMERIC` / `DECIMAL` columns are read from their decimal digits. Declared
decimal columns remain decimal-aware when the statistics pack is omitted.
For example, with pyarrow installed:

```python
from decimal import Decimal
import pyarrow as pa
import dataprof as dp

table = pa.table({
    "amount": pa.array([Decimal("10.25"), Decimal("20.50")], type=pa.decimal128(12, 2)),
})
report = dp.profile(table, metrics=["quality"])
print(report["amount"].native_type)
# {'name': 'decimal128(12, 2)', 'system': 'arrow'}
```

`native_type` is absent for CSV, JSON and JSONL, which provide no
usable declared type to the profiler. A pandas `object` column does not declare
a decimal type; use an Arrow decimal dtype when that declaration matters.

### Per-column outlier triage

The global `accuracy.outlier_ratio` tells you *something* is suspicious, but
per-column `outlier_count` tells you *where* to look.

```python
import dataprof as dp

report = dp.profile("sensor_readings.csv")

# Surface the worst offenders
suspicious = sorted(
    (
        (name, report[name].outlier_count, report[name].min, report[name].max)
        for name in report
        if report[name].outlier_count
    ),
    key=lambda row: row[1],
    reverse=True,
)

for name, n_outliers, lo, hi in suspicious[:5]:
    print(f"{name:30} {n_outliers:>4} outliers  range=[{lo}, {hi}]")
```

### Domain hints for IDs and positive values

```python
report = dp.profile(
    "orders.csv",
    identifier_columns=["order_id", "customer_id"],
    positive_columns=["total_amount"],
)

assert report["order_id"].data_type == "identifier"
if report.quality and report.quality.accuracy:
    print(report.quality.accuracy["negative_values_in_positive"])
```

### Serialize a single column

For piping individual column profiles into Airflow XCom, Prometheus, a
warehouse, etc., without dragging the whole report along:

```python
import json
import dataprof as dp

report = dp.profile("data.csv")
payload = next(c for c in report.to_dict()["columns"] if c["name"] == "amount")
print(json.dumps(payload, indent=2))
```

### Profile before and after a cleaning step

```python
import pandas as pd
import dataprof as dp

df = pd.read_csv("raw_transactions.csv")
raw = dp.profile(df, name="raw_transactions")

# Standard cleaning
df = df.dropna(subset=["account_id", "amount"])
df = df.drop_duplicates(subset=["txn_id"])
df["amount"] = df["amount"].clip(lower=0)
df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")

clean = dp.profile(df, name="clean_transactions")

print(f"Before: {raw.quality_score:.2f}  After: {clean.quality_score:.2f}")
print(f"Rows: {raw.rows} -> {clean.rows} ({raw.rows - clean.rows} dropped)")
```

### Catch a key column that collapses to a few values

```python
import dataprof as dp

baseline = dp.ProfileReport.load("quality/baseline.json")  # last accepted run
today = dp.profile("landing/orders.csv", identifier_columns=["order_id"])

result = today.check(
    min_quality_score=85,
    max_null_percentage={"customer_id": 5},
    baseline=baseline,
    # Fails when the distinct count fell by more than 10% of the baseline's
    # and its share of the non-null values fell as far (0.14+).
    max_distinct_drop={"customer_id": 10},
)
print(result.verdict)
for check in result.violations:
    if check.code == "max_distinct_drop":
        print(check.column, check.baseline["observed"], "->", check.observed)
    else:
        print(check.code, check.column, check.observed)
```

A broken join that fills `customer_id` with one default value leaves the score
and the null counts as they were. Only the distinct count moves, from 40 to 1
in the runnable version, [`key_collapse_gate.py`](../../python/examples/key_collapse_gate.py).
A smaller extract with the same share of distinct values passes.

### Monitor table quality across multiple CSVs

```python
from pathlib import Path
import dataprof as dp

files = sorted(Path("warehouse/daily/").glob("orders_*.csv"))
for f in files:
    r = dp.profile(str(f), quality_dimensions=["completeness", "uniqueness"])
    completeness = r.quality.completeness
    uniqueness = r.quality.uniqueness
    print(f"{f.name:40s}  rows={r.rows:>8d}  "
          f"complete={completeness['complete_records_ratio']:.1f}%  "
          f"dupes={uniqueness['duplicate_rows']}")
```

### Profile a Polars DataFrame from a Parquet source

```python
import polars as pl
import dataprof as dp

df = pl.scan_parquet("events/*.parquet").collect()
report = dp.profile(df)

# Turn the profile into a Polars DataFrame natively
profile_df = report.to_polars()
problematic = profile_df.filter(pl.col("null_percentage") > 5.0)
print(f"{len(problematic)} columns with >5% nulls:")
print(problematic.select(["name", "null_percentage", "unique_count"]))
```

### Profile NumPy feature matrices via pandas

Skewness and excess kurtosis use the adjusted sample estimators from pandas.
They require at least three and four numeric values respectively; a constant
column reports zero. The skewness threshold below uses that convention.

```python
import numpy as np
import pandas as pd
import dataprof as dp

X_train = np.load("features/X_train.npy")
feature_names = [f"feat_{i}" for i in range(X_train.shape[1])]

df = pd.DataFrame(X_train, columns=feature_names)
report = dp.profile(df, name="X_train")

# Check for ML-readiness issues
for name in report:
    col = report[name]
    issues = []
    if col.null_count > 0:
        issues.append(f"{col.null_percentage:.1f}% null")
    if col.std_dev is not None and col.std_dev == 0:
        issues.append("zero variance")
    if col.skewness is not None and abs(col.skewness) > 2:
        issues.append(f"skew={col.skewness:.1f}")
    if issues:
        print(f"  {col.name}: {', '.join(issues)}")
```

### Profile a PyArrow table (zero-copy from Parquet)

```python
import pyarrow.parquet as pq
import dataprof as dp

table = pq.read_table("events.parquet")
report = dp.profile(table)
print(f"{report.rows} rows, {report.columns} columns, {report.execution_time_ms}ms")
```

### Async profiling in a FastAPI endpoint

```python
import asyncio
from fastapi import FastAPI, UploadFile
import dataprof as dp

app = FastAPI()

@app.post("/profile")
async def profile_upload(file: UploadFile):
    data = await file.read()
    fmt = "csv" if file.filename.endswith(".csv") else "json"
    report = await asyncio.to_thread(dp.profile, data, format=fmt, max_rows=100_000)
    return {
        "rows": report.rows,
        "columns": report.columns,
        "quality_score": report.quality_score,
        "column_profiles": report.to_dict()["columns"],
    }
```

---

## Rust Recipes

The synchronous snippets go inside
`fn main() -> Result<(), dataprof::DataProfilerError>`, before its final `Ok(())`.

### Basic file profiling

```rust
use dataprof::Profiler;

let report = Profiler::new().analyze_file("data.csv")?;
println!("Rows: {}", report.execution.rows_processed);
println!("Columns: {}", report.execution.columns_detected);
```

### Streaming with stop conditions

```rust
use dataprof::{Profiler, StopCondition};

let report = Profiler::new()
    .stop_when(StopCondition::MaxRows(50_000))
    .analyze_file("huge.csv")?;

println!("Exhausted: {}", report.execution.source_exhausted);
println!("Truncation: {:?}", report.execution.truncation_reason);
```

### Custom CSV configuration

```rust
use dataprof::Profiler;

let report = Profiler::new()
    .csv_delimiter(b';')
    .csv_flexible(true)
    .analyze_file("european_data.csv")?;
```

### Memory limits

```rust
use dataprof::Profiler;

let report = Profiler::new()
    .memory_limit_mb(256)
    .analyze_file("data.csv")?;
```

### Progress callbacks

```rust
use dataprof::{Profiler, ProgressSink, ProgressEvent};
use std::sync::Arc;

let report = Profiler::new()
    .progress_sink(ProgressSink::Callback(Arc::new(|event: ProgressEvent| {
        if let ProgressEvent::ChunkProcessed { rows_processed, percentage, .. } = event {
            if let Some(pct) = percentage {
                println!("{:.0}% ({} rows)", pct, rows_processed);
            }
        }
    })))
    .analyze_file("data.csv")?;
```

### Selective quality dimensions

```rust
use dataprof::{Profiler, QualityDimension};

let report = Profiler::new()
    .quality_dimensions(vec![
        QualityDimension::Completeness,
        QualityDimension::Uniqueness,
    ])
    .analyze_file("data.csv")?;
```

### Schema-only profile

```rust
use dataprof::{MetricPack, Profiler};

let report = Profiler::new()
    .metric_packs(vec![MetricPack::Schema])
    .analyze_file("data.csv")?;
println!("{} rows", report.execution.rows_processed);
for col in &report.column_profiles {
    println!("{}: {:?}", col.name, col.data_type);
}
```

### One-liner quality check

```rust
use dataprof::quick_quality_check;

// `None` when nothing was assessable, such as a header-only CSV.
match quick_quality_check("data.csv")? {
    Some(score) => println!("Quality: {score:.1}%"),
    None => println!("Quality: not assessed"),
}
```
