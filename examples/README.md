# Examples

Every scenario generates its dataset in a temporary directory. Where both
languages are listed, the examples profile the same data and agree on the
numbers they print in common. The baseline checkpoint also reads a report
written by an older release. The dlt, Dagster and Sling examples use separate
script environments.

## The scenarios

### 1. Messy CSV inspection

Rust and Python.

An `orders.csv` file arrives. Is `order_id` really unique? Is `customer_email`
populated? Why are the finance team's totals wrong? One pass answers all three:
null-heavy columns, a duplicated key, a negative amount in a positive-only column,
a cell that does not match its column's type, and PII that gets *flagged* but
never printed. The Python example also prints `quality_summary()`.

```bash
cargo run --example messy_csv_inspection
uv run --no-sync python python/examples/messy_csv_inspection.py
```

### 2. ETL quality gate

Rust and Python.

A daily drop lands in a staging bucket. Stop the bad file before it reaches the
warehouse, and put the reason in the log. The policy is declared as data — a
minimum quality score, per-column null allowances, no duplicate rows, and the
metrics that must have been analyzed at all — and evaluating it returns a
structured result rather than printing or exiting, so it composes into Airflow,
Dagster, or a shell script.

Watch the fourth drop: it is the third one read under a row cap, so the scan
never reaches the duplicate. The verdict is `inconclusive`, not `pass`. A clean
prefix is not a clean source, and a gate that cannot tell should not say yes.

Both examples profile four drops and print all three verdicts, so they exit 0.
A real gate would exit non-zero on anything but a pass.

```bash
cargo run --example etl_quality_gate
uv run --no-sync python python/examples/etl_quality_gate.py
```

#### Check a file before publishing it in CI

Add these steps after your extract creates `orders.csv` and before the step
that publishes it. This recipe uses the published 0.16.0 wheel and absolute
checks: the file must have at least one row, both named columns must exist,
and `customer_id` must have no nulls. Choose columns and limits with the feed's
owner. For Parquet, replace `orders.csv` with `orders.parquet`.

```yaml
      - uses: actions/setup-python@v7
        with:
          python-version: '3.12'
      - run: |
          python -m pip install --only-binary=:all: dataprof==0.16.0
      - name: Check the extracted file
        shell: bash
        run: |
          mkdir -p quality-evidence
          python -m dataprof.check orders.csv \
            --min-rows 1 \
            --require-column order_id --require-column customer_id \
            --max-null-count customer_id=0 --scope full_source \
            --report quality-evidence/profile.json --json \
            > quality-evidence/verdict.json
      - uses: actions/upload-artifact@v7
        if: always()
        with:
          name: quality-evidence
          path: quality-evidence/
      # Put your publish step here, with its default success() condition.
```

The check is the last command in its step, so its exit code reaches the job:
`0` passes, `1` rejects a batch, `2` is inconclusive, and `3` means the check
could not run or write its output. Every nonzero result blocks publication.
Keep the publish step's default condition and omit `continue-on-error` on the
check. The artifact step runs after a rejection and retains both the full
profile and JSON verdict; on an execution error, a profile may be absent and
the JSON contains an error object. A runner or interpreter failure may leave
no JSON. The step log remains the evidence in that case.

Try the same command locally in a fresh virtual environment, outside a
dataprof development checkout:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --only-binary=:all: dataprof==0.16.0
printf 'order_id,customer_id\n1,C001\n2,C002\n' > orders.csv
mkdir -p quality-evidence
python -m dataprof.check orders.csv \
  --min-rows 1 \
  --require-column order_id --require-column customer_id \
  --max-null-count customer_id=0 --scope full_source \
  --report quality-evidence/profile.json --json \
  > quality-evidence/verdict.json
```

This exits `0`. To simulate a rejected delivery, replace `C002` with an empty
cell and rerun the check: it exits `1` with a `max_null_count` violation and
writes both files. Save evidence per run, since the paths above are overwritten.
For a percentage allowance, use `--max-null customer_id=5`; the count rule
above enforces an exact zero at any row count.

The same gate as one step of
[dataprof-action](https://github.com/AndreaBozzo/dataprof-action), which
installs the wheel itself and writes the verdict and each check to the job
summary:

```yaml
      - uses: AndreaBozzo/dataprof-action@v2
        with:
          file: orders.csv
          policy: |
            {"min_rows": 1, "require_columns": ["order_id", "customer_id"],
             "max_null_count": {"customer_id": 0}}
          scope: full_source
          export-json-path: quality-evidence/verdict.json
          python-version: '3.12'
```

### 3. Before/after cleaning comparison

Rust and Python. Python uses `report.compare()` and Rust uses `ReportDelta::between`.

You wrote a cleaning script. Did it help? Profile the raw file, persist that
report as JSON, profile the cleaned file, and diff the two. The saved baseline is
the point: weeks later you can still answer "what did this data look like when we
onboarded it?" without keeping the raw file around.

Compare the overall score and per-column null changes, then inspect the explicit
checks for duplicated identifiers, negative prices, and missing email.

```bash
cargo run --example before_after_cleaning
uv run --no-sync python python/examples/before_after_cleaning.py
```

### 4. Baseline checkpoint

Rust and Python.

The same daily drop, now judged against the last report the pipeline accepted
as well as against absolute thresholds. Absolute limits catch a broken file;
only a comparison catches a slow slide, such as a key column going from 0% to
15% empty under a 20% limit. Each run writes `candidate.json` whatever the
verdict. On a pass the checkpoint also replaces `baseline.json` atomically.

Seven drops cover the cases a pipeline meets:

1. a broken first drop, which must not become the baseline;
2. the first clean drop creates the baseline. The change rules are reported
   as `not_applicable` and the absolute rules decide the verdict;
3. a clean drop judged against it;
4. the slow slide, which fails only the rules about change;
5. a new column: the score now measures a different column set, so its rule is
   unevaluated (`schema_changed`) and the run is inconclusive, until a person
   accepts the new shape and refreshes the baseline on purpose;
6. a run that did not analyze quality, whose score rules are unevaluated rather
   than passing;
7. a baseline written by 0.12.0, committed in `python/examples/data/`: the data
   has not changed, yet each rule about change is unevaluated
   (`definition_not_comparable`), because that release did not record how it
   read null markers.

```bash
cargo run --example baseline_checkpoint
uv run --no-sync python python/examples/baseline_checkpoint.py
```

#### The same checkpoint as a CI job

In a pipeline with persistent state, set `promote` to the baseline path, and a
pass replaces it as the examples' rename does. For a baseline kept in a
repository, the job below
publishes `accepted.json` only on a pass. To refresh the baseline, download
that file and commit it as `quality/baseline.json` in a pull request.

Save this policy as `quality/policy.json`. Its change rules apply once the
first baseline has been committed.

```json
{
  "min_rows": 1,
  "min_quality_score": 85,
  "max_quality_score_drop": 2,
  "max_null_percentage_increase": {"*": 5},
  "forbid_removed_columns": true,
  "allow_missing_baseline": true,
  "promote": "accepted.json"
}
```

```yaml
name: Data quality
on:
  schedule:
    - cron: '0 6 * * *'
  workflow_dispatch:
jobs:
  checkpoint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7.0.1
        with:
          persist-credentials: false
      - uses: actions/setup-python@v7
        with:
          python-version: '3.12'
      - run: python -m pip install 'dataprof>=0.14.1'
      - run: ./fetch_drop.sh orders.csv  # your extract step
      - name: Check against the accepted baseline
        run: |
          python -m dataprof.check orders.csv --policy quality/policy.json \
            --baseline quality/baseline.json --report candidate.json --json > verdict.json
      - uses: actions/upload-artifact@v7
        if: always()
        with:
          name: quality-evidence
          path: |
            verdict.json
            candidate.json
            accepted.json
```

The rules about change need dataprof 0.13 or later, and the row count
rules `--max-row-drop 10` and `--max-row-growth 10` need 0.14: they fail a drop
that lost rows but kept every share, such as a truncated extract, and one
that gained too many, such as a file published twice. A fixed `--min-rows`
low enough for a quiet day misses both.
`quality/policy.json` holds both kinds of rule, with the same keys as
`check()`; the policy above is the example's `POLICY` dictionary written as
JSON, with `allow_missing_baseline` and `promote` added, since the example
passes the first as a keyword and promotes by renaming. The step exits 0 on a
pass, 1 on a fail and 2 when inconclusive, so the job
fails on anything but a pass and still uploads its evidence.

With [dataprof-action](https://github.com/AndreaBozzo/dataprof-action), the
install and check steps become one step that also writes a job summary and
step outputs such as `verdict` and `violations-count`:

```yaml
      - id: gate
        uses: AndreaBozzo/dataprof-action@v2
        with:
          file: orders.csv
          policy: quality/policy.json
          baseline: quality/baseline.json
          export-json-path: verdict.json
          python-version: '3.12'
```

The policy file above already sets `promote` and `allow_missing_baseline`, so
the step needs nothing else. The policy can also go inline as JSON, so the
workflow needs no `quality/policy.json`.

For a full pipeline around the same idea, with dlt loading into DuckDB and a
batch published only when accepted, see
[dataprof-pipeline-reference](https://github.com/AndreaBozzo/dataprof-pipeline-reference).

### 5. Key column collapse

Rust and Python.

An orders extract is joined to a customer table before it lands. One day the
join breaks and every order gets the same default customer. Nothing is null,
nothing is duplicated and the quality score stays at 100, so the usual limits
pass. Only the number of distinct customers gives it away, from 40 to 1.

`max_distinct_drop` judges that count against the last accepted report. It
fails only when the count fell past the allowance and its share of the non-null
values fell as far, so a quiet day with half the rows and half the customers
passes, and so does a busier one. The example runs Tuesday and Wednesday (both
pass), then Thursday with the broken join (fail), then Thursday again without
the rule to show every other check passing. Each report carries a
`source_version`, which the gate result echoes back to say which two extracts it
compared. The rule needs dataprof 0.14 or later.

```bash
cargo run --example key_collapse_gate
uv run --no-sync python python/examples/key_collapse_gate.py
```

### 6. Freshness guardrail

Rust and Python. A daily export keeps succeeding after new rows stop arriving.
Declare `received_at` as a temporal column to check the arrival timestamps
written as `dd/mm/yyyy hh:mm`. Each drop uses a fixed `reference_date`. The
stalled drop fails `max_date_age` at one day old. Its history still passes
`max_date_gap` because there are no missing days between recorded arrivals.

```bash
cargo run --example freshness_guardrail
uv run --no-sync python python/examples/freshness_guardrail.py
```

### 7. dlt post-load checkpoint

Python. After each load, stream only that load's rows out of DuckDB
(`_dlt_load_id`, `iter_arrow`) and check them against a policy file and the last
accepted load.

```bash
uv run examples/dlt_quality_checkpoint.py
```

### 8. dlt pre-load checkpoint

Python. Profile a resource's Arrow pages as one stream and check them against
the same policy file and the last accepted batch; only a pass reaches DuckDB.

```bash
uv run examples/dlt_preload_checkpoint.py
```

### 9. Dagster blocking check

Python. An asset stages a Parquet file and a blocking asset check profiles it.
The asset that publishes the file runs only when the verdict is `pass`; the
verdict and the reasons are metadata on the check result.

```bash
uv run examples/dagster_blocking_check.py
```

### 10. Sling staged check

Python. Sling extracts a table to Parquet, dataprof checks that file, and Sling
loads the same file into DuckDB only on a pass.

```bash
uv run examples/sling_staged_check.py
```

### 11. Gate data that never becomes a file

Rust.

Orders arrive as CSV text from a reader, then as Arrow record batches. Each
route ends in the same policy and reaches all three verdicts: a clean drop
passes, a lost order id fails, and the same drop read under a row cap is
`inconclusive`. A batch that fails gives an error and no report.

```bash
cargo run --example in_memory_gate
```

## Running them

### More checks in 0.14

The cookbook covers these checks, added in 0.14:

| Requirement | API and recipe |
|---|---|
| A newest date no more than three days old | `max_date_age={"published_at": 3}` in [freshness and missing days](../docs/guides/examples.md#freshness-and-missing-days); `reference_date=` fixes the clock |
| No missing period inside a daily range | `max_date_gap={"published_at": 1}` in the same recipe; it reads the largest gap between consecutive distinct days |
| Row loss or growth against the accepted run | `max_row_count_drop` and `max_row_count_growth` in [checkpoint and volume changes](../docs/guides/examples.md#checkpoint-and-volume-changes); `min_rows` sets an absolute floor |
| Repeated keys | `--unique-column order_id` or `--unique-key order_id,line_no` in CI. The [Rust ETL gate](etl_quality_gate.rs) checks a pair and prints repeat evidence. See [whole-row duplicates and unique keys](../docs/guides/examples.md#whole-row-duplicates-and-unique-keys). |
| Exact whole-row duplicate counts on larger sources | `duplicate_rows_exact_limit` in the same recipe; the default is 1,000,000 distinct rows, or fewer under memory pressure, and an explicit limit retains the set even past the memory budget |
| Removed or retyped columns | `forbid_removed_columns` rejects removals; `compare()` and baseline diagnostics report inferred type changes without rejecting them on their own, in [schema drift and declared decimals](../docs/guides/examples.md#inspect-schema-drift-and-declared-decimals) |
| A finding that should reject the batch | `forbid_findings=["key_duplicates"]` in the key recipe; `identifier_columns` supplies the key for that finding |
| A training set with a missing label, a repeated example, a feature recorded after its label, or examples shared with the test set | [gate a training set before a training run](../docs/guides/examples.md#gate-a-training-set-before-a-training-run) |

### Setup

The Rust examples use the default features.

```bash
cargo run --example messy_csv_inspection
```

The Python examples in `python/examples/` use the extension built into your
environment.

```bash
uv sync --no-install-project
uv run --no-sync maturin develop
uv run --no-sync python python/examples/messy_csv_inspection.py
```

These scripts use the base wheel API. The dlt, Dagster and Sling scripts declare
their own dependencies for `uv run`.

## A note on the numbers

These examples print values from the profiler. CI runs each scenario.

Two results surprise people:

- **`completeness` averages populated cells and complete records.** In the messy
  CSV example, 22% of cells are missing and only 20% of rows are complete, so it
  scores 49, well below the 78% of cells that are populated.
  Optional-column semantics are tracked in
  [#436](https://github.com/AndreaBozzo/dataprof/issues/436); inspect
  `missing_values_ratio` and `null_columns` beside the strict record ratio.
- **`null_columns` lists columns past the null threshold** (50% by default), not
  only columns that are entirely null.

## Other data in this directory

`test_data/` and `test_datasets/` hold fixtures used by the test suite. They are
not part of the examples.
