# dataprof 0.15.0 · Every value counted

<!-- release-body:start -->

Until this release, part of every report on a large source was an estimate. Each column kept a sample of 10,000 values, and the type, the patterns, consistency, precision, the accuracy rules and timeliness were all read from that sample. A file and a dict holding the same million rows could disagree about them, and one zero-padded code past the sample could go unseen. The quality score then added deductions for things a profiler cannot know without being told: whether a date is too old, whether a value is an outlier, how many decimals a number should have.

0.15 counts every value read, on every route, and the score measures only what can be measured without guessing. The outlier fences still come from the sample; the dimensions are counts. Where a dimension used to deduct on an assumption, it now reports the observation and leaves the decision to a rule you write. The checkpoint got the column rules to write it with: bounds, declared types, keys over several columns, and a fingerprint that says whether a column's values changed at all.

Before the tag we replayed the recorded pilot incidents on the release candidate, from the publishers' own file versions: every verdict held, and two row drops that 0.14 left inconclusive, because a column changed in the same release, now fail. Three rounds of external audit went through the candidate; their high findings are fixed here.

One person besides the maintainer contributed to this release: @RajGahoi clarified which entry points accept a `ProfilerConfig` (#1429). Thank you.

## Install

```bash
# Python
pip install --upgrade dataprof==0.15.0

# Rust
cargo add dataprof@0.15.0
```

Wheels cover standard CPython 3.11 to 3.15 on Linux, macOS and Windows, as for 0.14. Rust 1.96 remains the minimum supported version. The locked build carries `parquet` 60.2.0 (RUSTSEC-2026-0595) and SQLx 0.9.1, which clears RUSTSEC-2023-0071 and RUSTSEC-2026-0459 (#1401, #1410).

## Highlights

- **Column rules that say what they check** (#908, #1025). `check(min_value={"amount": 0}, max_value={"amount": 1e6})` fails a column whose minimum or maximum leaves the bound, so a sentinel such as `-999.99` no longer passes every rule. `column_types={"order_id": "integer"}` fails a column inferred as another type, which is how a shifted export that puts `False` into an integer column shows up. On the command line: `--min-value`, `--max-value`, `--column-type`.
- **One pass, every value** (#788). Type, lexical forms, patterns, consistency, precision, validity, the accuracy rules, timeliness and semantic hints are counted over every value read. Past 10,000 rows, a CSV file, its bytes and a dict holding the same data now report the same counts. `score_bounds` keeps an interval only where one pass cannot be exact, and `sampled_dimensions` holds at most accuracy, apart from uniqueness past its exact distinct limit and timeliness on very wide tables.
- **Uniqueness over several columns** (#1330). `unique_columns=[["order_id", "line_no"]]` and `--unique-key order_id,line_no` fail a composite key that repeats; `unique_keys=` counts the repeats in the report. Each complete column also carries a `fingerprint` of its values, so `forbid_value_changes=["price"]` (`--forbid-value-change`) fails a column whose values changed between equal counts and extremes (#1347).
- **Numbers that `compare()` can see** (#1153). Each column entry of `compare()` carries its statistics, so a unit error that multiplies every value by 100 shows as `rel_pct: 9900.0` on `min`, `max`, `mean` and `std_dev` instead of no change.
- **The score measures what it can** (#1443, #1447). Every dimension explains itself per column in `explain()`, and a failing score rule names its top three causes. Precision leaves the score and stays a diagnostic. Accuracy is scored from range and sign rules only, so data without rules has no accuracy score. Staleness counts only on columns you declare in `temporal_columns`. Column rules come first in the docs, because one broken column moves an average little.

Also new: the row count rules decide when the column set changed too (#1461); `python -m dataprof.check` takes `--reference-date` and the semantic hints `--identifier-column`, `--temporal-column`, `--positive-column` and `--temporal-pair` (#1467); database queries accept the same hints (#1450); a report records which data it describes, as `modified_at`, a SHA-256 content digest and HTTP validators (#866); the gate result has a versioned JSON Schema (#1135); dates without seconds, with one-digit parts or with English, Italian, German or French month names are read as dates (#815).

## Upgrading from 0.14

Re-baseline once. A 0.14 report records older definitions in `metric_semantics`, so a rule that reads a changed definition is `not_evaluated` with `definition_not_comparable` against it, never `failed`. Run 0.15 once and promote the report that passes your absolute rules: `--promote` does this on a pass.

| If you rely on… | What changed | What to do |
| --- | --- | --- |
| a 0.14 baseline | New definitions: `value_facts`, `accuracy_scoring`, `precision_scoring`, `timeliness_staleness`, `date_forms`, `slash_date_consistency`, `temporal_pair_order`, `struct_parent_nulls`, `column_fingerprint`. Rules over the scores, consistency and timeliness are not comparable; row, column and most null rules still decide. | Promote a 0.15 report as the new baseline. |
| `min_quality_score` or a dimension floor | Precision is `null` and out of the overall score; accuracy has no score without range or sign rules; staleness counts only on declared `temporal_columns`, and unparseable values in an inferred date column count under consistency as `invalid_dates`; outliers are reported, not deducted; slash dates that contradict their column's order fail consistency (#1447, #1476). The same file usually scores higher. | Check the floor on a 0.15 run, and add column rules for what the score used to stand in for. |
| `forbid_findings=["sensitive_pattern"]` | Patterns are detected over every value read, so a sensitive value past the old sample is found (#1446). | Expect new findings on large sources. |
| `max_duplicate_rows` under `scope="observed"` | An estimated duplicate count no longer decides; the check is `not_evaluated` with `approximate_count`, as under `full_source` (#1495). | Raise `duplicate_rows_exact_limit`, or read the reason. |
| profiling a pandas frame | The index is no longer profiled as a column (#1481). | Call `df.reset_index()` to profile index levels. |
| `uniqueness_ratio` or `high_cardinality_warning` on a nullable column | Both divide by non-null values, not every row (#1050). | Nothing, unless you compare the raw ratio. |
| `quality.uniqueness.key_uniqueness` | Absent when no key column was measured, instead of `100.0` (#1388). | Read `None` as "not measured". |
| an Arrow C stream report's `batch_id` | `batch:all`, since it covers the whole stream (#1464). | Old documents with `"0"` still load. |
| the Rust API | `key_uniqueness` is `Option<f64>` (#1388). `MetricsCalculator` constructors take the scan tallies, and `Default`, `with_lexical_tallies` and `with_timeliness_tallies` are gone (#1441). The `has_exact_*` and `has_shrunk_score_bounds` methods are removed (#1440). | Adjust the callers; the compiler lists them. |

Fields added in 0.15 are additive: `fingerprint`, `contributions`, `unique_keys`, `pattern_values_checked`, `modified_at`, the content digest and HTTP validators in `source_identity`, the `statistics` of a `compare()` column, and the new `metric_semantics` keys.

## Numbers that move

We profiled 80 real public files from the pilot replays, 871 columns, with 0.14.1 and 0.15.0:

- **Overall scores** rose on 66 of 75 scored files (median +5.78, at most +18.15), held on 7 and fell on 2. They fell where a file scored high on accuracy and precision, which no longer count, so its lower consistency weighs more: a monthly CO₂ series went from 93.14 to 91.67.
- **Accuracy** has no score on 55 files, which carry no range or sign rules, and **precision** has none on the 35 files that scored it.
- **Timeliness** moved on 48 files, since staleness counts only on declared columns, and **completeness** on 39, since it counts cells only.
- **Column types** changed for 2 of 871 columns, both text to `date` under the new date forms. Every file profiled on both builds without an error.

The test corpus behind the parity suite (222 files through every input route) shows the same moves, plus the fields listed above.

## Known limitations

Shipping with these; each has an issue.

- **No rule groups by an entity column** (#1154): `max_date_age` reads the newest date of the whole file, so one country that stops updating passes while the others are fresh.
- **The null vocabulary is fixed** (#846), and **a new category value** has no rule yet (#1067).
- **A CSV with a line before its header** reads that line as the header (#1510), and **values with surrounding whitespace** are not reported (#1511).
- **Two-digit years, `YYYY-MM`, compact and epoch dates** are not read as dates yet (#815).
- **Exact decimal arithmetic stops at the `i128` difference limit** near the `decimal128` maximum (#1352, #1353).
- **A multi-part Parquet dataset is not one source** (#1355), **policy files have no JSON Schema yet** (#849), the PostgreSQL types the connectors refuse are not decoded (#1060), and **durations** report statistics in their storage unit (#823).

<!-- release-body:end -->

The full list of changes is in the [changelog](CHANGELOG.md).
