# Reading dataprof output honestly

dataprof emits deterministic signals. It does not tell you what to do about
them, and neither should you pretend it did. This file is what each signal
means and — more importantly — what it does not.

## Contents

- The absence rule
- Quality dimensions, one by one
- Type homogeneity
- Declared types
- Approximation provenance
- Patterns and sensitive data
- Comparisons
- Things dataprof deliberately does not do

## The absence rule

**`None` means "not analyzed". Empty means "analyzed, found nothing."**

This is the single most important interpretation rule in the library, and it
holds for every metric, not just quality dimensions.

- A `None` quality score is not a perfect score. It is no score.
- Never substitute zero for `None` to make arithmetic work. A zero you invented
  is a number a user will act on.
- `assessed_dimensions` is the authority on what was computed. If a dimension is
  not in it, do not report a value for it.
- A metric pack you narrowed away with `metrics=[...]` produces absence, not
  failure. Say "not requested", not "not available".

## Quality dimensions, one by one

Each dimension is a dict of its own evidence — `report.quality.completeness`,
`report.quality.uniqueness`, and so on. The keys named below live inside it.

**Completeness** — presence of values. `missing_values_ratio` is per-value;
`complete_records_ratio` is per-row and treats every column as required, so it
drops sharply when any single optional column is sparse. Check both, and name
the columns in `null_columns`, before describing a dataset as incomplete.

**Consistency** — whether values in a column agree on type and format.
`data_type_consistency` and `format_violations` are the evidence.

Read it against the column's `data_type`, because that is what it is measured
against. A column with an inferred type is scored on conformance to that type. A
`string` column is scored differently, because every value conforms to `string`:
each value is assigned to one lexical class — numeric, date, boolean, or text —
and the score is the share held by the largest class.

| non-numeric share | inferred type | data_type_consistency | overall |
| --- | --- | --- | --- |
| 10% | float | 90.0 | 97.5 |
| 18% | float | 82.0 | 95.5 |
| 19% | float | 81.0 | 95.25 |
| 20% | string | 80.0 | 94.67 |
| 50% | string | 50.0 | 86.67 |
| 100% | string | 100.0 | 100.0 |

So a low consistency score on a `string` column means the column holds more than
one kind of value, and the score is roughly the share of the dominant kind. A
perfect score means one kind — which for a `string` column is ordinary text, not
a guarantee the text is useful.

The score is symmetric around a 50/50 mix: 20% junk and 80% junk both report 80,
because the minority is what costs the column its consistency in each case. A
column that is 80% junk is typed `string` because that is what it mostly is.

The dataset-level score cannot tell you *which* column is mixed; the per-column
evidence is `type_homogeneity` (see below). Read the two together.

Two kinds of column keep the plain type check rather than the dominant-class
rule, so a low score there means something different: columns declared through
`identifier_columns` (mixed forms are intended in an ID scheme), and columns
whose name has a date word (`order_date`, `created_at`, but not `candidate_name`,
`created_by` or `time_zone`), which are held to date formats however their
values look.

**Uniqueness** — duplicate rows and key behavior. `key_uniqueness` and
`duplicate_rows` are the evidence. `key_uniqueness` measures only a declared
key (the first `identifier_columns` entry present); without one, `key_column`
is absent and uniqueness rests on duplicate rows. A declared key that repeats
a non-null value is a `key_duplicates` finding, with `repeated_values`; it
catches the same key on rows that differ elsewhere, which `duplicate_rows`
does not. A high-cardinality column
is not a key, and `high_cardinality_warning` is not a defect.

**Accuracy** — range and sign violations against declared expectations.
`negative_values_in_positive` only means something if you passed
`positive_columns`; without that hint dataprof cannot know a column should be
positive.

**Timeliness** — `future_dates_count`, `stale_data_ratio`,
`temporal_violations`. Only meaningful for columns you named in
`temporal_columns`, or ones dataprof confidently detected as temporal.

**Validity** — assessed **only** for columns with a confidently detected
pattern. A column with no detected pattern is not invalid; it is unassessed.
Reporting "0% valid" for an unpatterned column is wrong.

**Precision** — consistency of effective decimal scale across values. It does
not know how many decimals your business requires, and a low score is not
evidence of rounding errors.

The overall score is a weighted combination (`report.quality.score_weights`) of the assessed
dimensions only, renormalized over them. A flat summary saved before 0.13 may not record its
weights; `score_weights` then holds the defaults, so check that `report.to_dict()["quality"]`
has `score_weights` before naming them as the weights behind the score. Report what drove it, not just the
number. When `assessed_dimensions()` is empty the overall score is `None`, and
so is `report.quality_score`: nothing was assessed, which is not a zero.

## Type homogeneity

`report["col"].type_homogeneity` counts the column's non-null values by lexical
class: `{"numeric": 600, "date": 0, "boolean": 0, "text": 400}`. It answers the
question `data_type` cannot — a column of names and a column that is 60% numbers
are both `string` — and it is the only per-column evidence that a column defeated
type inference, because `invalid_count` is absent on string columns by contract.

The absence rule applies with a twist worth stating twice:

- `None` — the classification did not run (a report reloaded from a document
  written before the field existed, or a hand-edited one).
- all four counts `0` — classified, and there was nothing to classify: the
  column is all-null or has no rows.

Never read the second as the first, or either as "one uniform class".

The counts cover the values the profiler retained, which on a source larger than
the 10k per-column reservoir is a sample. Sum them and compare against
`total_count - null_count`: short means the shares are sampled, and you should
say so. `to_llm_context()` does this for you and appends `sampled N of M values`
to the flag.

A `mixed types` flag appears in `to_llm_context()` once at least 5% of a
column's classified values fall outside its dominant class. That threshold is
display only — it changes no score — and `identifier` columns are exempt,
because an ID scheme mixing `A1` and `123` is intended rather than a defect.

## Locale-formatted numbers

dataprof reads numbers in one convention: `.` for decimals, no grouping.
`report["col"].locale_number_count` counts the text values that are numbers in
another one: `10,50`, `1.234,56`, `1,234.56`, `1'234.56`, `1 234,56`. None of
them is in any numeric statistic. A column made of them is typed `string` with
no mean or range; a float column holding a few counts them in `invalid_count`.

When at least half of a column's text values are such numbers, the
`locale_numbers` finding names it and `to_llm_context()` flags it:

```
- importo: 6 of 6 values are numbers with a decimal comma or digit grouping, left out of numeric stats
```

Say that the column holds numbers the profile did not read, not that it is
text. The count does not say which convention applies (`1,234` is a thousand
in the US and a fraction in Italy), so do not state a converted value. `None`
means the count did not run, as for `type_homogeneity`. In `check()`,
`max_invalid_count` and `max_invalid_percentage` bound unparsed values via
`invalid_count` (`None` is inconclusive, never a pass; use the count for
"none at all", since the percentage rounds to two decimals), and `min_value`/`max_value` return
`not_assessed` rather than passing when `invalid_count > 0`.

## Declared types

`data_type` is what dataprof profiled a column as. `native_type` is what the
source declared, as `{"system": ..., "name": ...}`: the Arrow type for Arrow,
polars and Parquet (`decimal128(12, 2)`, `timestamp[us, tz=UTC]`), the dtype for
pandas, the server's type for PostgreSQL and MySQL (`NUMERIC`). A `float` column
whose `native_type` is a decimal is a decimal column; say so rather than call it
floating point. `None` means the source declared no type (CSV, JSON, JSONL,
Python objects, SQLite) or the report predates the field, never that the column
has no type.

A column declared as text is typed numeric only when every value is a number, so
a Parquet string column of mostly numeric identifiers is `string`, while the same
values in a CSV, which declares nothing, are `float` with an `invalid_count`.

## Approximation provenance

`is_approximate`, `unique_count_is_approximate`, and the structure report's
`provenance` field mark numbers that came from an estimator rather than an exact
count. This is deliberate honesty, not a warning to suppress. When a distinct
count is approximate, say "approximately", and do not compare it against an
exact count from another run as if the difference were drift.

## Patterns and sensitive data

`report["col"].patterns` gives detected pattern names, not values. When a
pattern is classified sensitive — email, phone, identifier, financial,
geographic, network, file path — `to_llm_context()` reports the pattern name and
counts and withholds the values, and `include_samples=True` does not override
that.

A detected pattern is a detection, not a guarantee. Locale matters: without a
`locale`, patterns from other locales can fire on ordinary identifiers. If a
pattern result looks surprising, check whether a locale should have been set
before reporting it as a finding.

The supported locales are `CA`, `DE`, `FR`, `GB`, `IT`, `US`. Case, the alpha-3
code (`ITA`) and the BCP 47 / POSIX forms (`it-IT`, `it_IT`) all normalise to
the same locale; any other tag raises `ValueError` instead of returning a report
with every locale-specific pattern suppressed.

## Comparisons

`before.compare(after)` returns deltas. Three caveats:

- Comparing a sampled profile to a full one measures your sampling, not drift.
  Each score's `evidence` and `reports.a`/`reports.b` `evidence` say whether a
  side was truncated, sampled or scored from a sample; read them first.
- Comparing profiles with different `metrics` selections produces absence, not
  change. Narrow both sides the same way.
- A stored report can predate a change in how something is measured: text
  lengths counted UTF-8 bytes through 0.11. Treat a measurement difference as
  data only when `compare()["metric_semantics"]["comparable"]` is `True`.

## Things dataprof deliberately does not do

It does not transform, clean, deduplicate, or move data. It does not recommend
fixes, generate explanations, or score a dataset as pass/fail. It makes no
network calls and sends no telemetry.

If a user wants a recommendation, that interpretation is yours to make and yours
to own — cite the specific metric that drove it, and say what dataprof measured
versus what you inferred.
