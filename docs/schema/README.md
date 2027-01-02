# Profile report JSON Schema

The versioned
[`profile-report.v1.schema.json`](profile-report.v1.schema.json) document is the
machine-readable contract for serialized `ProfileReport` values. It uses JSON
Schema 2020-12, carries a stable project-owned `$id`, and keeps every `$ref`
self-contained under `$defs`.

Schema versions are independent of package versions. The filename and `$id`
must use the same version as Rust's `REPORT_SCHEMA_VERSION` and Python's
`dataprof.REPORT_SCHEMA_VERSION`.

Starting in 0.12, the canonical persisted document is Rust's complete runtime
report: `data_source`, `column_profiles`, report `id` and `timestamp`, and the
confidence-wrapped quality assessment. Python `to_json()` and JSON `save()` use
the same Rust serializer. `ProfileReport::to_json()` sorts object keys recursively
for byte-stable output; arrays retain their order. Ordinary Rust Serde output
has the same document values, without a promise about map-key byte order.

### The v1 compatibility decision (#714)

Version 1 deliberately continues to accept two shapes:

- Rust's complete runtime document (`data_source`, `column_profiles`, and the
  confidence-wrapped quality assessment).
- The historical Python summary (`source`, `source_type`, `columns`, and its
  flattened quality summary), still available through Python `to_dict()`.

Both producers now live in Rust, and the summary's producer uses the very types
that generate its schema. Python no longer builds a parallel serialized report.
The summary is a convenience projection, not a lossless persistence format;
`json.loads(report.to_json())` is the full document as a Python dictionary.

Python `from_dict()`, `from_json()` and `load()` accept either shape. A loaded
flat summary stays flat when resaved: it never recorded report identity, full
source metadata or quality confidence, so manufacturing those fields would
misrepresent the original run. Missing provenance markers stay missing; the
resave does add `schema_version`, because it is written by a v1 build. Rust's `ProfileReport` reader reads the canonical shape; the flat
compatibility loader remains a Python API. `check()` refuses a loaded flat summary,
because the gate runs on Rust's report.

This preserves the published v1 validation contract instead of silently
narrowing it. New profiles save only the canonical shape. Consumers of the old
JSON layout should use `to_dict()` for its summary keys, or migrate to the
canonical paths above. A future schema v2 may remove the summary branch from
the persistence schema; that requires an explicit migration for incomplete
legacy provenance, not relabeling a flat document as a complete runtime report.

The canonical quality block now also retains `scores.overall_score` and
`scores.dimension_scores`, at the existing two-decimal score precision. These
are the aggregate values the Python summary already persisted. They must travel
with the rounded input metrics: deriving them again from rounded ratios can
change the saved score beyond its documented rounding. Older canonical documents without `scores`
remain readable and derive scores from the metrics they recorded. Rust callers
that edit a restored assessment's public metrics invalidate its saved scores;
subsequent score access and serialization use the edited metrics.

Both dialects accept unknown additive object properties. This matches the v1
reader policy and lets compatible fields be added without invalidating stored
reports. Required fields, schema version, known enum values, and primitive
types remain enforced.

`execution.sampled_row_ranges` is an optional additive v1 field in both
dialects. Each `[start, end]` pair identifies a zero-based, half-open source
row interval selected for analysis, in source order. Capped Parquet reads
record at most 32 ranges. Absence means the selection was not recorded, while
`[]` means a recorded selection of zero rows. Existing prefix-capped reports
remain readable and do not gain inferred ranges. The existing truncation reason
and sampling fields describe the cap and coverage; these ranges identify its
analyzed population exactly.

## Execution recovery provenance

`execution.recovery_events` is optional execution provenance in both v1
dialects. New reports record an ordered array; `[]` means no recovery occurred.
An absent field means history is unknown, including when loading older reports,
and remains absent on reserialization. It does not change metric semantics or
participate in cross-engine metric comparisons.

Each event contains `kind` (`engine_fallback` or `csv_auto_recovery`),
`attempted` (the engine or parse strategy that failed), `retry` (the next engine
or strategy), and `error` (diagnostic text). Reports written before 0.16 may name
`incremental`; current builds emit no `engine_fallback` event, and
`execution.engine` identifies the engine that produced the report. Strategy names and error messages are diagnostics,
not stable codes. The last retry in a successful result succeeded; preceding
retries may have failed and led to further events. Row-level error and ragged-row
counts retain their existing meaning and are not incremented for failed attempts.

Python exposes the same history through `report.recovery_events`. No current
engine records `csv_auto_recovery`: it came from the standalone CSV recovery
parser, removed before 1.0, and stays in the schema so reports written by earlier
versions still load.

## Numeric equality contract

`skewness` uses adjusted Fisher-Pearson sample skewness and requires at least
three finite numeric values. `kurtosis` uses adjusted Fisher sample excess
kurtosis and requires at least four. These match pandas
[`Series.skew`](https://pandas.pydata.org/docs/reference/api/pandas.Series.skew.html)
and [`Series.kurt`](https://pandas.pydata.org/docs/reference/api/pandas.Series.kurt.html).
A constant column reports zero once the minimum count is met. When a reservoir
is used, its mean, sample standard deviation and higher moments all describe
that same retained sample. `is_approximate: false` records exact numeric
statistics; `true` records sampling, and absence means the approximation status
was not analyzed or is missing from an older report.

The coefficient of variation is `100 * std_dev / abs(mean)`. Its zero-mean
guard is relative to the spread (`abs(mean) <= f64::EPSILON * abs(std_dev)`),
so changing measurement units does not make the statistic disappear.

Timeliness compares whole dates against the freshness cutoff. A configured
`max_data_age_years` uses the Gregorian mean year of 365.2425 days, including
fractional years; the age budget is rounded down to whole days before it is
subtracted from the reference date. A date equal to the cutoff remains fresh.

For numeric columns, `mean` is always a finite number, including when the sum
of the input values overflows `f64`: the mean of finite values lies between
their minimum and maximum. `std_dev` and `variance` remain required fields in the
canonical report. They are `null` when the spread of finite input values cannot
be represented as a finite `f64`; a true constant column reports `0.0`. A
variance too large for `f64`, as for values near ±1e155, is `null` while its
standard deviation, about the size of the values, fits: it is taken without
forming the variance and reported with the skewness and kurtosis that follow
from it, and with the coefficient of variation wherever the mean allows one;
values balanced around a mean of 0 have none (#1150). Only when the sum of
squared deviations passes about 2e609, a standard deviation past about 4e304
divided by the square root of the row count, is the standard deviation `null`
too. A variance too small for `f64`, as for values near 1e-200, is `null` too
rather than `0.0`, and its standard deviation is reported the same way (#1088).
Values below about 1e-306, at the bottom of `f64`'s range, square to products
that lose their digits even so: their `std_dev` is
`null` as well rather than a number with too few digits. Statistics derived
from an unrepresentable standard deviation, including the coefficient of
variation, skewness and kurtosis, are absent. The same rule
covers `quartiles.iqr`: it stays required and is `null` when `q3 - q1` cannot be
represented, while `q1`, `q2` and `q3` are still reported. `outlier_count` is
then `0`, which is exact: fences beyond the `f64` range leave no finite value
outside them. This distinction survives report save/load and applies to the
Python summary as well. A document that omits any of the three keys is
malformed and fails to load; it is not read as `null`.

Integers of 2^53 or more in magnitude, up to the 64-bit range, are not exact as
`f64`. `variance`, `std_dev`, `skewness` and `kurtosis` are computed from the
exact integers on every input path, so epoch nanoseconds a few units apart keep
their spread (#877). `mean` sums the exact integers in a compensated `f64`
sum. `mode` is counted over the exact values, so distinct values that round
alike do not tie for it, and is reported as the nearest `f64` of the exact
mode. `quartiles.iqr` and the fences `outlier_count` uses come from exact
differences between neighbouring values, so a spread of a few units has an IQR
of a few units (#1038). `min` and `max` are the nearest `f64` of each value.
`median`, `q1`, `q2` and `q3` are interpolated on the exact values and reported
as the nearest `f64` of the result, so the median of -2^53 and 2^53 + 1 is 0.5
(#1334). `iqr` can still differ from `q3 - q1` as reported.

`stats.exact` carries the order statistics themselves, as canonical decimal
strings (no exponent, no trailing zeros in a fraction): `min`, `max`, `median`,
`q1`, `q2`, `q3` and `mode`, each present when the `f64` field of the same name
is, over the same values. It is present on every integer column and every
decimal-typed column (an Arrow decimal read from Arrow, Parquet, pandas or
polars, and a PostgreSQL `NUMERIC` or MySQL `DECIMAL` column, whose declared
type selects the decimal reading of its text, #1268), and absent on a float
column, whose values are not held exactly. A CSV or JSON column of long decimal
text is typed `float` and has no `exact` although its spread is exact. A median
or quartile between two integers is a decimal, such as `"9007199254740997.5"`. `exact` is absent on a report written before it
existed (#1038).

Decimals with more digits than `f64` keeps get the same treatment (#1149):
`variance`, `std_dev`, `skewness` and `kurtosis` come from their exact
deviations, so cents on 10^15 keep their spread, `mode`, `quartiles.iqr` and
`outlier_count` are exact as above, `mean` sums each value's remainder beyond
its nearest `f64` in the compensated sum, as it does for integers (#1262),
`median` and the quartiles of a typed decimal are interpolated on the exact
values as for integers (#1334), and the other statistics are taken in `f64`. A column typed as a decimal (an Arrow decimal of any
width, from `Decimal32` to `Decimal256`, read from Arrow, Parquet, pandas or
polars, or a PostgreSQL `NUMERIC` or MySQL `DECIMAL` column) is held exactly
from 11 significant digits. Text is held exactly
from 18: the shortest form of an `f64`, what Python and Rust write, has at most 17 digits, so shorter text reads
as the float it may be, as the same column typed `Float64` does. A CSV of a
decimal column therefore serializes what the typed column does when its values
have at most 10 significant digits or at least 18, and may differ in between.
One exception from 18 digits: text interpolates `median` and the quartiles in
`f64`, so where the typed column reports 0.01 as the median of
-1000000000000000000.00 and 1000000000000000000.02, the CSV reports 0.0
(#1311). A
decimal too wide to hold exactly, past 38 digits, keeps a spread only where it
stands well above the rounding of its nearest `f64` (2^-32 of the magnitude);
below that, a constant column of such values included, the spread statistics
are `null`.

### Numeric domain

Exact handling covers the values profiling meets in real data: integers up to
the 64-bit range, decimals of any width a source declares, float literals with
more digits than `f64` keeps, and finite `f64` values whose arithmetic stays
inside `f64`'s range. Inside this domain every route serializes the same
values, and a difference is a parity defect.

Values near the limits of `f64` form an approximate domain: magnitudes within a
few orders of `f64::MAX` (about 1.8e308), where a fence, a difference or a sum
can overflow, and magnitudes below about 1e-300, including literals such as
`1e-400` that underflow. The guarantees above still hold there: `mean` is
finite, and a spread `f64` cannot represent is `null`. Other results that
depend on arithmetic at those magnitudes may differ from exact arithmetic and
between routes, such as `outlier_count` and the accuracy outlier ratio when a
Tukey fence would overflow (#1238). A difference confined to this domain is
documented behaviour, and it is not fixed case by case.

The cross-engine identical-numbers contract governs **serialized, rounded
metric values** (#547): Rust's Serde report and Python's `to_dict()`,
`to_json()`, and JSON `save()` output. JSON persistence now uses the same document
layout; `to_dict()` retains the summary projection described above.

For the same logical values, schema semantics, analysis options and analyzed
population, serialized metrics must compare exactly, with no additional
tolerance or rounding by the consumer. Counts, types and absence must also
agree: `None`/missing means not analyzed, while empty means analyzed with
nothing found. Source names, engine identifiers, timestamps, elapsed time,
throughput, memory and input-byte measurements describe execution and are not
cross-path equality targets. Whole report documents need not be identical.

| Metric kind | Serialized precision |
| --- | --- |
| 0–100 percentages, including coefficient of variation | 2 decimal places |
| Moment statistics: mean, standard deviation, variance, skewness, kurtosis | 4 decimal places, at most 12 significant digits |
| Data values: extrema, median, mode | 4 decimal places |
| 0–1 ratios and average text length | 4 decimal places |
| Quartiles | 2 decimal places |

Rounding uses the stored binary float, with ties away from zero. The Rust
`serde_helpers` and Python `_rounding` modules implement the same convention.
Native Rust fields and Python `ColumnProfile` attributes retain full precision;
their final digits may depend on accumulation order. Raw values are not
required to be bit-identical across engines, or to equal the rounded values
restored from JSON. Parity tests supplement exact serialized comparisons with
raw diagnostics using relative tolerance `1e-9` and absolute tolerance `1e-12`;
those tolerances do not weaken the serialized contract.

Moment statistics are accumulated, so their last bits depend on the order the
values were added in, which differs between routes. Four decimal places absorb
that drift only while they are finer than it, below about 1e11, so moment
statistics also keep at most 12 significant digits (#1178). Below 1e8 that is
the 4dp value; above it the digits where the drift lives are dropped, and the
rounded value is the float nearest its decimal form. Data values are read, not
accumulated, and keep 4 decimal places at any magnitude.
Rounding alone cannot mathematically guarantee equality for every possible
floating-point input, especially near rounding boundaries. Inside the
[numeric domain](#numeric-domain), a difference that survives serialization
remains a parity defect to investigate, rather than an allowed raw-precision
difference. The known
nested JSON/Arrow representation mismatch (#637) is one such defect.

Text frequencies are unassessed in newly computed profiles (#709):
`most_frequent` and `least_frequent` are `None` and omitted by Rust Serde on
every path, including the `analyze_column` helpers. Python
exports already omit these fields. This keeps absence consistent without
presenting retained-sample frequencies as full-column measurements. The fields
remain optional in schema v1; Rust deserialization and reserialization preserve
historical frequency measurements, including measured-empty lists. Callers that
need explicit frequency analysis can use
`dataprof_metrics::stats::text::{calculate_most_frequent, calculate_least_frequent}`
over their chosen population; these helpers count exactly the supplied values,
so callers choose which null-like values to exclude.

Sampling and approximate statistics must retain their provenance. Different
row selections or retained samples are different analyzed populations; compare
like with like rather than treating sampling differences as numeric drift.
Producer-side conversions also matter: pandas widening nullable integers to
floats changes the schema before dataprof sees it.

Derived threshold decisions should use serialized precision so that saving and
loading cannot change the verdict, as established for `to_llm_context()` in
#526. That is not yet true of every consumer: `_dominant_pattern` compares the
native `confidence` against its 0.5 threshold while serialization rounds that
value to four decimals, so a confidence just under the boundary can be
suppressed natively and emitted after a round trip.
Structural claims remain exact: `all-null` is based on null and total counts,
not a percentage rounded to 100. This decision does not define historical
metric-unit compatibility, tracked separately in #675.

## Regenerate and verify

Run from the repository root:

```bash
cargo run --example generate_profile_schema
cargo test --test it profile_report_schema::
```

The generator explicitly selects `SchemaSettings::draft2020_12()` and the
Serde serialization contract. CI reruns it and fails if the committed artifact
drifts. Rust tests validate the artifact against the bundled Draft 2020-12
meta-schema, compile it without network resolution, and validate representative
reports. Python tests validate `to_dict()`, `to_json()`, and JSON `save()`
output against the same file.

When changing a serialized report field, review compatibility first. Additive
fields with reader defaults stay in the current schema version; an incompatible
change requires incrementing `REPORT_SCHEMA_VERSION` and committing a new
versioned schema without deleting schemas that supported releases still read.

## Validate a saved report

The schema is also useful to consumers that store reports outside dataprof. The
published URL is stable across package releases:

```text
https://andreabozzo.github.io/dataprof/schema/profile-report.v1.schema.json
```

For example, create a full JSON report and validate it with the optional
`jsonschema` package. The package is a validation-tool dependency only; it is
not required by the base `dataprof` wheel.

Because the schema allows unknown additive properties, a successful validation
confirms required fields and primitive types but does not reject extra keys.
New Python JSON saves write the `ProfileReport` shape, so the examples
below pin validation to that branch of the versioned schema. This keeps errors
focused on the fields that matter to Python consumers instead of reporting the
whole document as failing a top-level `anyOf`.

```bash
python -m pip install jsonschema
python - <<'PY'
import copy
import json
import os
from pathlib import Path
from urllib.request import urlopen

from jsonschema import Draft202012Validator

SCHEMA_URL = (
    "https://andreabozzo.github.io/dataprof/schema/"
    "profile-report.v1.schema.json"
)
REPORT_PATH = Path("report.json")
schema_source = os.environ.get("DATAPROF_SCHEMA", SCHEMA_URL)

if schema_source.startswith(("http://", "https://")):
    with urlopen(schema_source, timeout=30) as response:  # noqa: S310 - project default or caller-supplied URL
        schema = json.load(response)
else:
    schema = json.loads(Path(schema_source).read_text(encoding="utf-8"))

document_schema = {key: value for key, value in schema.items() if key != "anyOf"}
document_schema["$ref"] = "#/$defs/ProfileReport"
Draft202012Validator.check_schema(document_schema)
report = json.loads(REPORT_PATH.read_text(encoding="utf-8"))
validator = Draft202012Validator(document_schema)
errors = sorted(
    validator.iter_errors(report),
    key=lambda error: [str(path_part) for path_part in error.path],
)
if errors:
    for error in errors:
        print(f"{REPORT_PATH}: {error.json_path}: {error.message}")
    raise SystemExit(1)
print(f"{REPORT_PATH}: valid")

# A deliberately invalid document fails for a useful reason, rather than
# merely failing because the file could not be read.
invalid_report = copy.deepcopy(report)
invalid_report["schema_version"] = "not-an-integer"
invalid_errors = list(validator.iter_errors(invalid_report))
assert invalid_errors, "the invalid schema_version should be rejected"
print(
    "invalid example: rejected "
    f"({invalid_errors[0].json_path}: {invalid_errors[0].message})"
)
PY
```

The `report.json` input above can be produced by the normal Python API:

```python
import dataprof as dp

dp.profile("data.csv").save("report.json")
```

For offline or project CI validation, save the Python block above as
`validate_report.py` and use the checked-in artifact instead of the network URL:

```bash
DATAPROF_SCHEMA=docs/schema/profile-report.v1.schema.json python validate_report.py
```

A minimal GitHub Actions job can validate every report committed under
`reports/` without adding anything to the runtime package:

```yaml
name: Validate dataprof reports

on: [push, pull_request]

jobs:
  reports:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.x"
      - run: python -m pip install jsonschema
      - name: Validate saved reports
        run: |
          python - <<'PY'
          import json
          from pathlib import Path

          from jsonschema import Draft202012Validator

          schema_path = Path("docs/schema/profile-report.v1.schema.json")
          schema = json.loads(schema_path.read_text(encoding="utf-8"))
          document_schema = {
              key: value for key, value in schema.items() if key != "anyOf"
          }
          document_schema["$ref"] = "#/$defs/ProfileReport"
          Draft202012Validator.check_schema(document_schema)
          validator = Draft202012Validator(document_schema)
          report_paths = sorted(Path("reports").rglob("*.json"))
          if not report_paths:
              raise SystemExit("no JSON reports found under reports/")

          failures = []
          for report_path in report_paths:
              report = json.loads(report_path.read_text(encoding="utf-8"))
              failures.extend(
                  f"{report_path}: {error.json_path}: {error.message}"
                  for error in validator.iter_errors(report)
              )
          if failures:
              raise SystemExit("\n".join(failures))
          print(f"validated {len(report_paths)} report(s)")
          PY
```

## v1 additive change: `bytes` source type

Version 1.1 (additive) introduced the `"bytes"` value in `PythonSourceType` for
byte-buffer inputs (CSV/JSON/JSONL/Parquet bytes). Previously they were labeled
`"dataframe"`. Consumers matching on `"dataframe"` must also accept `"bytes"`
for byte inputs; stored v1 reports are unchanged.

## v1 additive change: nullable `overall_score`, `NotAssessed` confidence

Version 1.2 (additive) widened two value domains for reports where no quality
dimension had anything to assess — a header-only file, or one whose every
dimension has a zero denominator:

- `overall_score` in the Python dialect accepts `null` as well as a number.
  Previously the empty set of dimension scores was averaged to `0.0`, which
  reads as "this data is terrible" rather than "there was nothing to assess",
  and contradicted `report.quality_score`, which already returned `None`.
- `MetricConfidence` accepts a `"NotAssessed"` value in the Rust dialect's
  `quality.confidence`. `"Exact"` claimed certainty about a score that was
  never computed.

Both are widenings, so stored v1 reports remain valid. Consumers that read
`overall_score` as a number must now handle `null`, and consumers matching on
`MetricConfidence` must accept `"NotAssessed"`; in both cases the signal is
"not assessed", never zero. `assessed_dimensions` is empty for exactly these
reports and is the authority to branch on.

## v1 behaviour change: text lengths count Unicode scalar values

`min_length`, `max_length` and `avg_length` on a text column counted UTF-8 bytes
through 0.11, under names that disclose no encoding. They now count Unicode
scalar values, so a column of CJK or emoji values reports smaller numbers than a
stored 0.11 report does for the same data.

No property was added, removed or retyped, and ASCII values are unchanged, so
the schema's validation shape and version are unchanged and stored reports
remain valid. The document itself does change: both dialects' `min_length`,
`max_length` and `avg_length` gain `description` annotations naming the unit.

A consumer comparing a report across the 0.11/0.12 boundary is comparing two
units for non-ASCII text, which `schema_version` cannot signal because nothing
about validation changed. Compare within a release, or re-profile.

## v1 behaviour change: unassessed dimensions are omitted

The seven quality dimension objects (`completeness`, `consistency`,
`uniqueness`, `accuracy`, `timeliness`, `validity`, `precision`) were already
optional in both dialects, and are now genuinely absent when the dimension
assessed nothing. Previously a dimension was emitted whenever its metric struct
existed, which is whenever it was requested, so a file with no pattern-bearing
column published `validity.valid_values_ratio: 100.0` beside
`values_checked: 0`.

No property was added, removed or retyped, so the schema document is unchanged
and stored reports remain valid. What changed is which optional properties
appear: a consumer that assumed every dimension key was present must read it as
optional. A dimension key is present exactly when that dimension had a positive
denominator, which is exactly when its `dimension_scores` entry is a number.

That is a slightly wider set than `assessed_dimensions`, which additionally
filters on a positive score weight. Under the default weights the two agree; a
dimension configured with a weight of `0.0` is assessed and serialized while
contributing nothing to `overall_score`, so it is absent from
`assessed_dimensions`. Read a dimension's presence as "this was measured", not
as "this is behind the overall score".

## v1 additive change: `quality_status`

Both dialects now carry a top-level `quality_status` object naming what
happened to the quality computation. It has a `state` string and, on `failed`
only, an `error` message:

| `state` | meaning |
| --- | --- |
| `computed` | quality was computed; `quality` holds the assessment |
| `not_requested` | the quality pack was deselected for this run |
| `no_data` | requested, but no quality sample was supplied to the assembler |
| `withheld_by_projection` | requested, but every requested dimension measures whole rows and the run profiled a subset of columns |
| `failed` | requested and attempted; the computation failed, and `error` says how |
| `unrecorded` | read back from a document written before this field existed |

`quality` alone could not answer this. A run that never asked for quality and a
run whose quality computation failed both left it absent, so absence itself was
the plausible value that hid the failure, and the only record of the failure was
a `log::warn!` line that no consumer reads back.

The field is additive and not `required`: stored v1 reports remain valid. A
document without it reads back as `computed` when it carries an assessment and
`unrecorded` when it does not — a stored assessment proves the computation ran,
and nothing else about an older document is knowable.

`quality_status` is provenance, not a metric, so it is outside the numeric
equality contract above. It is assigned in one place, `ReportAssembler`, which
every input path builds through, and agrees across engines and paths for a
source with the same analysis options, including an empty source.

### 0.12 empty-source quality parity (#723)

A successfully analyzed zero-row source is **analyzed, nothing found**, whether
it declares columns or has no columns at all. With quality enabled, CSV, JSON,
JSONL, Parquet, queries and Arrow/dataframe inputs report `computed` and carry
an assessment with no assessable dimensions. Python serializes
`overall_score: null`, `assessed_dimensions: []` and null dimension scores;
Rust serializes the corresponding empty quality metrics. File, byte-buffer,
async and HTTP transports follow the same rule. Header-only CSV and zero-row
Arrow/Parquet schemas retain their columns.
Empty CSV streams and zero-column Arrow RecordBatches, which previously raised
errors, now produce reports too.

Previously, empty CSV files on the direct parser, incremental and columnar
paths withheld quality and reported `no_data`, while CSV buffers and most
other inputs emitted an empty assessment. Those CSV file paths, and the
database assembler's no-column branch, now emit the assessment too. This is a
behavior correction within schema v1: both shapes were already valid. Stored
reports keep their original status and quality presence when loaded; consumers
comparing empty extracts should regenerate older baselines for parity.

Deselecting quality still yields absent `quality` and `not_requested`, and
projection withholding still applies to the requested dimensions. `no_data`
remains available for an assembler that receives no quality sample, distinct
from an explicitly supplied empty sample. It no longer denotes a successfully
analyzed empty source.

## v1 additive change: `score_weights` in the Python dialect

The Python dialect's `quality` object now carries `score_weights`, the relative
weights behind `overall_score`, with the same rule the Rust dialect applies to
`quality.metrics.score_weights`: custom weights are written and default weights
are omitted (#760). The next section supersedes the omission: since 0.13 both
dialects write default weights too.

Previously the summary dropped them, so a report assessed with custom weights
came back from `ProfileReport.from_dict(report.to_dict())` with the default
weights next to an `overall_score` those defaults did not produce.

The field is additive and not `required`: stored v1 reports remain valid.
Summaries of reports that used the default weights were unchanged by #760. A summary
written before this change omits the field whatever weights were used, so there
its absence does not show that the defaults applied; the loader still reads an
absent field as the defaults, as it did before. The canonical document from
`to_json()` or JSON `save()` has kept custom weights since #714.

## v1 additive change: default `score_weights` are written too

Both dialects now write `score_weights` whatever the weights are, defaults
included (`quality.metrics.score_weights` in the canonical document,
`quality.score_weights` in the Python dialect). A stored `overall_score` is kept
rather than recomputed, so a document that omits default weights only names
the defaults of whichever release reads it; if a later release changed them,
the score and its decoded weights would disagree (#749).

The field stays optional in the schema, so stored v1 reports remain valid, and
an absent field is still read as the defaults. The default weights have not
changed since weights became configurable in 0.10, so on a canonical document
an absent field did mean the defaults. On a flat summary written before 0.12 it
does not, because those dropped custom weights; re-exporting such a summary
with `to_dict()` keeps the field absent rather than claim the defaults.

## v1 additive change: `metric_semantics`

Both dialects now carry a top-level `metric_semantics` object naming how the
report's measurements were defined. It has one field per intentionally changed
definition:

| field | values | meaning |
| --- | --- | --- |
| `text_length_unit` | `"unicode_scalar"` | unit of `min_length`, `max_length` and `avg_length` on text columns |

`schema_version` answers whether a document validates. It cannot answer whether
two valid documents measured the same way. Text lengths are the case in point:
they counted UTF-8 bytes through 0.11 and count Unicode scalar values since
(see above), with no change to the document's shape (#675).

Every report this release produces records the object. It is additive and not
`required`, so stored v1 reports remain valid. A document without it was written
before dataprof recorded it: its definitions are **unknown**, not the current
ones, and loading and saving it keeps the object absent rather than stamping the
reader's definitions on it. An explicit `null`, for the object or for a
definition inside it, is malformed: it fails to load in both dialects and the
schema rejects it. Definition names this build does not know are ignored, so a later
release can add one; a value this build does not know fails to load.

Python's `compare()` reports both sides and `comparable`: `True` when both
record every definition this release knows, with the same values, and `None`
otherwise, including when either side records an empty object. Only `True` makes a difference
in a measurement such as `max_length` a difference in the data.

The object is provenance, not a metric, so it is outside the numeric equality
contract above, and every engine and input path records the same value.

## v1 additive change: `Nested` data type

A column of structs, lists or maps is now typed `Nested` in the Rust dialect and
`"nested"` in the Python dialect, and reports its counts only: `total_count`,
`null_count` and `null_percentage`. `unique_count`, `invalid_count`,
`type_homogeneity`, `stats` and `patterns` are absent, meaning not analyzed
(#637).

Through 0.11 such a column was typed `String` and measured on a text rendering
of its values. That rendering was Arrow's display string on the Parquet and
Arrow paths and compact JSON on the JSON paths, so the same records reported
different lengths, distinct counts and patterns depending on the file format.
A JSON column is `Nested` when every non-null value is an object or an array; a
column mixing containers with scalars has no typed counterpart and stays text.

The enum gains a value, so stored v1 reports remain valid. A reader built
before this change rejects a report that contains the new value, as it would
any enum value it does not know. Consumers matching on `data_type` must accept
`nested`. A nested column typed `String` in a 0.11 report and `nested` in a
0.12 report is the same data measured under a different definition. Compare
within a release, or re-profile.

## v1 additive change: `execution.unterminated_quote`

Both dialects carry an optional boolean `execution.unterminated_quote` for CSV
input (#782). `true` means the source ended inside a quoted field: a quote was
opened and never closed, and the CSV parser read every following row into the
last field of one record. The report then counts one row where the source held
several, and nothing else in it shows the difference. `false` means the scan
reached the end of the source outside any quoted field.

Absence means the check did not run: non-CSV input, a scan that stopped before
the end of its source (a row cap, a byte budget), or a report written before
0.12. The quote that swallows the rest of the file is on the last record, so a
scan that did not reach the end did not read it.

`findings()` and `forbid_findings=["unterminated_quote"]` read that absence by
the source format (#1306). On a CSV source, or a stream that records no
format, the rule is not evaluated (`unrecorded`) and the check is
inconclusive. On a source that is not CSV the rule does not apply and the
check passes.

Under `csv_flexible=False` such a source is refused instead, as a ragged row is.
The field is additive and not `required`, so stored v1 reports remain valid.
It is provenance about the source, not a metric, and every CSV engine and input
path (file, bytes, async) reports the same value for the same source.

## v1 additive change: `slash_date_order`

The Rust dialect's `DateTime` statistics carry an optional `slash_date_order`
(#811). It records how the column's `NN/NN/YYYY` values were read, decided once
per column from its own values:

- `month_first`: some values only parse month-first (`12/31/2024`) and none
  only day-first, so `01/02/2024` is 2 January.
- `day_first`: the reverse.
- `assumed_day_first`: every value parses both ways, so nothing decides it; the
  values were read day-first.
- `mixed`: values that only parse day-first and values that only parse
  month-first are both present. Each was read in the order it parses, and the
  dates cannot all be right.

Absence means the column holds no slash dates, or the report predates 0.12.

Through 0.11 each value was parsed on its own: month-first when day-first
failed, day-first otherwise. A US column therefore read its ambiguous values
day-first and reported wrong minimums, month distributions and timeliness
counts. Dates, statistics and timeliness checks derived from slash dates in
0.12 reports can differ from 0.11 reports of the same data. The field is
additive and not `required`, so stored v1 reports remain valid.

## Date format counts (0.17+)

Both report dialects carry `date_formats` on scalar columns. Each lexical
date contributes once, including dates in mostly text columns. Counts sum
to `type_homogeneity.date` regardless of the metrics requested. The empty
map means no dates were seen. Absence means unrecorded. Only format names
and counts appear in the map.

* `YYYY-MM-DD` and `YYYY/MM/DD` cover year-first dates.
* `MM/DD/YYYY` and `DD/MM/YYYY` require a unique calendar reading.
  `NN/NN/YYYY` covers both readings or neither.
* `NN-NN-YYYY` and `NN.NN.YYYY` leave day and month order open.
* The same year-last names with `YY` cover two-digit years. Inference
  requires two-digit days and months for short years with dots or dashes.
* `month_name` includes `15-Jan-26`. `year_month` follows inference.

A time adds ` hh:mm` regardless of precision, offset or separator.
Padding does not change a name. Native dates contribute their rendered
form. `has_native_dates` is present when true, including for typed values
in columns without a declared native date type. Like `native_type`, it is
provenance and outside the numeric equality contract: a Parquet date column
has it, and the same dates read from CSV do not. The baseline rule
`forbid_date_format_changes` skips such comparisons with `not_assessed`.
Its failure samples contain format names and row counts.

## v1 additive change: `locale_number_count`

Both dialects carry an optional integer `locale_number_count` on each column
(#433). Of the values `type_homogeneity` counted as `text`, it is how many are
numbers written with a decimal comma or digit-group separators: `10,50`,
`1.234,56`, `1,234.56`, `12,34,567`, `1'234.56`, `1 234,56`. dataprof does not
parse these as numbers, so they are in no numeric statistic. A column made of
them is typed `string`, and a numeric column counts them in `invalid_count`.
The count does not decide which convention a value follows: `1,234` is a
thousand in one locale and a fraction in another.

It is counted over the same values as `type_homogeneity` and is present
whenever that field is. Absence means the count did not run: a `nested` column,
or a report written before 0.12. `0` means the column was checked and none were
found. The `locale_numbers` finding reads it, and lists a column from an older
report as `unrecorded` rather than clean.

The field is additive and not `required`, so stored v1 reports remain valid.
Every engine and input path reports the same count for the same values.

## v1 additive change: `metric_semantics.null_tokens`

`metric_semantics` gains a second definition (#813):

| field | values | meaning |
| --- | --- | --- |
| `null_tokens` | `"common_markers"` or version-1 object | the text and numeric values counted as null |

Under `common_markers` a value is null when it is empty or whitespace, `null`
or `nan` in any case, or exactly one of `NA`, `N/A`, `n/a`, `#N/A`, `\N` and
`None`, ignoring surrounding whitespace. The markers match only in that
spelling, so `Na` and `none` stay values. Typed nulls (an Arrow null, SQL
`NULL`, Python `None`, a float NaN) are null on every path, as before.

Through 0.12 only empty, `null` and `nan` were nulls, and the markers were
counted as values: completeness read 100% on columns that were mostly missing,
and a numeric column with markers in it could fall below the inference
threshold and be typed `string`. Null counts, completeness, inferred types and
every statistic of a column holding these markers can differ from a 0.12 report
of the same data.

A 0.12 report records `text_length_unit` and not `null_tokens`, so its null
vocabulary reads back as unknown and Python's `compare()` reports
`comparable: None` against a current report. Every engine and input path
records the same value. The field is additive and not `required`, so stored v1
reports remain valid; an explicit `null` is malformed, as for
`text_length_unit`.

## v1 additive change: `metric_semantics.pattern_match_count` and `shape_moments`

`metric_semantics` gains two definitions:

| field | values | meaning |
| --- | --- | --- |
| `pattern_match_count` | `"validated"` | what every pattern's `match_count` and `match_percentage` count |
| `shape_moments` | `"adjusted_sample"` | the estimator behind `skewness` and `kurtosis` |

Under `validated` a pattern match is a value that passes the pattern's regular
expression and, where the pattern has one, its semantic validator (checksum,
range or calendar check). Through 0.12 every regular expression match counted,
so random 16-digit ids were 100% `Credit Card`.

Under `adjusted_sample` skewness is the adjusted Fisher-Pearson sample skewness,
from three values, and kurtosis the adjusted Fisher sample excess kurtosis, from
four, as pandas computes them. Through 0.12 both divided population moments by
the sample standard deviation.

A report that records neither reads back with both unknown, and Python's
`compare()` reports `comparable: None` against a current report. Every engine
and input path records the same values. The fields are additive and not
`required`, so stored v1 reports remain valid; an explicit `null` is malformed,
as for `text_length_unit`.

## v1 additive change: `temporal_pair` hint kind

`SemanticHintKind`, the `kind` of a `semantic_hint_bindings` entry, gains the
value `temporal_pair` in both dialects. Each column named by a `temporal_pairs`
entry is recorded once with this kind.

The enum gains a value, so stored v1 reports remain valid. A reader built
before this change rejects a report that contains the new value, as it would
any enum value it does not know. Consumers matching on `kind` must accept
`temporal_pair`.

## v1 additive change: `analysis_settings`

Both dialects gain a top-level `analysis_settings` object recording the
settings a report was profiled with that move its scores on unchanged data and
are recorded nowhere else in it (#1010):

| field | values | meaning |
| --- | --- | --- |
| `pattern_locale` | `"none"`, `"CA"`, `"DE"`, `"FR"`, `"GB"`, `"IT"`, `"US"` | the locale detected patterns were ranked with, which the validity score reads; `"none"` when no locale was given |
| `columns` | `{"selection": "all"}` or `{"selection": "listed", "names": [...]}` | the columns the run profiled: every column, or a `columns=` projection in the order given. A projection that names a missing column is refused, so with `"all"` a column without a profile was not in what the run read |

`metric_semantics` records how a release defines its measurements;
`analysis_settings` records what the caller chose. Score weights live in the
quality assessment and semantic hints in the hint bindings, so neither is
repeated here.

The object is absent from documents written before 0.13, whose settings are
unknown rather than the defaults, and from a report built directly with
`ProfileReport::new` rather than through a profiling run. An explicit `null`,
an object without `pattern_locale` or `columns`, an unknown locale value, and a
`columns` object of another shape are malformed.
A field a later release adds is ignored by this reader. Stored v1 reports
remain valid.

## v1 additive change: `metric_semantics.range_rule_count` and the accuracy rule units

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `range_rule_count` | `"violating_values"` | what the range and sign rules behind the accuracy score count |

`quality.metrics.accuracy` gains the two counts it defines (#1005):

| field | meaning |
| --- | --- |
| `rule_values_checked` | numeric values, a literal past the `f64` range included, of the columns a range rule (`age`, percentage, `count`, `year` names) or the sign rule (`positive_columns`) applies to |
| `rule_violating_values` | of those, the values breaking at least one rule, each counted once |

A document that records a nonzero `rule_values_checked` without
`rule_violating_values` is refused by the reader and the schema: reading it as
0 violations would state a result it does not hold. Every release that writes
the first field writes both.

The accuracy score subtracts `100 * rule_violating_values / rule_values_checked`
from `100 - outlier_ratio` (9 violating values of 20 take off 45 points);
columns under no rule add nothing to either side,
and with no such column the rules take nothing off. Through 0.12 every rule
failure counted, a negative percentage hinted positive twice, and the failures
were divided by `numeric_values_checked`, the numeric values of every column,
so clean columns beside a broken one raised its score. `range_violations` and
`negative_values_in_positive` keep counting failures per rule, as diagnostics.

A report that records no `range_rule_count` reads back with it unknown, and a
quality gate leaves the accuracy and overall score rules over it
`definition_not_comparable`. Both counts default to 0 when absent, and such a
document still scores its range and sign failures over
`numeric_values_checked`, as the release that wrote it did. The fields are
additive and not `required`, so stored v1 reports remain valid; an explicit
`null` for `range_rule_count` is malformed, as for `text_length_unit`.

## v1 additive change: `metric_semantics.key_uniqueness_units` and `key_values_checked`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `key_uniqueness_units` | `"non_null_values"` | what `key_uniqueness` divides the key column's distinct values by |

`quality.metrics.uniqueness` gains `key_values_checked`, the non-null values of
`key_column` (#1005). `key_uniqueness` is the key's distinct values over them,
so a nullable key no longer loses uniqueness for the nulls completeness already
counts: 100 distinct ids and 100 nulls score 100, where 0.12 reported 50. A key
column holding no value is still named, with `key_values_checked` 0, and its
`key_uniqueness` is `null` (through 0.14 it held a placeholder `100.0`): the
uniqueness score then rests on the duplicate-row component alone, or the
dimension is unassessed without one.

A report that records no `key_uniqueness_units` reads back with it unknown, and
a quality gate leaves the uniqueness and overall score rules over it
`definition_not_comparable`. `key_values_checked` is absent when no key column
was identified, and on documents written before it, whose `key_uniqueness`
divided by every row and still scores as recorded. Both fields are additive and
not `required`, so stored v1 reports remain valid; an explicit `null` for
`key_uniqueness_units` is malformed, as for `text_length_unit`.

## v1 additive change: `metric_semantics.outlier_units` and `outlier_values_checked`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `outlier_units` | `"tested_values"` | what `outlier_ratio` is measured over |

`quality.metrics.accuracy` gains `outlier_values_checked`, the finite numeric
values of the columns that reached `outlier_min_samples` (#1005). With none, no
outlier test ran: `outlier_ratio` is 0 and carries no signal, and the component
takes nothing off the score. Through 0.12 that 0 read as a measurement.

The accuracy dimension is now assessed when one of its components had units: an
outlier test ran, or a range or sign rule applied to a value
(`rule_values_checked`). Numeric values neither component examined no longer
assess it, so a source whose only numeric columns are shorter than
`outlier_min_samples` and fall under no rule reports accuracy as unassessed,
where 0.12 scored it 100. The overall score then renormalizes over the other
dimensions, as for any unassessed one.

A report that records no `outlier_units` reads back with it unknown. Through
0.14 a quality gate left the accuracy and overall score rules over it
`definition_not_comparable`; since outliers are reported unscored
(`accuracy_scoring: "rules_only"`), neither `outlier_units` nor
`outlier_spread` holds a score open, and `accuracy_scoring` separates a
baseline that scored them. `outlier_values_checked` is absent on documents
written before it; those are assessed and scored as their release did. The
field is additive and not `required`, so stored v1 reports remain valid; an
explicit `null` for `outlier_units` is malformed, as for `text_length_unit`.

## v1 additive change: `metric_semantics.key_column_source`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `key_column_source` | `"declared"` | which column `key_uniqueness` may measure |

`key_uniqueness` now measures only a declared key: the first `identifier_columns`
entry the source has (#1065). Through 0.12, with none declared, the first column
whose name had an `id`, `key` or `pk` word was the key. A name cannot tell a
table's key from a foreign key, so a `customer_id` listed before `order_id` was
scored as the table key, and the same clean orders table scored 100 or 94.38
depending on column order. Without a declared key, `key_column` and
`key_values_checked` are absent, `key_uniqueness` is `null` (through 0.14 it
held a placeholder `100.0`), and the
uniqueness score rests on the duplicate-row component alone, or the dimension
is unassessed without one. Declare the key to have it scored:
`profile(..., identifier_columns=["order_id"])`.

A report that records no `key_column_source` reads back with it unknown, and a
quality gate leaves the uniqueness and overall score rules over it
`definition_not_comparable`. `findings()` lists its `key_duplicates` rule as
`unrecorded` rather than judging a key that may be a guess from column names.
Documents written before it keep their key and score as recorded. The field is additive and not `required`, so stored v1
reports remain valid; an explicit `null` for `key_column_source` is malformed,
as for `text_length_unit`.

## v1 additive change: `metric_semantics.statistic_rounding`

`metric_semantics` gains `statistic_rounding`, with the one value
`"four_decimals_twelve_significant"`: every column's `mean`, `std_dev`,
`variance`, `skewness` and `kurtosis` are serialized at 4 decimal places and at
most 12 significant digits (#1178). Through 0.13 they kept 4 decimal places at
any magnitude, where the order values were accumulated in could change the last
serialized digits between input routes.

A report that does not record it reads back with the definition unknown, and
Python's `compare()` reports `comparable: None` against a current report. Every
engine and input path records the same value. The field is additive and not
`required`, so stored v1 reports remain valid; an explicit `null` is malformed,
as for `text_length_unit`.

## v1 additive change: `metric_semantics.accuracy_comparison`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `accuracy_comparison` | `"exact_values"` | how the accuracy score compares a value with its outlier fences and its range and sign bounds |

The accuracy score now compares each value as written (#1199): outliers are
counted with the exact Tukey fences a column's `outlier_count` uses, and a
value whose nearest `f64` equals a range or sign bound is compared with it by
its digits. Through 0.13 both comparisons went through the value's nearest
`f64`, so `100.000000000000000001` in a percentage column broke no rule, and a
64-bit integer past 2^53 could land on the wrong side of a fence. A column
whose source declared a decimal (`native_type`) is read as a decimal with or
without statistics (#1268); a pandas `object` column of `Decimal` values
declares none and is read as text when statistics are not requested. The same
bytes can therefore score lower on accuracy, and overall, than they did.

A report that records no `accuracy_comparison` reads back with it unknown, and
a quality gate leaves the accuracy and overall score rules over it
`definition_not_comparable` (#1237), so a baseline saved by 0.13 does not fail
the gate on unchanged data. Regenerate the baseline with the current release
to have those rules decided again. The field is additive and not `required`,
so stored v1 reports remain valid; an explicit `null` for
`accuracy_comparison` is malformed, as for `text_length_unit`.

## v1 additive change: `metric_semantics.json_number_reading`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `json_number_reading` | `"literal_digits"` | how a JSON number whose value its nearest `f64` does not hold is read |

A JSON number with more digits than an `f64` holds, like
`1000000000000000.01`, or one below its range, like `1e-400`, is now read from
its literal digits, as a CSV cell with the same text is (#1166). That covers a
field of a JSON or JSONL record on every route and a database JSON cell
(#1168); a number nested in an array or object keeps its `f64`. Through 0.13
such a number was read as its nearest `f64`, so distinct literals could count
as one value and duplicate rows, and lost their decimal places; a literal
written as `1e+20` now keeps its decimal point, which a column of
comma-decimal text counts as a mixed separator. The same bytes can therefore
score differently on consistency, precision, uniqueness, accuracy and overall
than they did.

A report that records no `json_number_reading` reads back with it unknown, and
a quality gate leaves the consistency, precision, uniqueness, accuracy and
overall score rules over it `definition_not_comparable` (#1243), so a baseline saved by 0.13
does not fail the gate on unchanged data. The definition is recorded for every
source format, but the gate compares it only when either side's source may
hold a JSON number: a JSON or JSONL source, a database query, or a source
whose kind or format the side did not record (#1317). A CSV, Parquet, Arrow
or DataFrame source on both sides decides those rules without it. Regenerate
the baseline with the current release to have those rules decided again. The
field is additive and not `required`, so stored v1 reports remain valid; an
explicit `null` for `json_number_reading` is malformed, as for
`text_length_unit`.

## v1 additive change: `metric_semantics.sampled_score_estimator`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `sampled_score_estimator` | `"population_weighted"` | how a score computed over a retained sample estimates the score over every scanned value |

A column keeps at most 10,000 of its non-null values for the sampled
dimensions: consistency, accuracy, timeliness, validity and precision.
Through 0.13 their scores pooled those samples, so a column counted as many
values as its sample kept, and a sparse column read in full weighed as much
as a dense one sampled from many more values. The score could then fall
outside its own `score_bounds` (#1293). Each column's sampled counts are now
scaled to its non-null values in the source, which is the score the bounds
cover, so the score lies within its interval. A source whose samples hold
every value scores as before. Only the scores change: the metric values
beside them, such as `data_type_consistency` and `format_violations`, still
describe the sample.

A report that records no `sampled_score_estimator` reads back with it
unknown, and a quality gate leaves the consistency, accuracy, timeliness,
validity, precision and overall score rules over it
`definition_not_comparable`, so a baseline saved by 0.13 does not fail the
gate on unchanged data. The gate compares it only when either side's score
was computed over a sample of the values the scan read, or its coverage was
not recorded (#1317): a score over every value read is the same under either
estimator, however much of the source the scan read.
Regenerate the baseline with the current release to have those rules
decided again. The field is additive and not `required`, so
stored v1 reports remain valid; an explicit `null` for
`sampled_score_estimator` is malformed, as for `text_length_unit`.

## v1 additive change: `metric_semantics.date_statistics`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `date_statistics` | `"every_value"` | which values a date column's `min_datetime`, `max_datetime`, `duration_days`, year, month, weekday and hour distributions and `slash_date_order` are computed over |

The file, Arrow and streaming engines keep at most 10,000 values of each
column. Through 0.13 they computed a date column's statistics from those
values, so on a larger source a date outside them was missing from
`min_datetime` and `max_datetime`, the distributions counted the sample, and
the slash order was decided from it, while the same data profiled in memory
reported every value (#1297). The statistics are now computed over every
non-null value read, on every engine. A source whose sample held every value
reports as before.

The timeliness score, its `score_bounds` and the start/end comparison read a
date column's slash dates in the `slash_date_order` these statistics record
(#1305). They used to decide an order of their own from the retained sample,
so on a larger source a value outside it that settled the order was missed,
and the score read every ambiguous date the other way round from the report.
A column named as temporal but typed other than date has no date statistics,
and its order is still decided from the values held for it.

A `max_date_age` rule reads the record: with it, the newest date covers every
value read, so a stale one fails on a complete scan. A report that records no
`date_statistics` reads back with it unknown, and the rule keeps its earlier
reading, `evidence_incomplete` (`quality_sampled`) for a stale date on a
column larger than its sample. The field is additive and not `required`, so
stored v1 reports remain valid; an explicit `null` for `date_statistics` is
malformed, as for `text_length_unit`.

## v1 additive change: `metric_semantics.outlier_spread`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `outlier_spread` | `"nonzero_iqr"` | which columns the outlier test behind `outlier_ratio` runs on |

The outlier test now skips a column whose first and third quartiles are one
value (#1304), as it skips one below `outlier_min_samples`: its values add
nothing to `outlier_values_checked`. With an IQR of 0 the Tukey fences sit on
that quartile, so a column of 75% zeros and 25% fives reported a quarter of
its values as outliers, and one value more or less on either side of 75%
moved the accuracy score between 75 and 100. Such a column now leaves the
outlier component, and a source whose only tested columns were like it
reports accuracy from its range and sign rules alone, or unassessed without
them. A column's own `outlier_count` statistic is unchanged.

On a sampled source the full scan's fences come from the source's quartiles,
which the sample only estimates. The accuracy interval in `score_bounds` now
covers them: each quartile is bounded by two sample values, and the interval
runs from the share outside the widest fences those bounds allow to the share
outside the narrowest. Where the bounds leave open whether the source's
quartiles coincide, the accuracy interval is absent and a gate rule on it is
inconclusive. An interval is as wide as before when no value lies between
those fences, and wider on a column whose fences cut through dense values.

`score_bounds` gains `open_dimensions`, the dimensions the sample left
unassessed that a scan of every value may assess, such as accuracy on a
sample whose quartiles coincide drawn from a source whose quartiles may not.
Such a dimension would enter the overall score with its weight, so while one
of them stays unassessed and carries a positive weight, the overall interval
is absent and a gate leaves the overall score rules `evidence_incomplete`
(`quality_sampled`). The rule reads the weights in force when the gate runs,
so a weight set after profiling decides it too. The list is absent when the
sample settled every dimension, and on documents written before it, which
had no such case.

A report that records no `outlier_spread` reads back with it unknown, and a
quality gate leaves the accuracy and overall score rules over it
`definition_not_comparable`, so a baseline saved by 0.13 does not fail the
gate on unchanged data. The gate compares it only when either side's outlier
test may have met a column whose quartiles coincide (#1317): a numeric
column with values whose exact quartiles coincide, are estimates or were not
recorded, or any column when the accuracy score was computed over a sample
of the values the scan read. Where every numeric column records distinct exact quartiles, both
definitions test the same columns, and the rules decide without it.
Regenerate the baseline with the current release to have those rules decided
again. The field is additive and not `required`, so
stored v1 reports remain valid; an explicit `null` for `outlier_spread` is
malformed, as for `text_length_unit`.

## v1 additive change: `generator`

Both dialects gain a top-level `generator` object naming the dataprof build
that produced the report (#907):

| field | values | meaning |
| --- | --- | --- |
| `version` | string | the dataprof package version |
| `commit` | string | the full git hash the build was compiled from |
| `dirty` | boolean | whether the compiled Rust sources (`Cargo.toml`, `Cargo.lock`, `crates/`) had uncommitted changes when it was built |

A development build carries the version of the release it follows, so
`version` alone cannot tell them apart; `commit` and `dirty` can. Both are
absent where the build did not record them: a crate built from a package, an
sdist, or a build without a usable `git`. The Python extension records them;
a Rust program built against the crates records `version` alone.

A stored report keeps the generator it was written with. The object is absent
from documents written before 0.13. An explicit `null`, for the object or for
`commit` or `dirty`, a missing `version`, and a value of the wrong type are
malformed. A field a later release adds is ignored by this reader. Stored v1
reports remain valid.

## v1 additive change: `source_identity`

Both dialects gain a top-level `source_identity` object recording which data
the report describes (#866). `data_source` and `source` name a location; the
data behind a path or a table name can change between the check and the
promotion, so a pipeline needs an identity of the data itself to compare with
what it promotes.

| field | values | meaning |
| --- | --- | --- |
| `version` | string | the version of the source the caller supplied (`source_version=`, `--source-version`), recorded verbatim: a table snapshot ID, a commit version, a load or batch ID |
| `http` | object | HTTP validators observed during a remote HTTP read; absent when no HTTP read happened |
| `http.etag` | string | the HTTP `ETag` header verbatim as sent by the server (including quotes and any weak `W/` prefix); absent when the server sent none |
| `http.last_modified` | string | the HTTP `Last-Modified` header verbatim as sent by the server; absent when the server sent none |
| `http.pinned` | boolean | `true` when every byte the report read came from one single HTTP response (streaming CSV/JSON/JSONL) or from ranged responses verified against a strong `ETag` (HTTP Parquet with a strong `ETag`); `false` otherwise |
| `parts_size_bytes` | integer | total byte length of all parts |
| `part_count` | integer | number of files in a Parquet dataset |
| `parts_sha256` | string | lowercase hexadecimal SHA-256 of ordered part names and sizes |
| `content_sha256` | string (`^[0-9a-f]{64}$`) | lowercase hexadecimal SHA-256 digest of the raw input bytes (matching `sha256sum`) |

For a directory or list of Parquet parts, `data_source` is a file source
with the directory path or the label `<parquet parts>`. Its `size_bytes` is
the sum of file sizes. It omits `modified_at` and `parquet_metadata`.
In lexical filename order (ties by path), hash each UTF-8 basename's byte
length, its bytes, then the part size in bytes. Both integers are unsigned
64-bit little-endian. Renames can change this digest. Replacing a part by
another of equal size under the same name leaves it unchanged.
Datasets refuse content hashing. A single file omits all three dataset fields.

dataprof records `version` verbatim. Complete CSV, JSON and JSONL reads
from a file, buffer or reader record `content_sha256` in pass by default.
Set `content_digest=false` to disable it. Early stops omit the text digest.
For Parquet, `content_digest=true` hashes the whole file or buffer even with
a row cap. File digests require unchanged size and mtime across the reads.
DataFrame and Arrow inputs record caller versions only.
Local-file reads (both synchronous `analyze_file` / `profile` and asynchronous
`profile_file`, across CSV, JSON, JSONL, and Parquet) record a `file` source
with `path`, `format`, `size_bytes` from filesystem metadata, and
`data_source.modified_at` in the canonical document as RFC 3339 UTC with second
precision (e.g. `2026-12-01T14:03:00Z`), leaving `modified_at` absent when the
platform or filesystem provides no mtime. The `source_identity` object is absent from every
document written before 0.14. Each member names its kind of identity; a later
release may add others, and this reader ignores members it does not know, so an
object holding none it knows reads back as `{}`. An explicit `null`, for the
object, for `version`, for `http`, for `http.etag` / `http.last_modified`, or
for `content_sha256`, a missing or non-boolean `http.pinned`, a malformed
`content_sha256` (anything other than 64 lowercase hexadecimal digits), and a
value of the wrong type are malformed.

The identity is provenance, not a metric: two input paths over the same
logical data carry different identities, so like `data_source` it stays
outside the serialized-value parity comparison. Stored v1 reports remain
valid.

## v1 additive change: `csv_metadata`

A CSV report records how its source was split into fields (#1100). The Rust
dialect carries it as `data_source.csv_metadata` on a `file`, `bytes` or
`stream` source; the Python dialect carries the same object as a top-level
`csv_metadata`.

| field | values | meaning |
| --- | --- | --- |
| `delimiter` | one character | the delimiter the reader split records on |
| `encoding` | `utf-8`, `latin-1`, or `windows-1252` | CSV encoding explicitly selected by the caller |
| `skip_lines` | integer | lines the caller asked to skip before the header (`csv_skip_lines`, 0.17+); absent when none |
| `delimiter_detection` | object | present when detection chose the delimiter; absent when the caller set it (`csv_delimiter`) |
| `delimiter_detection.delimiter` | one character | the delimiter detection chose |
| `delimiter_detection.header_fields` | integer | fields the chosen delimiter splits the header into: 1 when no candidate splits it, 0 when the sampled source holds no header record |
| `delimiter_detection.runner_up` | one character | another candidate that splits the header and keeps as many sampled records at the header's width, so structure alone does not tell the two apart; absent when the choice was clear |
| `delimiter_detection.unlisted_delimiter` | one character | when no candidate splits the header, a punctuation character outside the candidates that occurs as often in the header as in every sampled record; absent for an ordinary one-column source |

Detection tries comma, semicolon, tab and pipe, and these fields do not change
which one it picks. `findings()` reports `delimiter_ambiguous` when
`runner_up` is present and `header_not_split` when `unlisted_delimiter` is.

The object is absent for a source that is not CSV, and from every document
written before 0.14. For a CSV `file`, `bytes` or `stream` source without it,
`findings()` lists both rules as not evaluated (`unrecorded`) rather than
passing them. Like the rest of `data_source`, it is provenance and stays
outside the serialized-value parity comparison, although every CSV engine and
input path records the same object for the same source. Stored v1 reports
remain valid.

## v1 widening: optional stream `source_system`

`data_source.source_system` on a `stream` source is no longer required (#1219).
It is present when the caller declared the system the stream came from (`http`
for `profile_url`, `arrow_c_stream` for an Arrow stream) and absent when it
declared none. Report assembly used to write `http` for every undeclared
source, so a report claimed a network read for data that never crossed one.

In the same change (#1219), an async source that is a buffer already in memory
and declares no system records a `bytes` source, with the buffer's length as
`size_bytes`, as the synchronous bytes route does. `dataprof.asyncio.profile_bytes`
now records the same `bytes` source as `dataprof.profile` for the same input.
Likewise, `Profiler::profile_file` and `dataprof.asyncio.profile_file` record a
`file` source with `path`, `format`, `size_bytes`, and `modified_at` from
filesystem metadata for CSV, JSON, JSONL, and Parquet (#866), matching the
synchronous file route. Historical v1 reports written with `type: "stream"` and
`source_system: "file"` remain valid and read back unchanged.

This is a widening: stored v1 reports remain valid, and a stored `http` value
reads back unchanged. A consumer that read `source_system` as always present
must treat it as optional; absent means "not recorded", never `http`.

## v1 additive change: stream `format`

A `stream` source records the format it was parsed as in
`data_source.format` (#1042): `csv`, `json` or `jsonl` for the async stream
routes (`profile_url`, `profile_stream`), and `arrow` for an Arrow C
stream (#1230). It is absent in every document written before 0.14. `arrow` is
a new `FileFormat` value: no file, bytes or URL route records it, and a reader
built before 0.14 reads it as an unknown format.

The baseline gate reads a CSV stream as declaring its columns, as it reads a
CSV `file` or `bytes` source: its header lists every column however few rows
were read, so a capped async CSV run can fail a missing required column or an
added one rather than leaving it `evidence_incomplete`. It reads an Arrow
stream the same way, since the stream's schema lists every column before the
first batch. A stream without `format`, and a JSON or JSONL one, covers only
the records read, as before.
Like the rest of `data_source`, it is provenance and stays outside the
serialized-value parity comparison. Stored v1 reports remain valid.

## v1 additive change: summary `source_format`

The Python dialect, the flat `to_dict()` summary, records the format of a
`file`, `bytes` or `stream` source as a top-level `source_format` (#1028): the
value the Rust dialect carries in `data_source.format`. It is absent for a
`query` or `dataframe` source, for a stream that recorded no format, and in
every summary written before 0.14.

The baseline gate reads a summary's column set with the rule it applies to the
Rust dialect: a CSV or Parquet `file` or `bytes` source, and a CSV, Parquet or
Arrow `stream`, declare every column however few rows were read. A capped CSV
run kept as a summary baseline can then fail a removed or added column rather
than leave it `evidence_incomplete`. A summary without `source_format` covers
only the rows read, as before. Like `data_source`, it is provenance and stays
outside the serialized-value parity comparison. Stored v1 reports remain
valid.

## v1 additive change: `columns_declared`

A dataframe source records whether it listed its columns before its rows
(#1469): `data_source.columns_declared` in the Rust dialect, a top-level
`columns_declared` in the flat summary. It is `true` for a frame, an Arrow table
or a mapping of columns, and `false` for a list of records, whose columns are
the keys of the records read. Another kind of source does not record it.

The gate's column rules read a capped source with `false` as covering only the
rows read. Without the field, a Rust document covers its columns unless its
`source_library` is `python`, which both a list of records and a mapping of
columns recorded, and a flat summary covers them only on a complete scan. Stored
v1 reports remain valid.

## v1 additive change: summary `exact_dimensions`

The Python dialect, the flat `to_dict()` summary, records
`quality.exact_dimensions` beside `quality.sampled_dimensions` (#1027): the
components computed from every scanned row, in the same labels. For a `Mixed`
confidence it is the Rust dialect's `exact_dimensions`; an exact assessment
lists every component carrying signal, and an approximate one none. It is
absent when the coverage is not recorded, and in every summary written before
0.14.

With both lists recorded, a summary's readers (`compare()`, a summary
baseline in the gate, and findings) apply the rule the Rust dialect already
follows: a component carrying signal that neither list names has
`coverage_unrecorded` coverage, and so has any score that weighs it. A summary
without `exact_dimensions` keeps reading a component that is not listed as
sampled as exact. Stored v1 reports remain valid.

## v1 additive change: column `native_type`

Both dialects carry an optional `native_type` object on each column (#906):
the type the source declared for the column, which `data_type` does not keep.
Several declared types profile as one `data_type`, so an Arrow
`decimal128(12, 2)` column is `Float` and a `timestamp[us, tz=UTC]` column is
`Date`; `native_type` says which one the source declared.

| field | meaning |
| --- | --- |
| `system` | the type system the declaration belongs to |
| `name` | the type as that system spells it |

| `system` | sources | `name` |
| --- | --- | --- |
| `arrow` | Arrow tables, record batches and streams, polars frames, ADBC results, Parquet files and buffers, local or remote | the name pyarrow prints for the type: `decimal128(12, 2)`, `timestamp[us, tz=UTC]`, `dictionary<values=string, indices=int32, ordered=0>` |
| `pandas` | pandas DataFrames | the column's dtype as pandas prints it: `int64`, `object`, `datetime64[ns, UTC]`, `Int64`, `category` |
| `postgresql`, `mysql` | the database connectors | the server's type name as the driver reports it: `NUMERIC`, `INT4`, `TIMESTAMPTZ`, `DECIMAL`, `BIGINT UNSIGNED` |

A field that declares an Arrow extension type is named as the extension,
`extension<arrow.uuid>` rather than the `fixed_size_binary[16]` that stores it,
also as the child of a list, struct or map. pyarrow appends the parameters of a
parameterized extension (`arrow.fixed_shape_tensor[value_type=int32, ...]`);
the report keeps the name only. A Parquet column carries the Arrow type its reader produced from the file's
schema, which keeps the Arrow schema the writer stored with the file. A pandas column records its dtype rather than the Arrow type the profiler read,
because an `object` column declares no type for its values: pyarrow infers one
from them. Only `df.columns` are profiled; the index is excluded (call
`reset_index()` to profile index levels as columns).

The field is absent when the source declares no type: CSV, JSON and JSONL in
every engine, Python dicts and lists of records, and SQLite, whose driver reads
a declared type into a few classes and reports the first value's storage class
for an expression or a declaration it does not know. It is also absent in every
report written before 0.14. Both values are strings, so a report that names a
system this build does not know still loads.

A declared text type decides one thing about the profile: when the column is
typed numeric (see `declared_text_typing`).

The declaration is provenance, not a metric. Two input paths over the same
logical data declare different types or none, so it stays outside the
serialized-value parity comparison. Stored v1 reports remain valid.

## v1 additive change: `analysis_settings.metric_packs`

`analysis_settings` gains an optional `metric_packs` list (#1030): the metric
packs the run computed, from `"schema"`, `"statistics"`, `"patterns"` and
`"quality"`. `"schema"` is always listed, since every run computes it, and the
packs follow that fixed order. An empty `quality_dimensions` selection drops
`"quality"`, as the run then computes no quality.

The packs move a score on unchanged data. Without `"patterns"` no column has
detected patterns, so validity is not assessed and the overall score averages
the other dimensions. `compare()` lists the packs under `configuration`. The
baseline gate reads them for the validity score, and for the overall score
when validity is assessed on one side only: when both sides record their
packs and only one ran `"patterns"`, the rule is `setting_changed` on
`metric_packs`.

The field is absent from every report written before 0.14, whose packs are
unknown rather than all four. An explicit `null` and an unknown pack name are
malformed. Stored v1 reports remain valid.

## v1 additive change: `analysis_settings.temporal_pairs`

`analysis_settings` gains an optional `temporal_pairs` list (#1029): the
start/end column pairs the run declared through `temporal_pairs`, each as
`{"start": "...", "end": "..."}`. Timeliness counts a row whose start date
falls after its end date, so pairing the same columns differently moves the
score on unchanged data. The `temporal_pair` hint bindings already named the
columns; this records which column pairs with which.

The writer lists each pair once, sorted by start then end, since the
calculator compares a repeated pair once and in any order. Direction is kept:
a reversed pair counts the opposite rows. The list is empty when no pairs were
declared.

`compare()` lists the pairs under `configuration`, comparing them as a set of
directed pairs. The baseline gate compares them for the timeliness and the
overall score when both sides record them. Against a side that does not, it
keeps the earlier rule: two empty pair-column lists agree, and anything else
is `setting_unrecorded` on `temporal_pairs`.

The field is absent from every report written before 0.14, whose pairs are
unknown. An explicit `null` or a pair without a string `start` and `end` is
malformed. Stored v1 reports remain valid.

## v1 additive change: `quality.columns_without_value_checks`

The quality block gains an optional `columns_without_value_checks` list in both
dialects (#1134): the columns whose values no value-level check read, each as
`{"column": "...", "reason": "..."}`, in column order. The one reason is
`"nested"`: a struct, list or map column is counted and nothing more (#637).
Its nulls count toward completeness and its values toward duplicate rows, but
consistency, validity, accuracy, precision, timeliness and key uniqueness
never read them, so those dimensions say nothing about their values. Before
this, a source whose payload sat in such columns scored 100 with nothing in the
report saying so.

The list is empty when every column was checked. Every engine and input path
records the same list for the same columns. The text and HTML renderings in
Python (`repr()`, `to_markdown()`, `to_html()`, `to_llm_context()`) print a
note next to the score when it is not empty.

The field is absent from every report written before 0.14, which did not
record it. An explicit `null` and an unknown reason are malformed. Stored v1
reports remain valid.

## v1 additive change: `largest_gap`

The Rust dialect's `DateTime` statistics gain an optional `largest_gap`
(#1300): the longest stretch between two consecutive distinct days of the
column, as `{"days": 30, "from": "2024-01-31", "to": "2024-03-01"}`. `from` is
the last day before the gap and `to` the first day after it. A contiguous daily
column has a gap of `1`, and a column holding a single distinct day a gap of `0`
from that day to itself. When several gaps are equally long, the earliest is
reported. A datetime counts on its UTC day, as in the other date statistics,
and ambiguous slash dates are read in the column's order.

The gap is computed over every value read, as `metric_semantics.date_statistics`
records for the other date statistics, so every engine and input path reports
the same gap for the same values. A daily file that loses a period from the
middle of its range keeps its newest date and most of its rows; this is where
it shows, and the `max_date_gap` gate rule reads it.

Absence means no value parsed as a date, the column's dates span more than
10,000 distinct years (the profiler keeps one bitmap of days per year and stops
past that), or the report predates 0.14. Older flat summaries omitted date
statistics and so carried no gap; current flat summaries carry `largest_gap`
inside `columns[].stats`. The field is additive and not `required`, so stored
v1 reports remain valid.

## v1 additive change: `duplicate_rows_exact_limit`

`quality.metrics.uniqueness` gains an optional `duplicate_rows_exact_limit`
(#1292): the distinct rows the full-stream row tracker counts exactly before
`duplicate_rows` becomes an estimate. It is `1000000` unless the caller set
`duplicate_rows_exact_limit` when profiling, and the flat summary carries it
under the same name in `quality.uniqueness`. A limit the caller set is kept
under memory pressure, so `duplicate_rows_approximate` is false whenever the
source has no more distinct rows than the limit.

Absence means no row tracker counted the rows (the duplicate count came from
the retained sample), or the report predates 0.14. The field is additive and
not `required`, so stored v1 reports remain valid.

## v1 additive change: `analysis_settings.unique_count_exact_limits`

Both report dialects record explicit exact distinct limits as a map from column
names to counts in `analysis_settings.unique_count_exact_limits` (#1330).
The map is omitted when the caller configures no limits, including on older
reports. It records the requested limit even when the count became approximate.
Read `unique_count_is_approximate` on the column to tell whether its exact set
was retained. A nested column may have no distinct count.

## v1 additive change: `composite_keys` and `analysis_settings.unique_keys`

A report profiled with `unique_keys` holds a report-level `composite_keys`
array in both dialects (#1330), one entry per requested group of columns:
`columns`, `rows_counted`, `rows_skipped_all_null`, `distinct_keys`,
`repeated_rows`, `distinct_repeated_keys`, `is_exact` and
`sample_repeated_keys` (at most five keys, each a list of canonical cell
strings with `null` for a null cell). `analysis_settings.unique_keys` records
the groups and the exact limit. Both are omitted when no group was requested,
including on older reports: absent means not analyzed.

Cells are compared through the canonical value encoding of #1347, so values
equal under it (`1.5` and `1.50`, an integer and the same float, a text cell
and the same typed Arrow value) are one key value on every input path. A
column's `unique_count` compares cells as written, so a one-column group can
report fewer `distinct_keys` than that column's `unique_count`. Past the exact
limit, `distinct_keys`, `repeated_rows` and `distinct_repeated_keys` are lower
bounds and `is_exact` is `false`. A repeat can be a 128-bit hash collision,
with probability about `n^2 / 2^129` over `n` distinct keys.

An ambiguous slash date (`01/02/2024`) is read in its column's
`slash_date_order` over the rows read, and day first when that is
`assumed_day_first` or `mixed` (#1470). When two columns of a group hold such
dates and settle on opposite orders, the entry has
`"slash_order_conflict": true`, its counts read the dates day first, and a gate
leaves the group not evaluated. The field is omitted otherwise.

When a column of the group matches a pattern that the `sensitive_pattern`
finding treats as sensitive (contact, financial, US SSN, or Italian codice
fiscale), the entry lists no sample: `sample_repeated_keys` is empty and
`samples_withheld` holds the `column` and, as `reason`, the pattern name. The
check runs over the rows and over the sampled values, whether or not the
`patterns` pack ran, and the counts are unchanged. A gate result carries the
same field in `key.repeats`. It is omitted otherwise. Reports saved before this
change keep the samples they hold.

## Counting values outside inclusive bounds

A numeric column profiled with `value_bounds` can carry
`"value_bounds": {"min": 0.0, "max": null, "below_min": 2, "above_max": 0}`
in both report forms. A null threshold disables that side and leaves its
counter at zero. An absent object means no usable counts. This includes
older reports, columns without numeric statistics and withheld values.
The thresholds stay with the counts and are omitted from analysis settings.

Counts cover the same parsed, finite values as the extremes. Comparisons use
exact statistics when available and the gate's rounded float precision
otherwise. A failed `min_value` or `max_value` check can include
`violation_count` when its threshold matches. The extreme remains
`observed` and decides the verdict. The check's scan evidence also applies
to the count. Each group uses its own population. Report comparisons include
`below_min` and `above_max` only for matching declared thresholds.

## v1 additive change: `value_counts` and `analysis_settings.value_counts`

A report profiled with `value_counts` carries an optional `value_counts` object
on each named column profile in both report dialects (#1067), and records the
requested caps in `analysis_settings.value_counts`. Both are omitted when not
requested, including on older reports: absent means not requested.

`value_counts` is a tagged object with `state` and `limit` (1 to 1,024, default
64):

- `{"state": "complete", "limit": 64, "values": [{"value": "active", "count": 812}, ...]}`:
  every distinct non-null canonical value of the rows read, ordered by `count`
  descending then `value`. Nulls are not listed (`null_count` holds them under
  the report's null vocabulary). A column holding slash dates adds
  `slash_date_order` (`day_first`, `month_first`, `assumed_day_first` or
  `mixed`), the order they were read in: `value` carries the ISO date. Two
  reports that read them in different orders list different values for one cell.
- `{"state": "exceeded", "limit": 64}`: more than `limit` distinct non-null
  canonical values were seen; `values` is absent and the map was released.
  `slash_date_order` is added only when the other day/month reading of its slash
  dates stays within `limit`.
- `{"state": "withheld", "limit": 64, "reason": "Email"}`: pattern detection
  over the rows or the held distinct values matched a pattern treated as sensitive by
  `sensitive_pattern` (contact, financial, US SSN, or Italian codice fiscale),
  regardless of whether the `patterns` metric pack ran; `values` is absent and
  `reason` names the pattern.

A column with `value_counts.state = "withheld"` at table level cannot list
values inside a group. When either counts or group labels are withheld, any
repeated key containing that column omits its samples and records
`samples_withheld`.

Values use the canonical cell encoding shared with `unique_keys` (`1`, `1.0`,
and `1e0` collapse to `"1"`; `"01"` stays separate; booleans normalize to
`"true"`/`"false"`; text preserves case and surrounding spaces), so CSV text
and typed Arrow columns produce identical counts. Because `unique_count`
compares cells as written, the number of listed values in `value_counts.values`
can be fewer than `unique_count`.

## v1 additive change: `groups` and `analysis_settings.group_by`

A report profiled with `group_by` carries an optional top-level `groups` object
in both report dialects (#1154), and records the requested column list and
effective cap in `analysis_settings.group_by` (`{"columns": ["region"], "limit": 64}`).
Both are omitted when grouping was not requested, including on older reports:
absent means not requested, and an explicit JSON `null` is rejected as
malformed.

`groups` is a tagged object with `columns` (a list with one column name in the
first version), `state`, and `limit` (1 to 1,024, default 64):

- `{"columns": ["region"], "state": "complete", "limit": 64, "items": [{"key": ["EMEA"], "rows": 4120, "column_profiles": [...]}, {"key": [null], "rows": 12, "column_profiles": [...]}]}`:
  every distinct group of the rows read, ordered by `key` (non-null strings in
  lexicographic order, `null` last). Rows with a null in the grouping column
  form one group with `key: [null]` and count towards `limit`. Each item holds
  `key`, `rows`, and `column_profiles` (canonical `ColumnProfile` objects in
  the Rust dialect, flat `PythonColumnDocument` objects in the summary dialect),
  with no quality assessment, duplicate rows, composite keys, or row
  fingerprint. Distinct counts inside a group are exact up to 10,000 unless
  overridden by `unique_count_exact_limits`. A grouping column holding slash
  dates adds `slash_date_order` (`day_first`, `month_first`,
  `assumed_day_first`, or `mixed`), the order its keys were read in.
- `{"columns": ["region"], "state": "exceeded", "limit": 64}`: more than
  `limit` distinct groups were seen; `items` is absent and all group states
  were dropped while the whole-table report remains complete. `slash_date_order`
  is added only when the other day/month reading of slash-date keys stays
  within `limit`.
- `{"columns": ["email"], "state": "withheld", "limit": 64, "reason": "Email"}`:
  pattern detection over the grouping column's written rows or held distinct
  keys matched a sensitive pattern (contact, financial, US SSN, or Italian
  codice fiscale), regardless of whether the `patterns` metric pack ran;
  `items` is absent and `reason` names the pattern.

Keys use the same canonical cell encoding as `value_counts` and `unique_keys`.
`max_rows`, stop conditions, and sampling apply to the whole source, so the
group row counts sum to `execution.rows_processed`. What a missing group means:

| Scan and `groups.state` | Missing group meaning |
| --- | --- |
| Full scan (`source_exhausted: true`, `sampling_applied: false`, `error_count: 0`), `state: "complete"` | the group is absent from the source |
| Partial scan (`source_exhausted: false` or `sampling_applied: true`) | not observed |
| Records skipped (`error_count` above 0) | not observed: a skipped record may have held it |
| `state: "exceeded"` or `state: "withheld"` | not observed |

### Rules and comparison per group

A gate result can hold a rule applied to one group (`groups` in a policy file).
These additions are absent from the result of a policy without `groups`:

| field | value | meaning |
| --- | --- | --- |
| `checks[].group` | `["EMEA"]`, `[null]` | the key of the group the check is about |
| `checks[].code` | `groups_listed` | whether the report lists every group in scope. `observed` counts all listed groups, including excluded ones |
| `checks[].code` | `require_group` | a group named in `require` has rows |
| `checks[].code` | `forbid_removed_group` | a group the baseline lists still has rows |
| `checks[].code` | `exclude_group` | a group named in `exclude` was left out of the per-group rules, or is not in the rows read (`not_applicable` either way); `not_evaluated` when the report lists no groups or a partial scan leaves a date key's day and month order open |
| `checks[].code` | `override_group` | a group named in `overrides` had no rows (`failed`, or `evidence_incomplete` on a partial scan under `full_source`), conflicted with another entry (`group_key_conflict`), or could not be checked (`groups_unavailable`) |
| `checks[].reason` | `groups_unavailable` | the report lists no groups; `state` is `not_requested`, `exceeded` or `withheld` |
| `checks[].reason` | `group_key_conflict` | two `groups.overrides`, or an override and a `groups.exclude`, resolved to the same group under this report's key reading |

A `ReportDelta` (`compare()` in Python) carries `groups` when either side was
profiled with `group_by`: `columns`, `state`, `added`, `removed`, `not_observed`
and `common`. `not_observed` holds the keys one side lists and the other cannot
speak for, by the table above.

## v1 additive change: `metric_semantics.date_forms`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `date_forms` | `"spaced_iso_datetimes"` | which text forms read as dates |

The ISO datetime with a space for the `T` now reads as a date with a fraction
and a UTC offset, as the `T` form does: `2026-06-01 12:00:00+00:00`, the form
Python's `str()` writes for a timezone-aware datetime, and
`2026-06-01 12:00:00.250` (#1335). Through 0.13 only the plain
`2026-06-01 12:00:00` was a date, and these were text. Type inference, the
consistency check and the timeliness counts read them, so the same bytes can
type a column as a date that was text, and score differently on consistency,
timeliness and overall.

A report that records no `date_forms` reads back with it unknown, and a
quality gate leaves the consistency, timeliness and overall score rules over
it `definition_not_comparable`, so a baseline saved by 0.13 does not fail the
gate on unchanged data (#1340). The gate compares it only when either side may
hold such a value (#1317): a column typed as a date, a text column whose
longest value has 20 characters or more (the shortest such datetime,
`2026-06-01 12:00:00Z`, has 20), a column named by `temporal_columns` or
`temporal_pairs` of any type, since timeliness parses it, or a column whose
type or text lengths were not recorded, or any column on a report that
recorded no hints. Where every column is numeric, boolean, nested or short
text and none is named as temporal, both definitions read the same dates, and
the rules decide without it.
Regenerate the baseline with the current release to have those rules decided
again. The field is additive and not `required`, so stored v1 reports remain
valid; an explicit `null` for `date_forms` is malformed, as for
`text_length_unit`.

## v1 change: nullable `uniqueness.key_uniqueness`

`quality.metrics.uniqueness.key_uniqueness` (and `quality.uniqueness.key_uniqueness`
in the flat summary) now accepts `number` or `null`, and is emitted as `null`
whenever no key column was measured (no `key_column` identified, or
`key_values_checked` is `0`). Through 0.14.x it was serialized as a placeholder
`100.0` even though `uniqueness_score()` ignored it. Scores are unchanged.

When reading a saved report from 0.14.x or earlier that carries `key_uniqueness:
100.0` with `key_column: null` (or omitted, or with `key_values_checked: 0`),
both the Rust reader and Python's `from_dict()` normalize `key_uniqueness` to
`None`. Reports that name a `key_column` and either have `key_values_checked > 0`
or predate `key_values_checked` retain their recorded `key_uniqueness` value.

## v1 additive change: `metric_semantics.value_facts`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `value_facts` | `"scan_tallies"` | which values a column's `data_type`, `type_homogeneity`, `locale_number_count`, `zero_padded_count`, consistency, precision, accuracy rules, timeliness and value-driven semantic-hint bindings are counted over, how many zero-padded numbers make digit codes, and which dimensions carry `score_bounds` intervals |

The file, Arrow and streaming engines keep at most 10,000 values of each
column. Through 0.14 they typed a column read as text, classified its values,
and computed consistency, precision, accuracy rules and timeliness from those,
while the same data profiled in memory was measured from every value (#788). On
a larger source, one zero-padded code outside the sample, or a share of
numbers, dates or booleans at a type threshold, typed the column otherwise by
input route, and minority type, format, encoding, decimal-scale, accuracy rule
or timeliness violations outside the sample went unseen. Each engine now counts
the lexical, consistency, precision, accuracy rule, hint-binding and timeliness
facts of every non-null value it reads (`"scan_tallies"`), using
the same date reading for timeliness as the date statistics and comparing
start/end pairs row by row over every scanned row (#787, #1305). Thus
`data_type`, `type_homogeneity`, `locale_number_count`, `zero_padded_count`,
`consistency`, `precision`, accuracy rule counts (`rule_values_checked`,
`rule_violating_values`, `range_violations`, `negative_values_in_positive`,
`numeric_values_checked`), value-driven `semantic_hint_bindings` and
`timeliness` cover every value read on every route. `exact_dimensions` and
`sampled_dimensions` record where every reported dimension's numbers came from,
scored or diagnostic-only (including unscored `precision` in `exact_dimensions`,
and `accuracy` in `sampled_dimensions` when a numeric column passes the column
sample, whose outlier fences come from that sample, with or without range and
sign rules). `MetricConfidence` describes the **score**: it is computed from the
sampling that reaches a score, so an unscored diagnostic in `sampled_dimensions`
never turns an `Exact` score confidence to `Mixed`. Accuracy is the one dimension
whose score and diagnostics are sampled apart: with exact range and sign rules,
its scored contributions are `complete` while its `outliers` contribution is
`sampled`, and its score is exact. The flat summary (`to_dict()`), which carries
no contributions, records such labels in `diagnostic_sampled_dimensions`, so a
gate or a comparison against a summary reads the score as exact too; the field is
absent when empty and in summaries written before it. Canonical JSON records
`exact_dimensions` and `sampled_dimensions` beside `Exact` (or `NotAssessed`)
when unscored diagnostics were sampled. `score_bounds` carries intervals only for scored
dimensions that remain sampled (approximate `uniqueness` past its exact limit,
the wide-table `timeliness` pair fallback, and retained-value-mode dimensions).
Exact dimensions carry `null` in `score_bounds.dimension_scores`. A fully read
source with no sampled scored dimension omits `score_bounds`. One timeliness
exception remains: when a selected start/end pair or temporal column has no
full-read count (a table with more than 256 unrelated `start*` by `end*` name
combinations, where an unrelated pair is not followed row by row), timeliness
reads the retained sample and stays in `sampled_dimensions`. Read
`exact_dimensions` and `sampled_dimensions` to learn which dimensions a report
counted over every value. Validity selects its dominant built-in pattern from
validated matches and overlap counts over every scanned value. It is assessed
when the pattern pack is enabled and a pattern meets the confidence threshold.
Column patterns also read the scan tally (#1444); accuracy's outlier fences
still read the retained values.

Counted over every value, one stray zero-padded number would retype a column
of quantities on every route, where before only a sample that held it did.
The digit-code rule of #814 is now a share: a column of numbers is digit codes,
typed `string`, when at least 1% of its numeric values keep a leading zero
(`007`, a postal code `08001`), or when every one is a `YYYYMMDD` date as
before. Below 1% the column stays numeric and reads each such value as the
number it spells. So a column with one zero-padded value among more than 100
numbers types as a number where 0.14 typed it as text, on a source of any
size.

A report that records no `value_facts` reads back with it unknown. A quality
gate leaves the consistency, accuracy, precision, timeliness and overall score
rules over it `definition_not_comparable` when a column of it may be typed
otherwise: a populated column, not nested, whose `type_homogeneity` classified
fewer values than its non-null count (typed from a sample), a `string` column
whose classified values are more than 80% numeric (perhaps codes for one
zero-padded value), a `string` column named for dates that holds numbers
(perhaps scored as digit codes by the consistency check), or one that
records no type, counts or classification. The gate also leaves affected score
rules `definition_not_comparable` when the legacy report sampled consistency,
precision or an accuracy range or sign rule. Timeliness and overall score
rules may be incomparable when timeliness was assessed or a date column or
temporal hint may be present. Sampled validity can make validity, accuracy,
timeliness and overall score rules incomparable through its effect on the
shared error budget. Regenerate the baseline with the current release to have
those rules decided again. With the record, `forbid_findings` decides
`mixed_types` and `locale_numbers` on a scan that read every row, however
large the source; `sensitive_pattern` reads the column's
`pattern_values_checked` (below). The field is additive and not `required`, so stored v1 reports remain
valid; an explicit `null` for `value_facts` is malformed, as for
`text_length_unit`.

## v1 additive change: column `zero_padded_count`

Both dialects carry an optional integer `zero_padded_count` on each column
(#788). Of the values `type_homogeneity` counted as `numeric`, it is how many
keep a leading zero: `007`, `08001`. At least 1% of them makes the column
digit codes, typed `string` with no mean; fewer leave it numeric, and the
count says how many of its numbers were written as codes.

It is counted over the same values as `type_homogeneity` and is present
whenever it is. Absent means the count did not run, including a report
written before 0.15; `0` means none were found. The field is additive and
not `required`, so stored v1 reports remain valid.

## v1 additive change: column `fingerprint`

Both report forms record `metric_semantics.column_fingerprint` as
`xxh3_128_sum_v1`. A column's `fingerprint` is a 32-character lowercase hex
string. It sums the XXH3-128 hashes of canonical cells modulo 2^128. The sum
includes each occurrence, including nulls, and is independent of row order.
For example, `1`, `1.0` and `1.00` have the same canonical encoding. A
complete column with zero rows has a fingerprint of 32 zeroes.
Recognized padded spellings of binary floats, such as `0.10000000000000001`
written by `%.17g`, hash as the float. A declared decimal keeps its digits.

An incomplete read omits the field, including when rows were capped,
sampled, stopped early, or skipped after a parse error. Mixed slash-date
order, decimals outside the exact representation, nested values and database
binary placeholders also leave the field absent. Older reports can omit
both fields.

A value read as a date encodes as its date, so two reports compare their
fingerprints only when they also record the same `metric_semantics.date_forms`.
A value one grammar reads as a date and the other as text would otherwise show
an unchanged column as changed.

Use the fingerprint to detect accidental changes to the values in a column.
The additive hash is unsuitable for verifying adversarial input.

## v1 additive change: `row_fingerprint`

The saved report and flat summary record `row_fingerprint` as 32 lowercase
hexadecimal digits. `metric_semantics.row_fingerprint` identifies the
algorithm as `xxh3_128_row_sum_v1`. Both fields are optional. An explicit
`null` is invalid.

Let H denote XXH3-128. Each present cell contributes
`H(H(UTF-8 column name) + H(canonical cell))` to its row. Nulls contribute
zero, including missing keys in earlier JSON records. Hash each row sum and
sum the results over every row, including duplicates. All additions wrap at
128 bits and integer inputs to H use little-endian bytes. Row and column
order do not matter. Compare the column names and row count too.

A partial read, column selection or missing column fingerprint on a compared
column leaves the row fingerprint absent. Columns named in
`analysis_settings.row_ignore_columns` (sorted and deduplicated; absent
when none were ignored) are omitted from every whole-row measure: row
signatures behind `duplicate_rows` (with its finding, `max_duplicate_rows` and
its part of the uniqueness and overall scores), `row_fingerprint` and the
column-fingerprint check inside `max_unchanged_days`. Ignored columns stay in
the report and in every single-column, key and record-completeness metric; a
missing fingerprint on an ignored column (such as a nested column) does not
withhold `row_fingerprint`. A later
value can decide slash-date order. The
profiler tracks alternative row hashes for up to eight ambiguous date cells
per row and 256 distinct groups of such columns per scan. Beyond those
limits it omits the row fingerprint.

Equal source digests still establish unchanged content. Otherwise, two reports
with different `row_ignore_columns` sets (older reports without the field
compare as ignoring nothing) leave `max_unchanged_days` `not_evaluated` with
`setting_changed` on `row_ignore_columns`. Different sets do the same to
`max_dimension_score_drops` for `uniqueness`, and to `max_quality_score_drop`
when uniqueness has weight in the overall score, whether or not the source
digests are equal. When the ignored sets match,
`max_unchanged_days` needs comparable whole-row fingerprints to establish
equality. Equal column fingerprints alone leave the check unevaluated.
Reprofile older baselines to record row evidence. Like column fingerprints,
this field detects accidental changes only.

## v1 additive change: column `pattern_values_checked`

Both dialects carry an optional integer `pattern_values_checked` on each column
(#1399): how many non-null values `patterns` were detected over, the
denominator of every `match_percentage`. Every route detects patterns over
every value read, from the same scan that counts `type_homogeneity`
(#1444). A count short of `total_count - null_count` says the patterns
describe a sample.

`forbid_findings=["sensitive_pattern"]` under `full_source` reads it: the rule
is decided when every column's count reaches its non-null count, and
`evidence_incomplete` (`quality_sampled`) otherwise. A report without the
count falls back to `type_homogeneity` before 0.15, and to the 10,000-value
sample size on a report that records `value_facts`.

Present whenever `patterns` is; absent when detection did not run, including
a report written before 0.15. The field is additive and not `required`, so
stored v1 reports remain valid.

## v1 additive change: dimension `contributions`

Each of the seven quality dimension blocks (`completeness`, `consistency`,
`uniqueness`, `accuracy`, `timeliness`, `validity`, `precision`) carries an
optional `contributions` array in both dialects (`quality.metrics.<dim>.contributions`
in the canonical Rust report and `quality.<dim>.contributions` in the flat
summary). Each entry records one component that checked something, in column
order for per-column components:

| field | type | meaning |
| --- | --- | --- |
| `column` | `string \| null` | column name, or `null` for table-wide (`incomplete_rows`, `duplicate_rows`) and pair (`ordering`) components |
| `component` | `string` | stable component name (such as `null_cells`, `type_mismatch`, `stale_dates`, `pattern_mismatch`) |
| `checked` | `integer` | number of cells, values, rows, or pairs inspected (always `> 0` in emitted entries) |
| `failing` | `integer` | number of checked items that failed the component |
| `scored` | `boolean` | whether this entry participates in the dimension's score formula |
| `rule` | `object` | rule parameters when applicable (for example `{"max_data_age_years": 5, "reference_date": "2026-06-10"}`, `{"pattern": "email", "min_confidence": 0.5}`, or `{"dominant_scale": 2}`) |
| `coverage` | `"complete" \| {"sampled": {"sample_size": integer, "population": integer}}` | whether the component checked every scanned row or a retained sample of `sample_size` units drawn from `population` source units |

Every checked column is emitted whether it passed (`failing == 0`) or failed,
so a reader can recompute each dimension score directly from the scored
contributions alone, without reading `column_profiles`. When a sampled
dimension (`accuracy`, `timeliness`, or `validity`) contains any scaled entry
(`sample_size < population`), each entry's `checked` and `failing` counts are
weighted by `population / sample_size` (or `1` when complete or
`sample_size >= population`), matching the population-weighted estimator
(#1293). Components that checked zero items emit no entry.

The field is additive and not `required`, so saved reports without
`contributions` remain valid and load with `contributions` absent (`None` in
Python, `None` in Rust), distinct from an empty list. An explicit `null` for
`contributions` is malformed and rejected by both readers.

## v1 additive change: `metric_semantics.timeliness_staleness`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `timeliness_staleness` | `"declared_only"` | `stale_dates` counts only on declared `temporal_columns`, and unparseable dates (`invalid_dates`) on inferred `date` columns are scored under consistency |

Through 0.14, timeliness checked every inferred date column for staleness and
scored unparseable dates on inferred date columns under timeliness, so
historical date columns such as `hire_date` scored 0. Under `"declared_only"`,
inferred `date` columns are still checked for future dates and start/end
ordering under timeliness, while staleness runs only on declared
`temporal_columns` and unparseable dates on inferred `date` columns emit
`invalid_dates` under consistency (and count in `consistency.format_violations`).
Unparseable dates on declared non-`date` temporal columns remain under
timeliness. A quality gate comparing against a baseline without
`timeliness_staleness` leaves `timeliness`, `consistency`, and overall score
drop rules `definition_not_comparable`. The field is additive and not
`required`; an explicit `null` is malformed.

## v1 additive change: `metric_semantics.precision_scoring`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `precision_scoring` | `"diagnostic_literal_scale"` | `decimal_scale` is reported as an unscored diagnostic (`scored: false`, `dimension_scores.precision` is `null`) and counts literal fractional digits (keeping trailing zeros, so `12.50` has scale 2) |

Through 0.14, precision stripped trailing fractional zeros before counting
scale and deducted scale variation from `precision` and `overall_score`, so
2-decimal currency like `12.50` and `12.00` scored below 100 and varying
measurements penalized healthy tables. Under `"diagnostic_literal_scale"`,
`precision` remains reported as a diagnostic block with its `decimal_scale`
contributions (`scored: false`), while `dimension_scores.precision` is `null`
and precision does not enter `overall_score`. A quality gate comparing against
a baseline without `precision_scoring` leaves `precision` and overall score
drop rules `definition_not_comparable`. The field is additive and not
`required`; an explicit `null` is malformed.

## v1 additive change: `metric_semantics.accuracy_scoring`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `accuracy_scoring` | `"rules_only"` | `outliers` is reported as an unscored diagnostic (`scored: false`); the accuracy score is computed from `range_rule` and `sign_rule` contributions only |

Through 0.14, statistical IQR outliers deducted directly from `accuracy` and
`overall_score`, penalizing healthy heavy-tailed distributions. Under
`"rules_only"`, `outliers` remains reported in `quality.accuracy` (`outlier_ratio`,
`outlier_values_checked`, and `contributions` with `scored: false`), while the
accuracy score reads only `range_rule` and `sign_rule`. When no range or sign
rule applies, `dimension_scores.accuracy` is `null` and accuracy does not enter
`overall_score`. A quality gate comparing against a baseline without
`accuracy_scoring` leaves `accuracy` and overall score drop rules
`definition_not_comparable`. The field is additive and not `required`; an
explicit `null` is malformed.

## v1 additive change: `metric_semantics.completeness_scoring`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `completeness_scoring` | `"cell_share"` | completeness is scored from cell share (`null_cells`) only; `incomplete_rows` (`complete_records_ratio`) is reported as an unscored diagnostic (`scored: false`) |

Through 0.14, the completeness score averaged cell completeness
(`100 - missing_values_ratio`) with fully-filled-row completeness
(`complete_records_ratio`), so one optional column that was 60% empty dropped
completeness to 67. Under `"cell_share"`, the completeness score is cell
completeness alone (`100 - missing_values_ratio`), while
`complete_records_ratio` and the table-wide `incomplete_rows` contribution
(`scored: false`) remain reported for inspection. A quality gate comparing
against a baseline without `completeness_scoring` leaves `completeness` and
overall score drop rules `definition_not_comparable`. The field is additive and
not `required`; an explicit `null` is malformed.

## v1 additive change: `metric_semantics.slash_date_consistency`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `slash_date_consistency` | `"majority_order"` | in a column whose slash dates force opposite day/month orders (`slash_date_order: "mixed"`), forced slash dates contradicting the majority forced order (ties broken in favor of day-first, so month-first values fail) fail in `mixed_date_formats` |

Through 0.14, forced slash dates in opposite orders both parsed through the
per-value fallback and shared the single `DD/MM/YYYY` format bucket, so a
mixed slash-date column scored full consistency with `mixed_date_formats`
failing 0 and `invalid_dates` failing 0. Under `"majority_order"`, every slash
form the order resolver reads (`%d/%m/%Y`, `%m/%d/%Y`, `%d/%m/%Y %H:%M:%S`,
`%m/%d/%Y %H:%M:%S`) is counted per column when it has a four-digit year
or a two-digit year under `"two_digit_years"`. When both forced orders appear,
values contradicting the majority forced order fail in `mixed_date_formats`
with `rule.dominant_slash_order` recording `"day_first"` or `"month_first"`.
Ambiguous values (`03/04/2026`) fit either order and never fail; values failing
as a minority date format are never counted a second time; `invalid_dates`
remains for values that parse under no order. A quality gate comparing against
a baseline without `slash_date_consistency` leaves `consistency` and overall
score drop rules `definition_not_comparable`. The field is additive and not
`required`; an explicit `null` is malformed.

## v1 additive change: `metric_semantics.temporal_pair_order`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `temporal_pair_order` | `"timestamp"` | timeliness compares a start/end pair by its full timestamps when both values have a time: as UTC instants when both have an offset, as written when neither has one. It compares any other pair by calendar day |

Through 0.14 every pair was compared by calendar day, so an end before its start
on the same day was not counted (#1471). A date covers its whole day: paired with
a timestamp of that day, on either side, it is in order. A timestamp with an
offset, paired with one without, is compared by its UTC day. Future and stale
dates keep calendar-day arithmetic. A quality gate comparing against a baseline
without `temporal_pair_order` leaves `timeliness` and overall score drop rules
`definition_not_comparable`. The field is additive and not `required`; an
explicit `null` is malformed.

## v1 additive change: `metric_semantics.decimal_separator_values`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `decimal_separator_values` | `"numbers"` | consistency checks only numbers for mixed decimal separators: values that parse as a number, and those `locale_number_count` counts (`10,50`, `1.234,56`) |

Through 0.15 every value was checked, so a sentence holding both `.` and `,`
failed (#1552). Counting fewer values can only raise `consistency`. A number
with a currency sign, a unit or a percent sign (`€ 10,50`) is text and is no
longer checked. When one side lacks `decimal_separator_values` and has a
`mixed_decimal_separators` contribution, or a consistency score with no recorded
contributions, a quality gate leaves `consistency` and overall score drop rules
`definition_not_comparable`. The field is additive and not `required`; an
explicit `null` is malformed.

## v1 additive change: `metric_semantics.declared_text_typing`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `declared_text_typing` | `"every_value_numeric"` | a column whose `native_type` is a text type is typed `integer` or `float` only when every non-null value is a number |

Through 0.15 more than 80% numbers were enough, so a string column of mostly
numeric identifiers was `float`, with a mean, and its other identifiers were in
`invalid_count` (#1551). It is now `string`, without numeric statistics or
`invalid_count`. The text types are Arrow `string`, `large_string` and
`string_view`, dictionary-encoded or not, and pandas `str` and `string`. Input
that declares no type (CSV, JSON, JSONL, Python objects, a pandas `object` or
`category` column) keeps the 80% rule, so a CSV and a Parquet file of the same
identifiers can differ in type.

Quality scores do not move: consistency counts the same values either way, and
a mostly numeric text column is not scored against dates for its name. Against
an older baseline such a column can report a type change. The starter policy
derived from an older baseline has no `column_types` rule for it; a policy file
that asks for `float` fails until it is edited. The field is additive
and not `required`; an explicit `null` is malformed.

## v1 additive value: `metric_semantics.date_forms` `"minute_datetimes"`

`date_forms` gains a value, written by reports from this release on:

| value | meaning |
| --- | --- |
| `"minute_datetimes"` | every date form also reads as a date with a time of day after a space, with or without seconds (`15.01.2024 10:30`, `15-01-2024 10:30:00`, `2024/01/15 10:30`, `15/01/2024 10:30`), and the ISO forms also without seconds and with an hour-only or basic UTC offset (`2024-01-15T10:30`, `2024-01-15 10:30:00+00`, `2024-01-15T10:30:00+0200`) |

Spreadsheet and form exports write minutes without seconds, and PostgreSQL
writes a `timestamptz` with an hour-only offset; through 0.14 these columns were
text (#815). A value with an offset is normalized to UTC like any other. Only the
ISO forms take a fraction of a second or an offset; hours and minutes have two
digits each. The `DateTime (ISO)` pattern, and so the validity score, is
unchanged.

A quality gate comparing against a 0.14 baseline (`"spaced_iso_datetimes"`)
leaves the consistency, timeliness and overall score rules
`definition_not_comparable` when either side may hold such a value, as for an
unrecorded `date_forms`, with two differences. A text column may hold one from
12 characters, not 20: a slash date with a time, `1/1/2026 1:1` at the
shortest, is day and month order evidence, which the mixed slash order count of
consistency reads in any column (#1451). For the same reason an integer, float
or boolean column may hold one when any of its values is text or a date.
Readers accept both values.

## v1 additive value: `metric_semantics.date_forms` `"single_digit_dates"`

`date_forms` gains a value, written by reports from this release on, in place
of `"minute_datetimes"`:

| value | meaning |
| --- | --- |
| `"single_digit_dates"` | as `"minute_datetimes"`, and the day and month of every date without a time may have one digit (`1/2/2024`, `2024-1-5`, `1-2-2024`, `5.1.2024`, `2024/1/5`), as may the day, month and hour of a slash, dashed, dotted or year-first datetime (`1/5/2024 8:30`) |

US and spreadsheet exports write `1/2/2024` and `1/5/2024 8:30`. The date
reader and validation always read them, but type inference wanted two digits, so
a column of them was all date values and still typed as text (#815). The ISO
datetime keeps two digits in its day, month and hour (`2024-1-5 10:30` stays
text), and minutes and seconds keep two digits on every form.

A quality gate comparing against a baseline that records an earlier value, or
none, leaves the consistency, timeliness and overall score rules
`definition_not_comparable` when either side may hold a value the two read
differently. Against `"minute_datetimes"`, that is a date column or a text
column from 8 characters (`1/2/2024`). Against an earlier value, each change
since that value counts too, so a 0.14 baseline is reached from 8 characters
and by a numeric column holding a text value. Readers accept every value.

## v1 additive value: `metric_semantics.date_forms` `"month_name_dates"`

New reports record `"month_name_dates"` in place of `"single_digit_dates"`.
Readers accept both values.

| value | meaning |
| --- | --- |
| `"month_name_dates"` | as `"single_digit_dates"`, plus month-name dates in English, Italian, German and French. The day has one or two digits and the year has four |

Month names are case-insensitive and recognized under every pattern locale.
English accepts day-first (`15 Jan 2024`), month-first with an optional comma
(`Jan 15, 2024`), and the hyphenated form (`15-Jan-2024`). It accepts full
names, three-letter abbreviations and `Sept`. Italian, German and French
accept full names day first. German permits a period after the day.

The additional day-first abbreviations below accept an optional period
after the name.

| language | abbreviations |
| --- | --- |
| Italian | gen, feb, mar, apr, mag, giu, lug, ago, set, ott, nov, dic |
| German | jan, feb, mär, apr, jun, jul, aug, sep, sept, okt, nov, dez |
| French | janv, févr, avr, juil, sept, oct, nov, déc |

Impossible calendar dates such as `31 Feb 2024` have a date shape and
fail calendar parsing. The consistency format check treats all month-name
dates as one format (`month_name_date`), distinct from the tracked numeric
formats. A month without a day, a weekday prefix, a following time, or a
two-digit year falls outside the month-name grammar.

Against `"single_digit_dates"`, the quality gate can compare consistency,
timeliness and overall score drops where neither report can hold an affected
value. The step reaches date columns, text columns from 10 characters
(`1 Jan 2024`), numeric and boolean columns with text or date forms, and columns
with missing type or length evidence. The length threshold is the shortest
across the steps between the two recorded grammars.

## v1 additive value: `metric_semantics.date_forms` `"year_month_dates"`

New reports record `"year_month_dates"`. This extends `"month_name_dates"`
with `YYYY-MM`, `YYYY/MM`, `MM/YYYY`, `MM-YYYY` and a month name followed by
a four-digit year. Numeric months run from `01` to `12`. The month names
above work case-insensitively with spaces (`Sep 2026`, `settembre 2026`,
`März 2026`, `février 2026`). English names also take a dash (`Sep-2026`).

Every such date denotes the **first day of the month** for statistics,
freshness, gaps, timeliness and fingerprints. A slash without a day gives
no evidence of day/month order. Consistency counts all these spellings as
one format (`year_month_date`), so mixing `2026-09` with `2026-09-15` counts
as mixed formats.

The step reaches date columns, text from seven characters, and numeric or
boolean columns containing text or dates. The gate uses this boundary for
score comparisons. Fingerprints and text-date regression checks compare only
under the same recorded grammar, so reprofile a baseline to compare them.

## v1 additive value: `metric_semantics.date_forms` `"two_digit_years"`

New reports record `"two_digit_years"`. This extends `"year_month_dates"`
with a trailing two-digit year using the Python and POSIX `%y` pivot.
Years `00` through `68` mean 2000 through 2068 (`01/01/68` is 2068-01-01).
Years `69` through `99` mean 1969 through 1999 (`01/01/69` is 1969-01-01).

Slash dates follow the column order and supply the same order evidence
as four-digit dates. Dashed and dotted dates are day first and require
two digits each for day and month. Numeric dates can include a time
after a space (`1/5/24 8:30`, `15.01.24 10:30:00`). Month names in the
four languages above work with the day before or after the name
(`15-Jan-24`, `Jan 15, 24`, `15 gennaio 24`). The date must exist on the
calendar. One- and three-digit years no longer supply a calendar reading.
Leading years and dates without a day require four year digits.

Consistency groups these spellings as `two_digit_year`, so `15/01/24`
and `15/01/2024` count as mixed formats. The gate reaches date columns,
text from six characters (`1/5/24`) and numeric or boolean columns that
contain text or dates. Reprofile older baselines to compare fingerprints
and text-date regressions under the same recorded grammar.

## Numeric date candidates in v1

Both dialects add two optional fields (#815). On `string` and `integer`
columns, `numeric_date_count` counts values in the `numeric` class that
match any form below. The same count applies to a `float` column with
other lexical classes, since integers mixed with a few words can infer
as `float`. Zero means none matched. Other types, including
identifiers and native dates, omit the count. Older reports without the
count leave the rule `unrecorded` where numeric values were present.

The `numeric_dates` warning carries `form`, `numeric_date_count`,
`numeric_count` and `non_null_count`. The column records `numeric_date_form`
only when every value is a number and every one shares one eligible
reading. Mixed forms, or values that are not numbers (a code column of
`2023010419183` and `2023440JH0331`), can contribute to the count without
raising the warning.

* `compact_date` covers real calendar days in 1800 through 2199 written
  as `YYYYMMDD`, `YYYYMMDDHH`, `YYYYMMDDHHMM` or `YYYYMMDDHHMMSS`. The
  last may end with a dot and one to nine fractional digits. A column whose
  every value is one of these reads as `compact_date` even where the values
  also fit an epoch window (`2024011512`). Inference keeps these columns as
  text, including timestamps that previously had numeric statistics.
  Declared integers retain their statistics. Text inputs now fingerprint
  compact timestamps by spelling, even among other numbers. Regenerate
  baselines containing these tokens before comparing fingerprints.
* `epoch_seconds`, `epoch_milliseconds`, `epoch_microseconds` and
  `epoch_nanoseconds` cover unsigned digit strings without leading zeros
  from 2000-01-01 inclusive to 2100-01-01 exclusive at one scale.
  Epoch values keep their integer statistics. For ten or more numeric
  values, a positive difference between largest and smallest below the
  numeric count suppresses the warning. This excludes consecutive IDs
  and can miss dense timestamps. Short runs, sparse IDs and phone
  numbers can still match.

These readings provide no date statistics or freshness assessment.

## v1 additive change: column `dot_grouped_count`

Both dialects carry an optional integer `dot_grouped_count` on each column
(#433). Of the values `type_homogeneity` counted as `numeric`, it is how many
are written as one dot group: one to three digits without a leading zero, a
dot and exactly three digits, after an optional sign (`27.977`, `-1.500`; not
`0.500`, `1234.567` or `27.97`). dataprof reads them as decimals. Where a dot
groups thousands, as in German or Italian exports, each is a thousand times
larger. When every numeric value of a `float` column has this form, the
`ambiguous_dot_grouping` finding names the column; the values cannot tell the
two readings apart, so real three-place decimals raise it too.

A column whose source declared a type other than text (an Arrow `double`, a
pandas `float64`) records `0`: its values were never text. A pandas `object`
or `category` column declares no value type, so its text values are counted, while values read from a typed Arrow array,
such as a pandas `object` column of floats, are not. JSON numbers and Python
floats in a dict or list carry no declared type and are counted.

It is counted over the same values as `type_homogeneity` and is present
whenever it is. Absent means the count did not run: a `nested` column, or a
report written before 0.16, on which the finding is `unrecorded` rather than
clean. The field is additive and not `required`, so stored v1 reports remain
valid.

## Consistency counts a value in a date column once

From the release that records `"month_name_dates"`, every value in a date
column fails at most one consistency component (#815). Through
`"single_digit_dates"`, a value that is no date failed both `type_mismatch` and
`invalid_dates`, and a date-shaped value that does not parse in a minority shape
failed both `mixed_date_formats` and `invalid_dates`.

Values outside the date grammar fail `type_mismatch`. Date-shaped values
that fail calendar or clock parsing fail `invalid_dates`. Valid dates in a
minority format fail `mixed_date_formats`, including valid slash dates that
contradict the majority slash order. `invalid_dates.checked` counts only
date-shaped values. Date columns use these checks for failures involving
punctuation and encoding too. `format_violations` still combines the
format and parsing failures with decimal separator failures from other
column types.

The change can raise consistency scores and move overall scores on unchanged
data, in date columns only. It records no definition of its own: it ships with
`"month_name_dates"`, and a quality gate already leaves consistency and overall
score rules over a populated date column `definition_not_comparable`, naming
`date_forms`, against a baseline that records an earlier `date_forms`.

# Gate result JSON Schema

[`gate-result.v1.schema.json`](gate-result.v1.schema.json) is the
machine-readable contract of a quality gate result: what Rust writes when it
serializes `GateResult`, what Python writes in `QualityGateResult.to_dict()` and
`to_json()`, and what `python -m dataprof.check --json` prints for one source.
In a run of several sources, each `sources[].result` is such a document. The
object around them, and the `{"error": ...}` object of an exit with code 3, are
not described by this schema.

Every result carries `schema_version`, equal to Rust's
`GATE_RESULT_SCHEMA_VERSION` and Python's `dataprof.GATE_RESULT_SCHEMA_VERSION`.
It is independent of the package version and of the report's `schema_version`.
A result without it was written before 0.15 and does not validate.

Version 1 stays version 1 when a release adds an optional property, or a name to
any list except four: `verdict`, check `status`, `scope` and evidence
`coverage`. Check codes, finding codes, comparisons and reasons, for example,
can grow. The published file then lists the new name, so validate with the
schema of the release that wrote the result, or a later one. Version 2 is needed
to add to one of the four, to remove or rename a property or a name, to change
a type, or to make a property optional that was always written. A consumer can
therefore match `verdict` and `status` exhaustively, and should decide an unknown
check `code` by its `status`.

The schema accepts unknown properties. It does not say which checks a policy
produces, which fields go with a check code, or that the verdict follows from
the checks.

```python
import json
import jsonschema

with open("gate-result.v1.schema.json", encoding="utf-8") as file:
    schema = json.load(file)
jsonschema.Draft202012Validator(schema).validate(result.to_dict())
```

The published copy is at
<https://andreabozzo.github.io/dataprof/schema/gate-result.v1.schema.json>.
`cargo run --example generate_profile_schema` regenerates it from the Rust types,
and CI fails when the committed file differs.

## v1 additive change: `metric_semantics.struct_parent_nulls`

Both report forms record `metric_semantics.struct_parent_nulls: "propagated"`.
When an Arrow import exposes a top-level struct validity mask, a null struct
row makes each child null. The optional `struct_parent_null_columns` list
contains the sorted names of columns whose counted nulls increased after the
mask was applied to the rows and columns selected for profiling. A child
already counted as null adds no evidence. Writers omit an empty list.

An older Arrow-capable report without this definition is comparable on the
shared columns outside this list. On affected columns, the null count and
percentage increase rules, `max_distinct_drop`, `max_mean_change`,
`forbid_value_changes`, `forbid_date_format_changes` (0.17+) and
`forbid_date_regression` return `definition_not_comparable` with
`definition: "struct_parent_nulls"`; `max_date_lag_increase` returns that
reason only when both reports record a date lag, and `not_in_baseline` against
an older report without `date_lag_days`. The
same reason applies to every score drop rule, overall and per dimension,
while any shared column is affected: a value the old import read under a
null parent row moves duplicate rows, key uniqueness and every ratio over
non-null values, not only completeness. The baseline diagnostic
`column_all_null` is omitted on an affected column. Reports that both record
the definition can compare these measurements under the usual evidence
requirements.

`compare()` preserves each side's recorded values. It leaves the relevant
null count, null percentage, distinct count and fingerprint changes of the
affected columns, and every score change, unavailable when the definition
differs. The field is absent
from earlier reports and remains absent when they are loaded and saved.

## v1 additive change: `metric_semantics.distinct_ratio_units`

`metric_semantics` gains one definition:

| field | values | meaning |
| --- | --- | --- |
| `distinct_ratio_units` | `"non_null_values"` | what `uniqueness_ratio` and `high_cardinality_warning` divide a column's distinct values by |

Both `uniqueness_ratio` (in the flat Python summary, `ColumnProfile`,
and Arrow exports) and `high_cardinality_warning` (in
`quality.metrics.uniqueness` / `quality.uniqueness`) now divide `unique_count`
by `total_count - null_count` (#1050), matching `key_uniqueness`. A nullable
column whose non-null values are all distinct now reports `uniqueness_ratio`
`1.0` and raises `high_cardinality_warning` (unless it is an identifier column).
A column with no non-null values reports `uniqueness_ratio` as `null` (`None`),
never `0.0`, and does not raise `high_cardinality_warning`. When `unique_count`
is an HLL estimate (`unique_count_is_approximate: true`), both continue to
compute from that estimate directly.

Neither `uniqueness_ratio` nor `high_cardinality_warning` feeds any quality
score, finding, or quality gate rule, so score and gate comparisons against
older baselines are unaffected. A report that records no `distinct_ratio_units`
reads back with it unknown, and `compare()` reports
`metric_semantics.comparable: null` (`None`) against a current report. The field
is additive and not `required`, so stored v1 reports remain valid; an explicit
`null` or unknown value for `distinct_ratio_units` is malformed, as for
`text_length_unit`.

## v1 additive change: date statistics in the flat summary

`PythonColumnStatsDocument` (`columns[].stats` in the flat `to_dict()` summary)
gains the optional date statistics fields from `DateTimeStats` (#1526):
`min_datetime`, `max_datetime`, `duration_days`, `year_distribution`,
`month_distribution`, `day_of_week_distribution`, `hour_distribution`,
`slash_date_order`, and `largest_gap`, with the same values as the canonical
report.

The fields are additive and not `required`. Older flat summaries without them
remain valid and read as not recorded (leaving baseline rules such as
`forbid_date_regression` `not_in_baseline`). When present, each field requires
a value of its type; an explicit JSON `null` is malformed.

## v1 additive change: structured `metric_semantics.null_tokens`

`metric_semantics.null_tokens` remains optional and non-nullable in both v1
dialects. Its value is either the string `"common_markers"` (the frozen default
from #813) or a version-1 object recording a custom vocabulary and optional
per-column overrides (#846):

```json
{
  "null_tokens": "common_markers"
}
```

```json
{
  "null_tokens": {
    "version": 1,
    "typed": "source_null_missing_or_nan",
    "trim": "rust_whitespace",
    "exact": ["", "#N/A", "N/A", "NA", "ND", "None", "\\N", "n/a"],
    "ascii_insensitive": ["nan", "null"],
    "numeric_rule": "decimal_value_v1",
    "numbers": ["-2e2"],
    "columns": {
      "sensor": {
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": [""],
        "ascii_insensitive": [],
        "numeric_rule": "decimal_value_v1",
        "numbers": ["-2e2", "-999"]
      }
    }
  }
}
```

### Structure and semantics

- Top-level members (`version`, `typed`, `trim`, `exact`, `ascii_insensitive`,
  `numeric_rule`, `numbers`) are required and describe the default rule for
  every column.
- `columns` is optional and maps a column name to a full rule object (the six
  rule members without `version` and `columns`) for columns whose effective
  vocabulary differs from the default. Writers omit `columns` when empty.
- `"common_markers"` stands for `version: 1`, `typed: "source_null_missing_or_nan"`,
  `trim: "rust_whitespace"`, `exact: ["", "#N/A", "N/A", "NA", "None", "\\N", "n/a"]`,
  `ascii_insensitive: ["nan", "null"]`, `numeric_rule: "decimal_value_v1"`,
  `numbers: []`, and no `columns` overrides. A version-1 object with that exact
  effective vocabulary for every column compares equal to `"common_markers"`.
- **Typed nulls, NaN and CSV blanks.** `source_null_missing_or_nan` counts
  source-declared nulls, structural missing slots and floating-point NaN as
  missing even when all three token arrays are empty (`exact: []`,
  `ascii_insensitive: []`, `numbers: []`). Explicit empty or whitespace-only
  text cells (including present empty CSV fields) match as null only when
  `exact` contains `""`.
- **Numeric scope.** `decimal_value_v1` uses the anchored locale-independent
  decimal grammar `[+-]?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?` and
  matches by exact normalized decimal value across text and typed numeric
  values. Canonical keys strip sign `+`, leading zeros, trailing fractional or
  integer zeros into a base-10 exponent (`"-2e2"` for `-200` and `-200.0`,
  `"15e-1"` for `1.5`, `"-999"` for `-999`, `"0"` for any signed zero).
  Zero-padded codes such as `"001"`, localized numbers, hex literals, infinities
  and literal `"NaN"` stay on the text path.
- **Canonical order.** `exact`, `ascii_insensitive`, `numbers` and `columns`
  keys serialize in UTF-8 byte order.

### Validation beyond JSON Schema

Both v1 dialects keep JSON Schema objects open to additive fields, so the
Rust and Python readers enforce stricter checks on `null_tokens` than JSON
Schema alone:

- Reject unknown members on the top-level definition object and on each
  `columns` entry (including `version` or nested `columns` inside a column
  override).
- Reject an empty `columns` object or any `columns` entry whose effective rule
  equals the default rule.
- Reject untrimmed tokens in `exact` or `ascii_insensitive`, non-lowercase or
  non-letter tokens in `ascii_insensitive`, `exact` tokens subsumed by
  `ascii_insensitive`, and duplicate tokens in any array.
- Reject numeric literals in `exact` or `ascii_insensitive`, and reject
  non-decimal or unnormalized tokens (such as `"-200"`, `"-200.0"`, `"-0"`,
  `"+1"`, `"1.5"`, `"-2E2"`) in `numbers`.

### Comparability and reader migration

Vocabulary comparison is three-way (`equal`, `unequal`, `unknown`) per column:

- Two columns compare only when both sides record `null_tokens` and their
  effective rules for that column agree. Report-level deltas and score-drop
  rules require every compared column to agree.
- A known mismatch sets `metric_semantics.comparable` to `false` even when an
  unrelated semantics field is absent, keeps raw side values, column presence,
  native types and row counts usable, and suppresses vocabulary-dependent
  deltas, inferred-type/all-null drift diagnostics, fingerprints and carried
  date lags. Dependent baseline gate rules return `not_evaluated` with
  `definition_not_comparable` naming `null_tokens` unless an absolute violation
  fails the gate.
- An absent `null_tokens` on either side stays unknown (`comparable: null`),
  never inferred as `"common_markers"`, and withholds the same dependent deltas
  and change rules.
- Older strict readers cannot decode the version-1 object in this known field.
  Readers ship before writers so deployments can upgrade readers before custom
  reports are written; live default reports continue writing
  `"common_markers"` unchanged.

## v1 additive change: `execution.nested_records`

Both dialects carry an optional object `execution.nested_records` for a source
read as a JSON document (#1513). A document that is one object is one record,
so objects it holds in a list under a key are not rows of the report. The field
says that they are there:

- `arrays`: how many arrays hold at least one object, reached from the document
  through objects only. An array inside another array is not looked into. `0`
  means the document was checked and has none, as for a document that is itself
  an array of records.
- `largest`: the array that holds the most objects, the first when several hold
  as many: its `pointer`, a JSON Pointer (RFC 6901) such as `/result/records`,
  and `records`, the number of objects in it. Absent when `arrays` is `0`.

A byte buffer that is an object of several equal-length arrays is read as a
table of columns, and records `0`.

Absence means the check did not run: input that is not a JSON document (JSON
Lines included), a document left unread under a row cap of zero, or a report
written before 0.17. `findings()` and `forbid_findings=["nested_records"]` read
that absence by the source format: on a JSON document, or where the report
records no format, the rule is `unrecorded` and the check inconclusive;
elsewhere the rule does not apply and the check passes.

The field is additive and not `required`, so stored v1 reports remain valid.

## v1 additive change: `content_seen`

The canonical document records `content_seen`, with two calendar dates:

| Field | Type | Meaning |
|---|---|---|
| `first` | date (`YYYY-MM-DD`) | the earliest day this content is known from |
| `last` | date (`YYYY-MM-DD`) | the day of the report: its `reference_date`, or the UTC date it ran on |

A new report has the same day in both. `ProfileReport::for_promotion` (and
`--promote`) keeps the baseline's `first` while the content stays the same, and
the gate rule `max_unchanged_days` limits the days between the two. The field is
absent from documents written before 0.16 and from the flat summary. An explicit
`null` is malformed.

# Quality policy JSON Schema

[`quality-policy.v1.schema.json`](quality-policy.v1.schema.json) is the JSON
Schema 2020-12 contract for the policy file read by
`python -m dataprof.check --policy` and by `PolicyDocument` in Rust, which share
one loader. It covers every key accepted in the policy
file, its type, ranges (`0..=100` percentages, `0..=2^64 - 1` whole counts,
`0..=4294967295` days, non-negative row growth), vocabularies (dimensions,
scopes, findings codes, column types, timeliness clocks), per-column `"*"`
wildcard rules, and `additionalProperties: false`. Profiling options such as
`--reference-date` and the semantic hint flags are CLI flags only and are not
policy keys.

The published URL is:

```text
https://andreabozzo.github.io/dataprof/schema/quality-policy.v1.schema.json
```

Schema validation is necessary but not sufficient for gate acceptance. The
entrypoint also enforces rules that JSON Schema 2020-12 cannot express:

- The combined policy (file plus CLI flags) must state at least one non-empty
  requirement (`{}` alone, or only `scope`, `timeliness_clock`,
  `allow_missing_baseline`, `promote`, or empty mappings, exits 3).
- Any change rule requires `--baseline PATH`, unless `allow_missing_baseline` is
  `true` (which itself requires `--baseline PATH`).
- For any column present in both `min_value` and `max_value`,
  `min_value[column] <= max_value[column]` must hold, and each bound must equal
  the shortest decimal form of its IEEE 754 `f64` value.
- Whole-count and day fields must be written without a fractional part (`1`,
  whereas JSON Schema accepts `1.0` as `integer`).
- Duplicate JSON keys (at top level or inside nested objects) and non-UTF-8
  files are refused before validation.
- `promote` is a CLI checkpoint option only (Rust's `PolicyDocument::promote`
  returns the path and saves nothing), names a `.json` file, or a
  directory that receives one report per source, and must not alias the source
  or another input/output path.

## Editor association

Because `python -m dataprof.check --policy` refuses unknown keys, adding a
`"$schema"` key inside the policy file itself fails with exit code 3. Associate
the schema in your editor settings instead. In VS Code, add an entry to
`.vscode/settings.json`:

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

For offline validation inside a checkout of this repository, replace `"url"` with
`"./docs/schema/quality-policy.v1.schema.json"`, or validate directly with
`jsonschema`:

```python
import json
import jsonschema

with open("docs/schema/quality-policy.v1.schema.json", encoding="utf-8") as file:
    schema = json.load(file)
with open("quality-policy.json", encoding="utf-8") as file:
    policy = json.load(file)
jsonschema.Draft202012Validator(schema).validate(policy)
```
