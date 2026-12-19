use std::collections::{BTreeMap, HashMap};

use dataprof_core::{ColumnProfile, QualityDimension, QualityScoreWeights};
use serde::{Deserialize, Serialize};

use crate::core::errors::DataProfilerError;

/// How much of the scanned data a [`QualityContribution`] covered.
///
/// Agrees with the report's `exact_dimensions` / `sampled_dimensions`
/// provenance on every route (#1422).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ContributionCoverage {
    /// Every scanned value or row behind this component was counted.
    Complete,
    /// Computed over a bounded sample or approximate estimator of `sample_size`
    /// values or rows drawn from `population` source units.
    ///
    /// When `sample_size < population`, a sampled dimension's reported score
    /// scales each column's checked and failing counts by
    /// `population / sample_size` (#1293), matching the interval estimate in
    /// `analysis::metrics::bounds`.
    Sampled {
        sample_size: usize,
        population: usize,
    },
}

impl ContributionCoverage {
    /// True when `sample_size` is strictly smaller than `population`, so the
    /// sampled counts scale up to `population` when estimating the source
    /// score (#1293).
    pub fn is_scaled(&self) -> bool {
        matches!(
            *self,
            Self::Sampled {
                sample_size,
                population,
            } if sample_size > 0 && sample_size < population
        )
    }

    /// How many source units each checked unit in this contribution stands for
    /// when weighting sampled columns into a dimension score (#1293).
    ///
    /// Returns `1.0` for complete coverage and whenever `sample_size >= population`
    /// (or `sample_size == 0`), matching `ColumnCounts::scale` in `bounds.rs`.
    pub fn scale(&self) -> f64 {
        match *self {
            Self::Complete => 1.0,
            Self::Sampled {
                sample_size,
                population,
            } => {
                if sample_size == 0 || sample_size >= population {
                    1.0
                } else {
                    population as f64 / sample_size as f64
                }
            }
        }
    }
}

/// One parameter value of a [`QualityContribution`]'s rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
#[non_exhaustive]
pub enum ContributionRuleValue {
    /// A boolean parameter.
    Bool(bool),
    /// A signed integer parameter (such as a range bound, decimal scale, or exact limit).
    Int(i64),
    /// A floating-point parameter (such as `max_data_age_years`, `outlier_iqr_multiplier`,
    /// or a Tukey fence).
    Float(f64),
    /// A string parameter (such as a date, pattern name, or rule name).
    Text(String),
    /// A list of string parameters (such as multiple active range rules on one column).
    TextList(Vec<String>),
}

impl ContributionRuleValue {
    /// Convert a `usize` into an integer rule parameter, saturating at `i64::MAX`.
    pub fn from_usize(value: usize) -> Self {
        Self::Int(i64::try_from(value).unwrap_or(i64::MAX))
    }
}

/// One column's (or table-wide check's) contribution to a quality dimension.
///
/// Every dimension score is computed from its scored contributions; a
/// contribution with `scored: false` is reported for visibility without
/// affecting the dimension score.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct QualityContribution {
    /// Column this contribution describes, or `None` (`null` in JSON) for a
    /// table-wide component such as `incomplete_rows`, `duplicate_rows`, or a
    /// multi-column temporal ordering pair.
    pub column: Option<String>,
    /// Component identifier within its dimension (for example `null_cells`,
    /// `type_mismatch`, `outliers`, `stale_dates`, `pattern_mismatch`,
    /// `decimal_scale`).
    pub component: String,
    /// Values, cells, rows, or pairs examined by this component. Always > 0:
    /// a component that checked nothing emits no entry.
    pub checked: usize,
    /// Of `checked`, how many failed the component's rule.
    pub failing: usize,
    /// Whether this contribution counts toward its dimension's score.
    pub scored: bool,
    /// Parameters of the rule that classified values as failing.
    pub rule: BTreeMap<String, ContributionRuleValue>,
    /// Whether every scanned value behind this check was counted or a sample.
    pub coverage: ContributionCoverage,
}

impl QualityContribution {
    /// Create a quality contribution with an empty rule parameter map.
    pub fn new(
        column: Option<String>,
        component: impl Into<String>,
        checked: usize,
        failing: usize,
        scored: bool,
        coverage: ContributionCoverage,
    ) -> Self {
        Self {
            column,
            component: component.into(),
            checked,
            failing,
            scored,
            rule: BTreeMap::new(),
            coverage,
        }
    }
}

/// Only an absent `contributions` field means the report did not record them;
/// an explicit `null` is malformed.
fn present_contributions<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<QualityContribution>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Vec::<QualityContribution>::deserialize(deserializer).map(Some)
}

/// Completeness metrics (ISO 8000-8).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct CompletenessMetrics {
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub missing_values_ratio: f64,
    /// Percentage of records in which every field is present, counted over
    /// every row the engine read. Strict by design: a record missing one
    /// optional field is not complete, so read it beside `null_columns`,
    /// which names the columns responsible.
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub complete_records_ratio: f64,
    pub null_columns: Vec<String>,
    /// Total cells examined (rows × columns). 0 means the dimension had
    /// nothing to assess and it is excluded from the overall score.
    #[serde(default)]
    pub total_cells: usize,
    /// Per-column and table-wide contributions behind this dimension's score.
    /// Absent on reports written before contributions were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_contributions"
    )]
    #[schemars(with = "Vec<QualityContribution>")]
    pub contributions: Option<Vec<QualityContribution>>,
}

/// Consistency metrics (ISO 8000-61).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ConsistencyMetrics {
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub data_type_consistency: f64,
    pub format_violations: usize,
    pub encoding_issues: usize,
    /// Non-null values examined for type consistency. 0 means the dimension
    /// had nothing to assess and it is excluded from the overall score.
    #[serde(default)]
    pub values_checked: usize,
    /// Per-column contributions behind this dimension's score.
    /// Absent on reports written before contributions were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_contributions"
    )]
    #[schemars(with = "Vec<QualityContribution>")]
    pub contributions: Option<Vec<QualityContribution>>,
}

/// Uniqueness metrics (ISO 8000-110).
#[derive(Debug, Clone, Default, PartialEq, Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct UniquenessMetrics {
    pub duplicate_rows: usize,
    /// Distinct non-null values of `key_column` as a percentage of
    /// `key_values_checked`. `None` (`null` in JSON) when no key column was
    /// identified or when the key held no non-null values.
    #[serde(serialize_with = "crate::serde_helpers::round_2_opt")]
    pub key_uniqueness: Option<f64>,
    /// True when any non-identifier column has a distinct-value ratio over its
    /// non-null values (`unique_count / (total_count - null_count)`) strictly
    /// above `high_cardinality_threshold` (default: 95%). Columns with no
    /// non-null values or no distinct count do not raise this flag.
    pub high_cardinality_warning: bool,
    /// Rows scanned for exact duplicates. 0 means the dimension had nothing
    /// to assess and it is excluded from the overall score.
    #[serde(default)]
    pub rows_checked: usize,
    /// Column whose uniqueness `key_uniqueness` describes: the first
    /// `identifier_columns` entry the source has. `None` means no declared
    /// key was found; `key_uniqueness` is then `None` and does not
    /// contribute to the dimension score. Before 0.13 an undeclared column
    /// with an id-like name could be the key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_column: Option<String>,
    /// Non-null values of `key_column`: the units `key_uniqueness` divides
    /// the key's distinct values by. 0 means the key held no value, so
    /// `key_uniqueness` is `None` and does not contribute to the
    /// dimension score. Absent with no key column, and on documents written
    /// before 0.13, whose `key_uniqueness` divided by every row, nulls
    /// included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_values_checked: Option<usize>,
    /// True when `duplicate_rows` comes from the full-stream distinct-count
    /// estimator after it spilled to its HLL sketch (~1% relative error on
    /// the distinct count), rather than an exact count.
    #[serde(default, skip_serializing_if = "is_false")]
    pub duplicate_rows_approximate: bool,
    /// Distinct rows the full-stream row tracker counts exactly before its
    /// count becomes an estimate: the limit `duplicate_rows` was counted
    /// under (#1292). One million unless the caller raised it. Absent when no
    /// row tracker counted the rows, and on documents written before 0.14.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate_rows_exact_limit: Option<usize>,
    /// Table-wide and key-column contributions behind this dimension's score.
    /// Absent on reports written before contributions were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_contributions"
    )]
    #[schemars(with = "Vec<QualityContribution>")]
    pub contributions: Option<Vec<QualityContribution>>,
}

impl<'de> Deserialize<'de> for UniquenessMetrics {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw {
            duplicate_rows: usize,
            #[serde(default)]
            key_uniqueness: Option<f64>,
            high_cardinality_warning: bool,
            #[serde(default)]
            rows_checked: usize,
            #[serde(default)]
            key_column: Option<String>,
            #[serde(default)]
            key_values_checked: Option<usize>,
            #[serde(default)]
            duplicate_rows_approximate: bool,
            #[serde(default)]
            duplicate_rows_exact_limit: Option<usize>,
            #[serde(default, deserialize_with = "present_contributions")]
            contributions: Option<Vec<QualityContribution>>,
        }

        let raw = Raw::deserialize(deserializer)?;
        // Reports from 0.14.x and earlier wrote `key_uniqueness: 100.0` as a
        // placeholder when no key column was identified or when the key held
        // no non-null values. Normalize that placeholder back to `None` using
        // the same rule `key_measured()` applies, while preserving measured
        // values (including pre-0.13 documents that name a `key_column`
        // without `key_values_checked`).
        let key_uniqueness = if raw.key_column.is_some() && raw.key_values_checked != Some(0) {
            raw.key_uniqueness
        } else {
            None
        };

        Ok(Self {
            duplicate_rows: raw.duplicate_rows,
            key_uniqueness,
            high_cardinality_warning: raw.high_cardinality_warning,
            rows_checked: raw.rows_checked,
            key_column: raw.key_column,
            key_values_checked: raw.key_values_checked,
            duplicate_rows_approximate: raw.duplicate_rows_approximate,
            duplicate_rows_exact_limit: raw.duplicate_rows_exact_limit,
            contributions: raw.contributions,
        })
    }
}

/// Full-stream row-duplicate counts produced by an engine's row tracker.
///
/// Engines that see whole records (CSV, JSON, streaming readers) count
/// duplicates over *every* row with bounded memory: exact below the
/// distinct-row threshold, HLL-estimated (and flagged) beyond it. When
/// available this supersedes the sample-based duplicate scan, which cannot
/// run at all on misaligned per-column samples.
#[derive(Debug, Clone, Copy)]
pub struct RowDuplicateSummary {
    pub duplicate_rows: usize,
    pub rows_checked: usize,
    pub approximate: bool,
    /// Distinct rows the tracker counts exactly before estimating (#1292).
    pub exact_limit: usize,
    /// The most duplicate rows there can be: `rows_checked` minus the distinct
    /// rows the tracker's exact set held when it was dropped. Equal to
    /// `duplicate_rows` while the count is exact (#819).
    pub max_duplicate_rows: usize,
}

/// Full-stream complete-record counts produced by an engine's row tracker.
///
/// A "complete" record is one whose every field is present. That is a
/// property of a row, so it can only be counted while whole rows are in
/// hand; per-column null totals cannot recover it, because they do not say
/// whether two nulls landed in the same record. Engines that see whole
/// records accumulate this exactly over the full stream with one counter,
/// independent of sampling.
#[derive(Debug, Clone, Copy)]
pub struct RowCompletenessSummary {
    pub complete_rows: usize,
    pub rows_checked: usize,
}

/// Accuracy metrics (ISO 25012).
#[derive(Debug, Clone, Default, PartialEq, Serialize, schemars::JsonSchema)]
#[schemars(extend(
    "if" = {"required": ["rule_values_checked"], "properties": {"rule_values_checked": {"minimum": 1}}},
    "then" = {"required": ["rule_violating_values"]}
))]
#[non_exhaustive]
pub struct AccuracyMetrics {
    /// Values outside the Tukey fences, as a percentage of
    /// `outlier_values_checked`. Carries no signal, and takes nothing off
    /// the score, when that is 0.
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub outlier_ratio: f64,
    /// Finite numeric values of the columns that reached
    /// `outlier_min_samples`: the units of the outlier component. 0 means no
    /// column was tested, so the component is absent. Absent on documents
    /// written before 0.13, whose `outlier_ratio` read 0 for an untested
    /// source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outlier_values_checked: Option<usize>,
    /// Failures of the name-based range rules (age, percentage, count, year):
    /// a value breaking two of them adds two. A diagnostic; the score reads
    /// `rule_violating_values`.
    pub range_violations: usize,
    /// Negative values in positive-only columns. A diagnostic; the score
    /// reads `rule_violating_values`.
    pub negative_values_in_positive: usize,
    /// Numeric values examined across all columns, a literal past the `f64`
    /// range included. The dimension is
    /// assessed when the outlier or the rule component had units, not by this
    /// count alone; see [`AccuracyMetrics::is_assessed`].
    #[serde(default)]
    pub numeric_values_checked: usize,
    /// Numeric values of the columns a range or sign rule applies to, a
    /// literal past the `f64` range included:
    /// the units of the rule component. 0 means no rule applied, and the
    /// component takes nothing off the score. Additive: documents written
    /// before it read as 0, so the schema does not require it.
    #[serde(default)]
    #[schemars(default)]
    pub rule_values_checked: usize,
    /// Of `rule_values_checked`, the values breaking at least one rule, each
    /// counted once however many rules it breaks. Additive, like
    /// `rule_values_checked`.
    #[serde(default)]
    #[schemars(default)]
    pub rule_violating_values: usize,
    /// Per-column contributions behind this dimension's score.
    /// Absent on reports written before contributions were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_contributions"
    )]
    #[schemars(with = "Vec<QualityContribution>")]
    pub contributions: Option<Vec<QualityContribution>>,
}

impl<'de> Deserialize<'de> for AccuracyMetrics {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw {
            outlier_ratio: f64,
            #[serde(default)]
            outlier_values_checked: Option<usize>,
            range_violations: usize,
            negative_values_in_positive: usize,
            #[serde(default)]
            numeric_values_checked: usize,
            #[serde(default)]
            rule_values_checked: usize,
            #[serde(default, deserialize_with = "present_usize")]
            rule_violating_values: Option<usize>,
            #[serde(default, deserialize_with = "present_contributions")]
            contributions: Option<Vec<QualityContribution>>,
        }

        let raw = Raw::deserialize(deserializer)?;
        let rule_violating_values = match raw.rule_violating_values {
            Some(count) => count,
            None if raw.rule_values_checked > 0 => {
                return Err(serde::de::Error::custom(
                    "missing `rule_violating_values` while `rule_values_checked` is nonzero",
                ));
            }
            None => 0,
        };
        Ok(Self {
            outlier_ratio: raw.outlier_ratio,
            outlier_values_checked: raw.outlier_values_checked,
            range_violations: raw.range_violations,
            negative_values_in_positive: raw.negative_values_in_positive,
            numeric_values_checked: raw.numeric_values_checked,
            rule_values_checked: raw.rule_values_checked,
            rule_violating_values,
            contributions: raw.contributions,
        })
    }
}

/// Timeliness metrics (ISO 8000-8).
#[derive(Debug, Clone, Default, PartialEq, Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct TimelinessMetrics {
    pub future_dates_count: usize,
    /// Whether a future date is witnessed under every possible extension of
    /// the observed slash-date orders. Absent without a finding or on older reports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_dates_survive_slash_order: Option<bool>,
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub stale_data_ratio: f64,
    pub temporal_violations: usize,
    /// Whether a compared pair witnesses a violation under every possible
    /// extension of its slash-date orders. Absent without a finding or on older reports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temporal_violations_survive_slash_order: Option<bool>,
    /// Non-null values in inferred or explicitly configured temporal columns
    /// that failed calendar-date parsing.
    #[serde(default)]
    pub invalid_date_values: usize,
    /// Non-null values examined in inferred or explicitly configured temporal
    /// columns. 0 means
    /// the dimension had nothing to assess and it is excluded from the
    /// overall score.
    #[serde(default)]
    pub date_values_checked: usize,
    /// Start/end value pairs actually compared for temporal ordering.
    /// `temporal_violations` is bounded by this, not by
    /// `date_values_checked` — the pair scan may cover columns the date
    /// scan does not.
    #[serde(default)]
    pub temporal_pairs_checked: usize,
    /// The date the values were judged against, and how it was chosen.
    /// Absent from a report written before 0.14, which read today's date
    /// without recording it (#903). An explicit null is malformed, so
    /// neither the reader nor the schema accepts one.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_clock"
    )]
    #[schemars(with = "TimelinessClock")]
    pub clock: Option<TimelinessClock>,
    /// Per-column and per-pair contributions behind this dimension's score.
    /// Absent on reports written before contributions were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_contributions"
    )]
    #[schemars(with = "Vec<QualityContribution>")]
    pub contributions: Option<Vec<QualityContribution>>,
}

impl<'de> Deserialize<'de> for TimelinessMetrics {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw {
            future_dates_count: usize,
            #[serde(default)]
            future_dates_survive_slash_order: Option<bool>,
            stale_data_ratio: f64,
            temporal_violations: usize,
            #[serde(default)]
            temporal_violations_survive_slash_order: Option<bool>,
            #[serde(default, deserialize_with = "present_usize")]
            invalid_date_values: Option<usize>,
            #[serde(default)]
            date_values_checked: usize,
            #[serde(default)]
            temporal_pairs_checked: usize,
            #[serde(default, deserialize_with = "present_clock")]
            clock: Option<TimelinessClock>,
            #[serde(default, deserialize_with = "present_contributions")]
            contributions: Option<Vec<QualityContribution>>,
        }

        let raw = Raw::deserialize(deserializer)?;
        let invalid_date_values = match raw.invalid_date_values {
            Some(count) => count,
            None if raw.date_values_checked > 0 => {
                return Err(serde::de::Error::custom(
                    "missing `invalid_date_values` while `date_values_checked` is nonzero",
                ));
            }
            None => 0,
        };
        Ok(Self {
            future_dates_count: raw.future_dates_count,
            future_dates_survive_slash_order: raw.future_dates_survive_slash_order,
            stale_data_ratio: raw.stale_data_ratio,
            temporal_violations: raw.temporal_violations,
            temporal_violations_survive_slash_order: raw.temporal_violations_survive_slash_order,
            invalid_date_values,
            date_values_checked: raw.date_values_checked,
            temporal_pairs_checked: raw.temporal_pairs_checked,
            clock: raw.clock,
            contributions: raw.contributions,
        })
    }
}

fn present_usize<'de, D>(deserializer: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    usize::deserialize(deserializer).map(Some)
}

/// Only an absent `columns_without_value_checks` means the report did not
/// record it; an explicit `null` is malformed.
fn present_or_missing<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<ColumnWithoutValueChecks>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Vec::deserialize(deserializer).map(Some)
}

/// Only an absent string list means the report did not record it; an explicit
/// `null` is malformed.
fn present_string_list<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Vec::deserialize(deserializer).map(Some)
}

/// Only an absent `clock` means the report did not record one.
fn present_clock<'de, D>(deserializer: D) -> Result<Option<TimelinessClock>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    TimelinessClock::deserialize(deserializer).map(Some)
}

/// How the timeliness reference date was chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TimelinessClockMode {
    /// The caller fixed the date, so the score is reproducible.
    Fixed,
    /// dataprof read today's date when the run started, so the same data
    /// scores differently on another day.
    Rolling,
}

/// The time zone a rolling clock reads today's date in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub enum TimelinessClockTimezone {
    #[serde(rename = "UTC")]
    Utc,
}

/// What a timeliness score was measured against (#903).
///
/// A later rule can decide whether two scores are comparable from this, but
/// it cannot reconstruct how an old score was computed, so the report
/// records it rather than leaving it to the report's timestamp: a backfill
/// or a delayed job runs on a different day than the data it describes.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct TimelinessClock {
    /// Whether the caller fixed the date or dataprof read it.
    pub mode: TimelinessClockMode,
    /// The date a value later than which is a future date, as `YYYY-MM-DD`.
    #[schemars(with = "String", extend("format" = "date"))]
    pub reference_date: chrono::NaiveDate,
    /// The zone a rolling clock reads today's date in. A fixed date records
    /// it too, so both modes have one shape.
    pub timezone: TimelinessClockTimezone,
    /// The age, in years of 365.2425 days, past which a value is stale.
    pub max_data_age_years: f64,
}

impl TimelinessClock {
    /// A clock at `reference_date`, chosen as `mode`, with `max_data_age_years`.
    pub fn new(
        mode: TimelinessClockMode,
        reference_date: chrono::NaiveDate,
        max_data_age_years: f64,
    ) -> Self {
        Self {
            mode,
            reference_date,
            timezone: TimelinessClockTimezone::Utc,
            max_data_age_years,
        }
    }
}

/// Validity metrics derived from confidently detected semantic patterns.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ValidityMetrics {
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub valid_values_ratio: f64,
    pub invalid_values: usize,
    /// Non-null values checked against a dominant semantic pattern.
    #[serde(default)]
    pub values_checked: usize,
    /// Per-column contributions behind this dimension's score.
    /// Absent on reports written before contributions were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_contributions"
    )]
    #[schemars(with = "Vec<QualityContribution>")]
    pub contributions: Option<Vec<QualityContribution>>,
}

/// Precision metrics for effective decimal-scale consistency.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct PrecisionMetrics {
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub decimal_places_consistency: f64,
    pub inconsistent_precision_values: usize,
    /// Parseable finite values examined in floating-point columns.
    #[serde(default)]
    pub numeric_values_checked: usize,
    /// Per-column contributions behind this dimension's score.
    /// Absent on reports written before contributions were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_contributions"
    )]
    #[schemars(with = "Vec<QualityContribution>")]
    pub contributions: Option<Vec<QualityContribution>>,
}

/// Whether a dimension's metrics were computed against anything.
///
/// Every dimension carries the counter it divides by, and a zero there means
/// the dimension had nothing to assess: no cells, no non-null values, no
/// numeric values, no dates, no confidently detected pattern. Its ratios are
/// then defaults rather than measurements, so they are withheld instead of
/// reported. `None` means "not analyzed"; it is not a score of 100.
///
/// This is the single definition of "assessed" behind the dimension scores,
/// the serialized report and the Python evidence accessors.
///
/// [`QualityMetrics::assessed_dimensions`] applies it and then narrows further,
/// to the dimensions carrying a positive score weight, because it answers what
/// is behind [`QualityMetrics::overall_score`] rather than what was measured. A
/// dimension weighted `0.0` is assessed and reported while contributing nothing
/// to the aggregate.
pub(crate) trait Assessed {
    fn assessed(&self) -> bool;
}

/// Serde predicate: skip a dimension that assessed nothing.
fn is_unassessed<T: Assessed>(metrics: &Option<T>) -> bool {
    metrics.as_ref().is_none_or(|metrics| !metrics.assessed())
}

impl CompletenessMetrics {
    /// True when at least one cell was examined.
    pub fn is_assessed(&self) -> bool {
        self.total_cells > 0
    }
}

impl ConsistencyMetrics {
    /// True when at least one non-null value was examined.
    pub fn is_assessed(&self) -> bool {
        self.values_checked > 0
    }
}

impl UniquenessMetrics {
    /// True when either component had data: rows scanned for duplicates, or an
    /// identified key column whose uniqueness `key_uniqueness` describes.
    pub fn is_assessed(&self) -> bool {
        self.rows_checked > 0 || self.key_measured()
    }

    /// True when `key_uniqueness` measured something: a key column was
    /// identified, held at least one value, and carries a uniqueness value.
    /// A document that predates `key_values_checked` counts as measured
    /// whenever it names a key and carries a value.
    pub fn key_measured(&self) -> bool {
        self.key_column.is_some()
            && self.key_values_checked != Some(0)
            && self.key_uniqueness.is_some()
    }
}

impl AccuracyMetrics {
    /// True when a component measured something: the outlier test ran on at
    /// least one column, or a range or sign rule applied to a value. Numeric
    /// values that neither component tested assess nothing (#1005).
    pub fn is_assessed(&self) -> bool {
        self.outliers_measured() || self.rule_values_checked > 0
    }

    /// True when the outlier test ran. A document that predates
    /// `outlier_values_checked` counts as tested whenever it examined a
    /// numeric value, as its release scored it.
    pub fn outliers_measured(&self) -> bool {
        match self.outlier_values_checked {
            Some(tested) => tested > 0,
            None => self.numeric_values_checked > 0,
        }
    }
}

impl TimelinessMetrics {
    /// True when at least one value in a temporal column was examined.
    pub fn is_assessed(&self) -> bool {
        self.date_values_checked > 0
    }
}

impl ValidityMetrics {
    /// True when at least one value was checked against a dominant pattern.
    pub fn is_assessed(&self) -> bool {
        self.values_checked > 0
    }
}

impl PrecisionMetrics {
    /// True when at least one parseable float was examined.
    pub fn is_assessed(&self) -> bool {
        self.numeric_values_checked > 0
    }
}

macro_rules! impl_assessed {
    ($($metrics:ty),+ $(,)?) => {
        $(impl Assessed for $metrics {
            fn assessed(&self) -> bool {
                self.is_assessed()
            }
        })+
    };
}

impl_assessed!(
    CompletenessMetrics,
    ConsistencyMetrics,
    UniquenessMetrics,
    AccuracyMetrics,
    TimelinessMetrics,
    ValidityMetrics,
    PrecisionMetrics,
);

/// Comprehensive data quality metrics following industry standards.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct QualityMetrics {
    #[serde(skip_serializing_if = "is_unassessed")]
    pub completeness: Option<CompletenessMetrics>,
    #[serde(skip_serializing_if = "is_unassessed")]
    pub consistency: Option<ConsistencyMetrics>,
    #[serde(skip_serializing_if = "is_unassessed")]
    pub uniqueness: Option<UniquenessMetrics>,
    #[serde(skip_serializing_if = "is_unassessed")]
    pub accuracy: Option<AccuracyMetrics>,
    #[serde(skip_serializing_if = "is_unassessed")]
    pub timeliness: Option<TimelinessMetrics>,
    #[serde(skip_serializing_if = "is_unassessed")]
    pub validity: Option<ValidityMetrics>,
    #[serde(skip_serializing_if = "is_unassessed")]
    pub precision: Option<PrecisionMetrics>,
    /// True when the sample used to compute these metrics was below the
    /// minimum recommended size (10 rows). When set, the quality scores and
    /// per-dimension ratios should be treated as directional rather than
    /// reliable. Backwards-compatible: defaults to `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub low_sample_warning: bool,
    /// Weights used to aggregate dimension scores. Always serialized, default
    /// weights included: a stored overall score is kept rather than
    /// recomputed, so the document has to say which weights produced it even
    /// if a later release changes the defaults (#749). Documents written
    /// before 0.13 omit default weights; the defaults did not change between
    /// 0.10, when weights became configurable, and 0.12, so on those an absent
    /// field means the defaults. (The flat summary differs: before 0.12 it
    /// dropped custom weights too.)
    #[serde(default)]
    pub score_weights: QualityScoreWeights,
}

fn is_false(b: &bool) -> bool {
    !*b
}

impl QualityMetrics {
    pub fn empty() -> Self {
        Self {
            completeness: Some(CompletenessMetrics {
                missing_values_ratio: 0.0,
                complete_records_ratio: 100.0,
                null_columns: vec![],
                total_cells: 0,
                contributions: None,
            }),
            consistency: Some(ConsistencyMetrics {
                data_type_consistency: 100.0,
                format_violations: 0,
                encoding_issues: 0,
                values_checked: 0,
                contributions: None,
            }),
            uniqueness: Some(UniquenessMetrics {
                duplicate_rows: 0,
                key_uniqueness: None,
                high_cardinality_warning: false,
                rows_checked: 0,
                key_column: None,
                key_values_checked: None,
                duplicate_rows_approximate: false,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            accuracy: Some(AccuracyMetrics {
                outlier_ratio: 0.0,
                outlier_values_checked: Some(0),
                range_violations: 0,
                negative_values_in_positive: 0,
                numeric_values_checked: 0,
                rule_values_checked: 0,
                rule_violating_values: 0,
                contributions: None,
            }),
            timeliness: Some(TimelinessMetrics {
                future_dates_count: 0,
                future_dates_survive_slash_order: None,
                stale_data_ratio: 0.0,
                temporal_violations: 0,
                temporal_violations_survive_slash_order: None,
                invalid_date_values: 0,
                date_values_checked: 0,
                temporal_pairs_checked: 0,
                clock: None,
                contributions: None,
            }),
            validity: Some(ValidityMetrics {
                valid_values_ratio: 100.0,
                invalid_values: 0,
                values_checked: 0,
                contributions: None,
            }),
            precision: Some(PrecisionMetrics {
                decimal_places_consistency: 100.0,
                inconsistent_precision_values: 0,
                numeric_values_checked: 0,
                contributions: None,
            }),
            low_sample_warning: false,
            score_weights: QualityScoreWeights::default(),
        }
    }

    /// Assess the supplied values when scan tallies are unavailable.
    pub fn calculate_from_data(
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
    ) -> Result<Self, DataProfilerError> {
        let calculator = crate::analysis::MetricsCalculator::for_retained_values(
            dataprof_core::IsoQualityConfig::default(),
            None,
            None,
        );
        Ok(calculator
            .calculate(data, column_profiles, crate::MetricsRequest::default())?
            .metrics)
    }

    /// Recompute a dimension's reported score (0-100) from its serialized
    /// [`QualityContribution`] list alone.
    ///
    /// When a sampled share-based dimension (`accuracy`, `timeliness`,
    /// `validity`) includes any scaled contribution (`sample_size < population`),
    /// each contribution's counts are weighted by `population / sample_size`,
    /// matching `bounds::dimension_estimate` (#1293).
    ///
    /// Returns `None` when the contributions carry no scored units for this
    /// dimension.
    pub fn score_dimension_from_contributions(
        dimension: QualityDimension,
        contributions: &[QualityContribution],
    ) -> Option<f64> {
        let any_scaled = contributions
            .iter()
            .any(|c| c.scored && c.coverage.is_scaled());
        if !any_scaled {
            return Self::score_dimension_pooled(dimension, contributions);
        }

        let sum_weighted = |predicate: &dyn Fn(&QualityContribution) -> bool| -> (f64, f64) {
            contributions
                .iter()
                .filter(|c| c.scored && predicate(c))
                .fold((0.0, 0.0), |(checked, failing), c| {
                    let scale = c.coverage.scale();
                    (
                        checked + c.checked as f64 * scale,
                        failing + c.failing as f64 * scale,
                    )
                })
        };

        match dimension {
            QualityDimension::Accuracy => {
                let (outlier_checked, outlier_failing) =
                    sum_weighted(&|c| c.component == "outliers");
                let (rule_checked, rule_failing) =
                    sum_weighted(&|c| matches!(c.component.as_str(), "range_rule" | "sign_rule"));
                if outlier_checked == 0.0 && rule_checked == 0.0 {
                    return None;
                }
                let outlier_share = if outlier_checked > 0.0 {
                    outlier_failing / outlier_checked
                } else {
                    0.0
                };
                let rule_share = if rule_checked > 0.0 {
                    rule_failing / rule_checked
                } else {
                    0.0
                };
                Some((100.0 - 100.0 * (outlier_share + rule_share)).clamp(0.0, 100.0))
            }
            QualityDimension::Timeliness => {
                let date_values_checked: f64 = contributions
                    .iter()
                    .filter(|c| c.component == "future_dates")
                    .map(|c| c.checked as f64 * c.coverage.scale())
                    .sum();
                if date_values_checked == 0.0 {
                    return None;
                }
                let (stale_checked, stale_failing) =
                    sum_weighted(&|c| c.component == "stale_dates");
                let stale_share = if stale_checked > 0.0 {
                    stale_failing / stale_checked
                } else {
                    0.0
                };
                let (_, value_failing) = sum_weighted(&|c| {
                    matches!(c.component.as_str(), "future_dates" | "invalid_dates")
                });
                let value_share = value_failing / date_values_checked;
                let (pairs_checked, pairs_failing) = sum_weighted(&|c| c.component == "ordering");
                let ordering_share = if pairs_checked > 0.0 {
                    pairs_failing / pairs_checked
                } else {
                    0.0
                };
                Some(
                    (100.0 - 100.0 * (stale_share + value_share + ordering_share))
                        .clamp(0.0, 100.0),
                )
            }
            QualityDimension::Validity => {
                let (checked, failing) = sum_weighted(&|c| c.component == "pattern_mismatch");
                if checked == 0.0 {
                    return None;
                }
                Some((100.0 - 100.0 * (failing / checked)).clamp(0.0, 100.0))
            }
            QualityDimension::Completeness
            | QualityDimension::Consistency
            | QualityDimension::Uniqueness
            | QualityDimension::Precision => Self::score_dimension_pooled(dimension, contributions),
        }
    }

    /// Recompute a dimension's raw pooled score (without population scaling)
    /// from its [`QualityContribution`] list.
    fn score_dimension_pooled(
        dimension: QualityDimension,
        contributions: &[QualityContribution],
    ) -> Option<f64> {
        let sum_scored = |predicate: &dyn Fn(&QualityContribution) -> bool| -> (usize, usize) {
            contributions
                .iter()
                .filter(|c| c.scored && predicate(c))
                .fold((0usize, 0usize), |(checked, failing), c| {
                    (checked + c.checked, failing + c.failing)
                })
        };

        match dimension {
            QualityDimension::Completeness => {
                let (cell_checked, cell_failing) = sum_scored(&|c| c.component == "null_cells");
                if cell_checked == 0 {
                    return None;
                }
                let cell_level = 100.0 - (cell_failing as f64 / cell_checked as f64) * 100.0;
                let (row_checked, row_failing) = sum_scored(&|c| c.component == "incomplete_rows");
                if row_checked > 0 {
                    let row_level = (row_checked.saturating_sub(row_failing) as f64
                        / row_checked as f64)
                        * 100.0;
                    Some(((cell_level + row_level) / 2.0).clamp(0.0, 100.0))
                } else {
                    Some(cell_level.clamp(0.0, 100.0))
                }
            }
            QualityDimension::Consistency => {
                let values_checked: usize = contributions
                    .iter()
                    .filter(|c| c.component == "type_mismatch")
                    .map(|c| c.checked)
                    .sum();
                if values_checked == 0 {
                    return None;
                }
                let (_, type_failing) = sum_scored(&|c| c.component == "type_mismatch");
                let (_, other_failing) = sum_scored(&|c| c.component != "type_mismatch");
                let data_type_consistency = (values_checked.saturating_sub(type_failing) as f64
                    / values_checked as f64)
                    * 100.0;
                let violation_ratio = other_failing as f64 / values_checked as f64;
                Some((data_type_consistency - violation_ratio * 100.0).clamp(0.0, 100.0))
            }
            QualityDimension::Uniqueness => {
                let (dup_checked, dup_failing) = sum_scored(&|c| c.component == "duplicate_rows");
                let (key_checked, key_failing) = sum_scored(&|c| c.component == "key_duplicates");
                let duplicate_score = (dup_checked > 0)
                    .then(|| (1.0 - dup_failing as f64 / dup_checked as f64) * 100.0);
                let key_score = (key_checked > 0).then(|| {
                    (key_checked.saturating_sub(key_failing) as f64 / key_checked as f64) * 100.0
                });
                let (sum, count) = [duplicate_score, key_score]
                    .iter()
                    .flatten()
                    .fold((0.0, 0u32), |(sum, count), score| (sum + score, count + 1));
                if count == 0 {
                    return None;
                }
                Some((sum / count as f64).clamp(0.0, 100.0))
            }
            QualityDimension::Accuracy => {
                let (outlier_checked, outlier_failing) = sum_scored(&|c| c.component == "outliers");
                let (rule_checked, rule_failing) =
                    sum_scored(&|c| matches!(c.component.as_str(), "range_rule" | "sign_rule"));
                if outlier_checked == 0 && rule_checked == 0 {
                    return None;
                }
                let outlier_ratio = if outlier_checked > 0 {
                    (outlier_failing as f64 / outlier_checked as f64) * 100.0
                } else {
                    0.0
                };
                let violation_ratio = if rule_checked > 0 {
                    rule_failing as f64 / rule_checked as f64
                } else {
                    0.0
                };
                Some((100.0 - outlier_ratio - violation_ratio * 100.0).clamp(0.0, 100.0))
            }
            QualityDimension::Timeliness => {
                let date_values_checked: usize = contributions
                    .iter()
                    .filter(|c| c.component == "future_dates")
                    .map(|c| c.checked)
                    .sum();
                if date_values_checked == 0 {
                    return None;
                }
                let (stale_checked, stale_failing) = sum_scored(&|c| c.component == "stale_dates");
                let stale_ratio = if stale_checked > 0 {
                    (stale_failing as f64 / stale_checked as f64) * 100.0
                } else {
                    0.0
                };
                let (_, value_failing) = sum_scored(&|c| {
                    matches!(c.component.as_str(), "future_dates" | "invalid_dates")
                });
                let value_violation_ratio = value_failing as f64 / date_values_checked as f64;
                let (pairs_checked, pairs_failing) = sum_scored(&|c| c.component == "ordering");
                let temporal_ratio = if pairs_checked > 0 {
                    pairs_failing as f64 / pairs_checked as f64
                } else {
                    0.0
                };
                Some(
                    (100.0 - stale_ratio - (value_violation_ratio + temporal_ratio) * 100.0)
                        .clamp(0.0, 100.0),
                )
            }
            QualityDimension::Validity => {
                let (checked, failing) = sum_scored(&|c| c.component == "pattern_mismatch");
                if checked == 0 {
                    return None;
                }
                Some(
                    ((checked.saturating_sub(failing) as f64 / checked as f64) * 100.0)
                        .clamp(0.0, 100.0),
                )
            }
            QualityDimension::Precision => {
                let (checked, failing) = sum_scored(&|c| c.component == "decimal_scale");
                if checked == 0 {
                    return None;
                }
                Some(
                    ((checked.saturating_sub(failing) as f64 / checked as f64) * 100.0)
                        .clamp(0.0, 100.0),
                )
            }
        }
    }

    /// Contributions recorded for `dimension`, or `None` when the dimension
    /// was not assessed or the report predates contributions.
    pub fn dimension_contributions(
        &self,
        dimension: QualityDimension,
    ) -> Option<&[QualityContribution]> {
        match dimension {
            QualityDimension::Completeness => self
                .completeness
                .as_ref()
                .filter(|c| c.is_assessed())
                .and_then(|c| c.contributions.as_deref()),
            QualityDimension::Consistency => self
                .consistency
                .as_ref()
                .filter(|c| c.is_assessed())
                .and_then(|c| c.contributions.as_deref()),
            QualityDimension::Uniqueness => self
                .uniqueness
                .as_ref()
                .filter(|u| u.is_assessed())
                .and_then(|u| u.contributions.as_deref()),
            QualityDimension::Accuracy => self
                .accuracy
                .as_ref()
                .filter(|a| a.is_assessed())
                .and_then(|a| a.contributions.as_deref()),
            QualityDimension::Timeliness => self
                .timeliness
                .as_ref()
                .filter(|t| t.is_assessed())
                .and_then(|t| t.contributions.as_deref()),
            QualityDimension::Validity => self
                .validity
                .as_ref()
                .filter(|v| v.is_assessed())
                .and_then(|v| v.contributions.as_deref()),
            QualityDimension::Precision => self
                .precision
                .as_ref()
                .filter(|p| p.is_assessed())
                .and_then(|p| p.contributions.as_deref()),
        }
    }

    /// Score for the completeness dimension (0-100), or `None` when the
    /// dimension was not computed or had no cells to assess.
    ///
    /// Mean of cell-level completeness (`100 - missing_values_ratio`) and
    /// row-level completeness (`complete_records_ratio`).
    pub fn completeness_score(&self) -> Option<f64> {
        let c = self.completeness.as_ref().filter(|c| c.is_assessed())?;
        if let Some(contributions) = c.contributions.as_deref() {
            return Self::score_dimension_pooled(QualityDimension::Completeness, contributions);
        }
        let cell_level = 100.0 - c.missing_values_ratio;
        Some(((cell_level + c.complete_records_ratio) / 2.0).clamp(0.0, 100.0))
    }

    /// Score for the consistency dimension (0-100), or `None` when the
    /// dimension was not computed or had no non-null values to assess.
    ///
    /// Type consistency, penalized by format violations and encoding issues
    /// as a share of the values checked.
    pub fn consistency_score(&self) -> Option<f64> {
        let c = self.consistency.as_ref().filter(|c| c.is_assessed())?;
        if let Some(contributions) = c.contributions.as_deref() {
            return Self::score_dimension_pooled(QualityDimension::Consistency, contributions);
        }
        let violation_ratio =
            (c.format_violations + c.encoding_issues) as f64 / c.values_checked as f64;
        Some((c.data_type_consistency - violation_ratio * 100.0).clamp(0.0, 100.0))
    }

    /// Score for the uniqueness dimension (0-100), or `None` when the
    /// dimension was not computed or neither component had data.
    ///
    /// Mean of the available components: share of non-duplicate rows (when
    /// a row tracker or an aligned sample scan produced a count) and
    /// `key_uniqueness` (when a key column was identified and held a value).
    /// Engines without
    /// a row tracker whose samples cannot be proven row-aligned contribute
    /// only the key component.
    pub fn uniqueness_score(&self) -> Option<f64> {
        let u = self.uniqueness.as_ref().filter(|u| u.is_assessed())?;
        if let Some(contributions) = u.contributions.as_deref() {
            let active: Vec<QualityContribution> = contributions
                .iter()
                .filter(|c| {
                    (c.component != "duplicate_rows" || u.rows_checked > 0)
                        && (c.component != "key_duplicates" || u.key_measured())
                })
                .cloned()
                .collect();
            return Self::score_dimension_pooled(QualityDimension::Uniqueness, &active);
        }
        let duplicate_score = (u.rows_checked > 0)
            .then(|| (1.0 - u.duplicate_rows as f64 / u.rows_checked as f64) * 100.0);
        let key_score = u.key_uniqueness.filter(|_| u.key_measured());

        let (sum, count) = [duplicate_score, key_score]
            .iter()
            .flatten()
            .fold((0.0, 0u32), |(sum, count), score| (sum + score, count + 1));
        if count == 0 {
            return None;
        }
        Some((sum / count as f64).clamp(0.0, 100.0))
    }

    /// Score for the accuracy dimension (0-100), or `None` when the
    /// dimension was not computed or neither component measured anything.
    ///
    /// `100 - outlier_ratio` when the outlier test ran, penalized by the
    /// share of values breaking a range or sign rule among the values of the
    /// columns those rules apply to. A component without units takes nothing
    /// off (#1005).
    pub fn accuracy_score(&self) -> Option<f64> {
        // An untested outlier component reads 0, so it takes nothing off.
        let a = self.accuracy.as_ref().filter(|a| a.is_assessed())?;
        if let Some(contributions) = a.contributions.as_deref() {
            return Self::score_dimension_pooled(QualityDimension::Accuracy, contributions);
        }
        let violation_ratio = if a.rule_values_checked > 0 {
            a.rule_violating_values as f64 / a.rule_values_checked as f64
        } else {
            // No rule applied, so no failure was counted either, unless the
            // report predates the rule units: through 0.12 it summed the
            // failures over every numeric value, and a report without saved
            // scores (0.11) still scores as its release did.
            (a.range_violations + a.negative_values_in_positive) as f64
                / a.numeric_values_checked as f64
        };
        Some((100.0 - a.outlier_ratio - violation_ratio * 100.0).clamp(0.0, 100.0))
    }

    /// Score for the timeliness dimension (0-100), or `None` when the
    /// dimension was not computed or no values were found in inferred or
    /// explicitly configured temporal columns.
    ///
    /// `100 - stale_data_ratio`, penalized by future dates as a share of
    /// the date values checked and by temporal ordering violations as a
    /// share of the pairs actually compared.
    pub fn timeliness_score(&self) -> Option<f64> {
        let t = self.timeliness.as_ref().filter(|t| t.is_assessed())?;
        if let Some(contributions) = t.contributions.as_deref() {
            return Self::score_dimension_pooled(QualityDimension::Timeliness, contributions);
        }
        let value_violation_ratio =
            (t.future_dates_count + t.invalid_date_values) as f64 / t.date_values_checked as f64;
        let temporal_ratio = if t.temporal_pairs_checked > 0 {
            t.temporal_violations as f64 / t.temporal_pairs_checked as f64
        } else {
            0.0
        };
        Some(
            (100.0 - t.stale_data_ratio - (value_violation_ratio + temporal_ratio) * 100.0)
                .clamp(0.0, 100.0),
        )
    }

    /// Score for semantic-pattern validity (0-100), or `None` when no column
    /// had a confidently detected pattern to validate.
    pub fn validity_score(&self) -> Option<f64> {
        let validity = self.validity.as_ref().filter(|v| v.is_assessed())?;
        if let Some(contributions) = validity.contributions.as_deref() {
            return Self::score_dimension_pooled(QualityDimension::Validity, contributions);
        }
        Some(validity.valid_values_ratio.clamp(0.0, 100.0))
    }

    /// Score for decimal-scale precision consistency (0-100), or `None` when
    /// no floating-point values were available to assess.
    pub fn precision_score(&self) -> Option<f64> {
        let precision = self.precision.as_ref().filter(|p| p.is_assessed())?;
        if let Some(contributions) = precision.contributions.as_deref() {
            return Self::score_dimension_pooled(QualityDimension::Precision, contributions);
        }
        Some(precision.decimal_places_consistency.clamp(0.0, 100.0))
    }

    /// Weighted components of the overall score: `(dimension, weight, score)`.
    fn weighted_scores(&self) -> [(QualityDimension, f64, Option<f64>); 7] {
        [
            (
                QualityDimension::Completeness,
                self.score_weights.completeness,
                self.completeness_score(),
            ),
            (
                QualityDimension::Consistency,
                self.score_weights.consistency,
                self.consistency_score(),
            ),
            (
                QualityDimension::Uniqueness,
                self.score_weights.uniqueness,
                self.uniqueness_score(),
            ),
            (
                QualityDimension::Accuracy,
                self.score_weights.accuracy,
                self.accuracy_score(),
            ),
            (
                QualityDimension::Timeliness,
                self.score_weights.timeliness,
                self.timeliness_score(),
            ),
            (
                QualityDimension::Validity,
                self.score_weights.validity,
                self.validity_score(),
            ),
            (
                QualityDimension::Precision,
                self.score_weights.precision,
                self.precision_score(),
            ),
        ]
    }

    /// One dimension's score (0-100), or `None` when it had nothing to
    /// assess. Weight-independent: a dimension weighted `0.0` still reports
    /// the score it measured, it just does not move the aggregate.
    pub fn dimension_score(&self, dimension: QualityDimension) -> Option<f64> {
        match dimension {
            QualityDimension::Completeness => self.completeness_score(),
            QualityDimension::Consistency => self.consistency_score(),
            QualityDimension::Uniqueness => self.uniqueness_score(),
            QualityDimension::Accuracy => self.accuracy_score(),
            QualityDimension::Timeliness => self.timeliness_score(),
            QualityDimension::Validity => self.validity_score(),
            QualityDimension::Precision => self.precision_score(),
        }
    }

    /// Dimensions that were computed *and* had data to assess. Only these
    /// contribute to [`overall_score`](Self::overall_score).
    pub fn assessed_dimensions(&self) -> Vec<QualityDimension> {
        self.weighted_scores()
            .iter()
            .filter(|(_, weight, score)| *weight > 0.0 && score.is_some())
            .map(|(dim, _, _)| *dim)
            .collect()
    }

    /// Overall quality score (0-100): weighted average of the assessed
    /// dimension scores, with weights renormalized over the assessed
    /// dimensions. A dimension with nothing to assess (no numeric values,
    /// no date columns, ...) is excluded instead of counting as perfect.
    ///
    /// `None` when no dimension was assessable — the renormalization has no
    /// remainder to average, and an empty set of evidence is "not analyzed",
    /// not a score of zero. Equivalent to
    /// [`assessed_dimensions`](Self::assessed_dimensions) being empty.
    pub fn overall_score(&self) -> Option<f64> {
        self.overall_score_with(|_| None)
    }

    /// The overall score with `replace` taking the place of a dimension's
    /// score wherever it returns one, aggregated as
    /// [`overall_score`](Self::overall_score) does.
    fn overall_score_with(&self, replace: impl Fn(QualityDimension) -> Option<f64>) -> Option<f64> {
        let mut total_weight = 0.0;
        let mut score = 0.0;

        for (dimension, weight, dimension_score) in self.weighted_scores() {
            if let Some(value) = dimension_score {
                let value = replace(dimension).unwrap_or(value);
                total_weight += weight;
                score += value * weight;
            }
        }

        (total_weight > 0.0).then(|| (score / total_weight).min(100.0))
    }

    pub fn missing_values_ratio(&self) -> f64 {
        self.completeness
            .as_ref()
            .map_or(0.0, |c| c.missing_values_ratio)
    }

    pub fn complete_records_ratio(&self) -> f64 {
        self.completeness
            .as_ref()
            .map_or(100.0, |c| c.complete_records_ratio)
    }

    pub fn null_columns(&self) -> &[String] {
        self.completeness.as_ref().map_or(&[], |c| &c.null_columns)
    }

    pub fn data_type_consistency(&self) -> f64 {
        self.consistency
            .as_ref()
            .map_or(100.0, |c| c.data_type_consistency)
    }

    pub fn format_violations(&self) -> usize {
        self.consistency.as_ref().map_or(0, |c| c.format_violations)
    }

    pub fn encoding_issues(&self) -> usize {
        self.consistency.as_ref().map_or(0, |c| c.encoding_issues)
    }

    pub fn duplicate_rows(&self) -> usize {
        self.uniqueness.as_ref().map_or(0, |u| u.duplicate_rows)
    }

    pub fn key_uniqueness(&self) -> Option<f64> {
        self.uniqueness.as_ref().and_then(|u| u.key_uniqueness)
    }

    /// True when any non-identifier column has a distinct-value ratio over its
    /// non-null values strictly above `high_cardinality_threshold` (default: 95%).
    pub fn high_cardinality_warning(&self) -> bool {
        self.uniqueness
            .as_ref()
            .is_some_and(|u| u.high_cardinality_warning)
    }

    pub fn outlier_ratio(&self) -> f64 {
        self.accuracy.as_ref().map_or(0.0, |a| a.outlier_ratio)
    }

    pub fn range_violations(&self) -> usize {
        self.accuracy.as_ref().map_or(0, |a| a.range_violations)
    }

    pub fn negative_values_in_positive(&self) -> usize {
        self.accuracy
            .as_ref()
            .map_or(0, |a| a.negative_values_in_positive)
    }

    pub fn future_dates_count(&self) -> usize {
        self.timeliness.as_ref().map_or(0, |t| t.future_dates_count)
    }

    pub fn stale_data_ratio(&self) -> f64 {
        self.timeliness.as_ref().map_or(0.0, |t| t.stale_data_ratio)
    }

    pub fn temporal_violations(&self) -> usize {
        self.timeliness
            .as_ref()
            .map_or(0, |t| t.temporal_violations)
    }

    pub fn invalid_date_values(&self) -> usize {
        self.timeliness
            .as_ref()
            .map_or(0, |t| t.invalid_date_values)
    }

    pub fn valid_values_ratio(&self) -> f64 {
        self.validity
            .as_ref()
            .map_or(100.0, |v| v.valid_values_ratio)
    }

    pub fn invalid_values(&self) -> usize {
        self.validity.as_ref().map_or(0, |v| v.invalid_values)
    }

    pub fn decimal_places_consistency(&self) -> f64 {
        self.precision
            .as_ref()
            .map_or(100.0, |p| p.decimal_places_consistency)
    }

    pub fn inconsistent_precision_values(&self) -> usize {
        self.precision
            .as_ref()
            .map_or(0, |p| p.inconsistent_precision_values)
    }

    pub fn supports_dimension(&self, dimension: QualityDimension) -> bool {
        match dimension {
            QualityDimension::Completeness => self.completeness.is_some(),
            QualityDimension::Consistency => self.consistency.is_some(),
            QualityDimension::Uniqueness => self.uniqueness.is_some(),
            QualityDimension::Accuracy => self.accuracy.is_some(),
            QualityDimension::Timeliness => self.timeliness.is_some(),
            QualityDimension::Validity => self.validity.is_some(),
            QualityDimension::Precision => self.precision.is_some(),
        }
    }

    /// True when the dimension that owns `component` carries a score
    /// (`dimension_score(dim).is_some()`). Unknown labels from a newer release
    /// count as scored so score confidence is never downgraded to `Exact` for
    /// an unrecognized sampled component.
    pub fn component_is_scored(&self, component: &str) -> bool {
        let dimension = match component {
            "completeness" => QualityDimension::Completeness,
            "consistency" => QualityDimension::Consistency,
            "duplicate_rows" | "key_uniqueness" => QualityDimension::Uniqueness,
            "accuracy" => QualityDimension::Accuracy,
            "timeliness" => QualityDimension::Timeliness,
            "validity" => QualityDimension::Validity,
            "precision" => QualityDimension::Precision,
            _ => return true,
        };
        self.dimension_score(dimension).is_some()
    }

    /// True when the sampling that put `component` in `sampled_dimensions`
    /// reaches its score.
    ///
    /// The lists record where every listed component's numbers came from,
    /// scored or diagnostic, and they are the record every reader trusts
    /// (#749): a scored listed component samples its score, and an unscored
    /// one never does. Accuracy is the one dimension whose score and whose
    /// diagnostics are sampled apart: its range and sign rules can be exact
    /// while its unscored outlier fences come from the column sample. So for
    /// accuracy the scored contributions decide: it samples its score when one
    /// of them is not [`ContributionCoverage::Complete`], or when none is
    /// recorded (a report written before contributions).
    pub fn component_samples_score(&self, component: &str) -> bool {
        if !self.component_is_scored(component) {
            return false;
        }
        if component != "accuracy" {
            return true;
        }
        let Some(contributions) = self.dimension_contributions(QualityDimension::Accuracy) else {
            return true;
        };
        let mut scored = contributions.iter().filter(|c| c.scored).peekable();
        if scored.peek().is_none() {
            return true;
        }
        scored.any(|c| !matches!(c.coverage, ContributionCoverage::Complete))
    }

    /// The labels of `sampled` whose sampling reaches the score
    /// ([`Self::component_samples_score`]), in their order.
    pub fn score_sampled(&self, sampled: &[String]) -> Vec<String> {
        sampled
            .iter()
            .filter(|component| self.component_samples_score(component))
            .cloned()
            .collect()
    }
}

/// Confidence level for quality scores.
///
/// Describes whether the **scored** dimensions came from every scanned row
/// (`Exact`) or whether at least one scored dimension (or the row scan itself)
/// was sampled (`Mixed` / `Approximate`). Per-dimension provenance for every
/// reported dimension, scored or diagnostic-only, is recorded in
/// [`QualityAssessment::exact_dimensions`] and
/// [`QualityAssessment::sampled_dimensions`].
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub enum MetricConfidence {
    Exact,
    Approximate {
        sample_size: usize,
        population_size: Option<usize>,
    },
    Mixed {
        exact_dimensions: Vec<String>,
        sampled_dimensions: Vec<String>,
        sample_size: usize,
    },
    /// No dimension had anything to assess, so there is no score for the
    /// other variants to describe. Reporting `Exact` here would claim
    /// certainty about a number that was never computed.
    NotAssessed,
    /// The document this assessment was read from does not say how its
    /// numbers were obtained. Only produced by deserializing a report written
    /// before dataprof recorded confidence; a profiling run always records it.
    ///
    /// Distinct from every other variant on purpose. Reading an unrecorded
    /// provenance as `Exact` would let a decision about the whole source rest
    /// on numbers that may have come from a sample.
    Unrecorded,
}

impl MetricConfidence {
    /// Classify score confidence from per-dimension provenance lists.
    ///
    /// `exact_dimensions` and `sampled_dimensions` record where every reported
    /// dimension's numbers came from, scored or diagnostic. Score confidence
    /// considers only sampling that reaches a score
    /// ([`QualityMetrics::component_samples_score`]): when the scan did not
    /// sample rows (`!sampling_applied`) and no listed component samples a
    /// score, confidence is [`Self::Exact`].
    pub fn from_dimension_provenance(
        metrics: &QualityMetrics,
        exact_dimensions: Vec<String>,
        sampled_dimensions: Vec<String>,
        sample_size: usize,
        sampling_applied: bool,
    ) -> Self {
        let scored_sampled = sampled_dimensions
            .iter()
            .any(|component| metrics.component_samples_score(component));
        if !sampling_applied && !scored_sampled {
            Self::Exact
        } else {
            Self::Mixed {
                exact_dimensions,
                sampled_dimensions,
                sample_size,
            }
        }
    }
}

/// Aggregate scores retained alongside rounded metric inputs in saved reports.
/// Recomputing these from rounded ratios can change a threshold decision.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct QualityScores {
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2_opt")]
    pub overall_score: Option<f64>,
    #[serde(serialize_with = "serialize_dimension_scores")]
    pub dimension_scores: std::collections::BTreeMap<String, Option<f64>>,
}

fn serialize_dimension_scores<S: serde::Serializer>(
    scores: &std::collections::BTreeMap<String, Option<f64>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct Score(
        #[serde(serialize_with = "dataprof_core::serde_helpers::round_2_opt")] Option<f64>,
    );
    scores
        .iter()
        .map(|(name, value)| (name, Score(*value)))
        .collect::<std::collections::BTreeMap<_, _>>()
        .serialize(serializer)
}

impl QualityScores {
    fn from_metrics(metrics: &QualityMetrics) -> Self {
        Self::from_metrics_with(metrics, |_| None)
    }

    /// Scores of `metrics` with `replace` taking the place of an assessed
    /// dimension's score wherever it returns one, and the overall score
    /// aggregated from those. A dimension `metrics` did not assess stays
    /// without a score.
    pub(crate) fn from_metrics_with(
        metrics: &QualityMetrics,
        replace: impl Fn(QualityDimension) -> Option<f64>,
    ) -> Self {
        let score = |dimension| {
            metrics
                .dimension_score(dimension)
                .map(|score| replace(dimension).unwrap_or(score))
        };
        Self {
            overall_score: metrics.overall_score_with(&replace),
            dimension_scores: QualityDimension::all()
                .into_iter()
                .map(|dimension| (dimension.to_string(), score(dimension)))
                .collect(),
        }
    }
}

/// A range a score lies in, on the 0-100 scale.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ScoreInterval {
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2")]
    pub lower: f64,
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2")]
    pub upper: f64,
}

impl ScoreInterval {
    /// The range `lower..=upper` on the 0-100 scale, for
    /// [`ScoreBounds::new`]. [`ScoreBounds::is_valid`] checks it.
    pub fn new(lower: f64, upper: f64) -> Self {
        Self { lower, upper }
    }

    fn is_valid(&self) -> bool {
        self.lower.is_finite()
            && self.upper.is_finite()
            && 0.0 <= self.lower
            && self.lower <= self.upper
            && self.upper <= 100.0
    }
}

/// Where the scores over every scanned row lie, for an assessment whose
/// scores were partly computed over a retained sample of those rows.
///
/// The intervals cover the scores a scan of every value gives, and all of
/// them hold at once with probability at least `confidence_level`. Only
/// dimensions that remain sampled carry an interval in `dimension_scores`:
/// the outlier component of accuracy, validity over columns with a dominant
/// semantic pattern, approximate uniqueness past the distinct-count limit,
/// and the timeliness wide-table start/end pair fallback. The outlier fences
/// a full scan draws from the source's quartiles are covered too (#1304):
/// the accuracy interval spans every fence the source's quartiles may give,
/// and is `None` when the sample cannot tell whether the scan tests a column
/// at all. Validity fixes each column's detected pattern from the sample.
/// Consistency, precision, accuracy range/sign rules, completeness and
/// (outside that fallback) timeliness are computed over every value read and
/// carry `None` in `dimension_scores` while contributing their exact point
/// scores to `overall_score`. When the scan read the whole source, the
/// intervals bound the whole source's score, which is the only case a
/// quality gate decides on them. Intervals are rounded outward to two
/// decimals, so a saved one still contains what the computed one did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ScoreBounds {
    /// Probability that every interval here holds at once.
    pub confidence_level: f64,
    /// Interval for the overall score. `None` when there is no overall score,
    /// when a sampled dimension behind it has no bound, or when one of
    /// `open_dimensions` carries a positive weight.
    pub overall_score: Option<ScoreInterval>,
    /// Interval per sampled dimension, keyed like
    /// `QualityScores::dimension_scores`. `None` for an exact dimension, a
    /// dimension that was not assessed, or a sampled one with no bound (such
    /// as a duplicate scan over a sample or an estimated count with no
    /// recorded floor).
    pub dimension_scores: std::collections::BTreeMap<String, Option<ScoreInterval>>,
    /// Dimensions the sample left unassessed that a scan of every value may
    /// assess, keyed like `dimension_scores` (#1304). Such a dimension would
    /// enter the overall score with its weight, so the overall score is open
    /// while one of them stays unassessed and weighted, whatever weights are
    /// set after profiling. Empty, and absent from the document, when the
    /// sample settled every dimension.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open_dimensions: Vec<String>,
}

impl ScoreBounds {
    /// Bounds with no open dimension.
    pub fn new(
        confidence_level: f64,
        overall_score: Option<ScoreInterval>,
        dimension_scores: std::collections::BTreeMap<String, Option<ScoreInterval>>,
    ) -> Self {
        Self {
            confidence_level,
            overall_score,
            dimension_scores,
            open_dimensions: Vec::new(),
        }
    }

    /// Whether every interval lies in 0..=100 with `lower <= upper`, at a
    /// confidence level strictly between 0 and 1. A reader refuses bounds
    /// that are not.
    pub fn is_valid(&self) -> bool {
        self.confidence_level.is_finite()
            && 0.0 < self.confidence_level
            && self.confidence_level < 1.0
            && self
                .overall_score
                .is_none_or(|interval| interval.is_valid())
            && self
                .dimension_scores
                .values()
                .all(|interval| interval.is_none_or(|interval| interval.is_valid()))
    }
}

/// Why the value-level quality checks skip a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ValueChecksSkipReason {
    /// A struct, list or map column. Its values reach the checks only as a
    /// serialisation, which differs by input path, so none reads them (#637).
    Nested,
}

impl ValueChecksSkipReason {
    /// The name the report documents carry, such as `"nested"`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Nested => "nested",
        }
    }
}

/// A column whose values no value-level quality check reads (#1134).
///
/// Its nulls still count toward completeness, and its values toward the
/// whole-row duplicate count, but consistency, validity, accuracy,
/// precision, timeliness and key uniqueness never read them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ColumnWithoutValueChecks {
    pub column: String,
    pub reason: ValueChecksSkipReason,
}

impl ColumnWithoutValueChecks {
    /// Create a record of a column skipped by value-level quality checks.
    pub fn new(column: impl Into<String>, reason: ValueChecksSkipReason) -> Self {
        Self {
            column: column.into(),
            reason,
        }
    }
}

/// The columns of `profiles` that the value-level checks skip, in profile
/// order. Every engine and input path builds its report through this one rule.
pub fn columns_without_value_checks(profiles: &[ColumnProfile]) -> Vec<ColumnWithoutValueChecks> {
    profiles
        .iter()
        .filter_map(|profile| {
            let reason = match profile.data_type {
                dataprof_core::DataType::Nested => ValueChecksSkipReason::Nested,
                _ => return None,
            };
            Some(ColumnWithoutValueChecks {
                column: profile.name.clone(),
                reason,
            })
        })
        .collect()
}

/// Wraps quality metrics with confidence information.
#[derive(Debug, Clone, schemars::JsonSchema)]
pub struct QualityAssessment {
    pub metrics: QualityMetrics,
    pub confidence: MetricConfidence,
    /// Scores from a saved document. Absent on older documents; those derive
    /// their scores from the metric values they actually recorded.
    #[schemars(default)]
    scores: Option<QualityScores>,
    #[schemars(skip)]
    score_inputs: Option<Box<QualityMetrics>>,
    /// Bounds on the scores over every scanned row, present only when some score was
    /// computed over a retained sample.
    #[schemars(default)]
    score_bounds: Option<ScoreBounds>,
    #[schemars(skip)]
    bounds_inputs: Option<Box<QualityMetrics>>,
    /// The columns the value-level checks skipped, so a reader of the score
    /// can see which columns those checks never read (#1134). Empty when
    /// every column was checked; absent on documents written before 0.14,
    /// which did not record it.
    #[schemars(with = "Vec<ColumnWithoutValueChecks>")]
    columns_without_value_checks: Option<Vec<ColumnWithoutValueChecks>>,
    /// Exact component labels recorded alongside `Exact` or `NotAssessed`
    /// score confidence when one or more unscored diagnostic dimensions came
    /// from a retained sample. Absent when every listed dimension was exact or
    /// when `confidence` is `Mixed` (which carries both lists itself).
    #[schemars(with = "Vec<String>")]
    exact_dimensions: Option<Vec<String>>,
    /// Sampled component labels recorded alongside `Exact` or `NotAssessed`
    /// score confidence when one or more unscored diagnostic dimensions came
    /// from a retained sample. Absent when every listed dimension was exact or
    /// when `confidence` is `Mixed` (which carries both lists itself).
    #[schemars(with = "Vec<String>")]
    sampled_dimensions: Option<Vec<String>>,
}

impl Serialize for QualityAssessment {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Document<'a> {
            metrics: &'a QualityMetrics,
            confidence: &'a MetricConfidence,
            scores: QualityScores,
            #[serde(skip_serializing_if = "Option::is_none")]
            score_bounds: Option<&'a ScoreBounds>,
            #[serde(skip_serializing_if = "Option::is_none")]
            columns_without_value_checks: Option<&'a [ColumnWithoutValueChecks]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            exact_dimensions: Option<&'a [String]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            sampled_dimensions: Option<&'a [String]>,
        }
        Document {
            metrics: &self.metrics,
            confidence: &self.confidence,
            scores: self.scores(),
            score_bounds: self.score_bounds(),
            columns_without_value_checks: self.columns_without_value_checks(),
            exact_dimensions: self.exact_dimensions.as_deref(),
            sampled_dimensions: self.sampled_dimensions.as_deref(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for QualityAssessment {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Document {
            metrics: QualityMetrics,
            confidence: MetricConfidence,
            #[serde(default)]
            scores: Option<QualityScores>,
            #[serde(default)]
            score_bounds: Option<ScoreBounds>,
            #[serde(default, deserialize_with = "present_or_missing")]
            columns_without_value_checks: Option<Vec<ColumnWithoutValueChecks>>,
            #[serde(default, deserialize_with = "present_string_list")]
            exact_dimensions: Option<Vec<String>>,
            #[serde(default, deserialize_with = "present_string_list")]
            sampled_dimensions: Option<Vec<String>>,
        }
        let document = Document::deserialize(deserializer)?;
        if document
            .score_bounds
            .as_ref()
            .is_some_and(|bounds| !bounds.is_valid())
        {
            return Err(serde::de::Error::custom(
                "quality score bounds must lie in 0..=100 with lower <= upper, at a confidence level between 0 and 1",
            ));
        }
        if let Some(scores) = &document.scores {
            let in_range = |score: Option<f64>| {
                score.is_none_or(|value| value.is_finite() && (0.0..=100.0).contains(&value))
            };
            let valid_score =
                |score: Option<f64>, assessed: bool| score.is_some() == assessed && in_range(score);
            // Scores for dimensions this build does not know are retained, so
            // the range applies to every entry, not only the known ones.
            if !scores
                .dimension_scores
                .values()
                .all(|score| in_range(*score))
                || !valid_score(
                    scores.overall_score,
                    document.metrics.overall_score().is_some(),
                )
                || QualityDimension::all().into_iter().any(|dimension| {
                    scores
                        .dimension_scores
                        .get(&dimension.to_string())
                        .is_none_or(|score| {
                            !valid_score(
                                *score,
                                document.metrics.dimension_score(dimension).is_some(),
                            )
                        })
                })
            {
                return Err(serde::de::Error::custom(
                    "quality scores must include every dimension, preserve unassessed scores as null, and lie in 0..=100",
                ));
            }
        }
        let score_inputs = if document.scores.is_some() {
            Some(Box::new(document.metrics.clone()))
        } else {
            None
        };
        let bounds_inputs = document
            .score_bounds
            .as_ref()
            .map(|_| Box::new(document.metrics.clone()));
        Ok(Self {
            metrics: document.metrics,
            confidence: document.confidence,
            scores: document.scores,
            score_inputs,
            score_bounds: document.score_bounds,
            bounds_inputs,
            columns_without_value_checks: document.columns_without_value_checks,
            exact_dimensions: document.exact_dimensions,
            sampled_dimensions: document.sampled_dimensions,
        })
    }
}

impl QualityAssessment {
    /// Pair metrics with the confidence of the run that produced them.
    ///
    /// `confidence` is downgraded to [`MetricConfidence::NotAssessed`] when
    /// no dimension was assessable: how the numbers were obtained is only
    /// meaningful when there are numbers.
    ///
    /// "Assessable" here is weight-independent. `assessed_dimensions()`
    /// narrows to the dimensions carrying a positive score weight, because it
    /// answers what is behind the aggregate; provenance is not about the
    /// aggregate. A dimension weighted `0.0` is still measured and still
    /// reported, and a consumer deciding on it needs to know whether its
    /// number came from a sample.
    pub fn new(metrics: QualityMetrics, confidence: MetricConfidence) -> Self {
        let measured = QualityDimension::all()
            .into_iter()
            .any(|dimension| metrics.dimension_score(dimension).is_some());
        // With no score, a `Mixed` confidence becomes `NotAssessed`; the
        // lists it carried still say where the diagnostics came from.
        let (confidence, provenance) = match confidence {
            MetricConfidence::Mixed {
                exact_dimensions,
                sampled_dimensions,
                ..
            } if !measured => (
                MetricConfidence::NotAssessed,
                (!sampled_dimensions.is_empty()).then_some((exact_dimensions, sampled_dimensions)),
            ),
            confidence if measured => (confidence, None),
            _ => (MetricConfidence::NotAssessed, None),
        };
        let (exact_dimensions, sampled_dimensions) = provenance.unzip();
        Self {
            metrics,
            confidence,
            scores: None,
            score_inputs: None,
            score_bounds: None,
            bounds_inputs: None,
            columns_without_value_checks: None,
            exact_dimensions,
            sampled_dimensions,
        }
    }

    /// Record per-dimension provenance alongside an `Exact` or `NotAssessed`
    /// score confidence when one or more unscored diagnostic dimensions came
    /// from a retained sample.
    ///
    /// When `sampled_dimensions` is empty, or when `confidence` is `Mixed`
    /// (which already stores both lists), no extra lists are stored.
    pub fn with_dimension_provenance(
        mut self,
        exact_dimensions: Vec<String>,
        sampled_dimensions: Vec<String>,
    ) -> Self {
        if matches!(
            self.confidence,
            MetricConfidence::Exact | MetricConfidence::NotAssessed
        ) && !sampled_dimensions.is_empty()
        {
            self.exact_dimensions = Some(exact_dimensions);
            self.sampled_dimensions = Some(sampled_dimensions);
        } else {
            self.exact_dimensions = None;
            self.sampled_dimensions = None;
        }
        self
    }

    /// Record which columns the value-level checks skipped, as
    /// [`columns_without_value_checks`] reads them off the column profiles.
    pub fn with_columns_without_value_checks(
        mut self,
        columns: Option<Vec<ColumnWithoutValueChecks>>,
    ) -> Self {
        self.columns_without_value_checks = columns;
        self
    }

    /// The columns whose values no value-level check read, in column order.
    ///
    /// Their nulls count toward completeness and their values toward the
    /// whole-row duplicate count; every other check skips them, so the
    /// other dimensions' scores say nothing about their values. Empty when
    /// every column was checked. `None` when the assessment does not record
    /// it: a document written before 0.14.
    pub fn columns_without_value_checks(&self) -> Option<&[ColumnWithoutValueChecks]> {
        self.columns_without_value_checks.as_deref()
    }

    /// The bounds as recorded, whether or not `metrics` has changed since.
    ///
    /// Their intervals describe the recorded metrics only, which is why
    /// [`score_bounds`](Self::score_bounds) withholds them after an edit.
    /// `open_dimensions` is a fact about the sample, not about the numbers,
    /// and still holds: a reweighting cannot settle what the sample left open.
    pub fn recorded_score_bounds(&self) -> Option<&ScoreBounds> {
        self.score_bounds.as_ref()
    }

    /// Attach bounds on the scores over every scanned row, computed from the same
    /// sample as these metrics.
    pub fn with_score_bounds(mut self, bounds: Option<ScoreBounds>) -> Self {
        self.bounds_inputs = bounds.as_ref().map(|_| Box::new(self.metrics.clone()));
        self.score_bounds = bounds;
        self
    }

    /// Report `scores` in place of the ones `metrics` gives, as long as
    /// `metrics` stays unchanged: estimates over every scanned row for scores
    /// a calculator pooled over a retained sample (#1293). `None` keeps the
    /// scores `metrics` gives.
    pub fn with_estimated_scores(mut self, scores: Option<QualityScores>) -> Self {
        self.score_inputs = scores.as_ref().map(|_| Box::new(self.metrics.clone()));
        self.scores = scores;
        self
    }

    /// Bounds on the scores over every scanned row, when some score was computed over a
    /// retained sample and the bounds were recorded.
    ///
    /// `None` once `metrics` has been changed: bounds describe the numbers
    /// they were computed with, and would otherwise vouch for edited ones.
    pub fn score_bounds(&self) -> Option<&ScoreBounds> {
        match (&self.score_bounds, &self.bounds_inputs) {
            (Some(bounds), Some(inputs)) if &self.metrics == inputs.as_ref() => Some(bounds),
            _ => None,
        }
    }

    pub fn exact(metrics: QualityMetrics) -> Self {
        Self::new(metrics, MetricConfidence::Exact)
    }

    pub fn approximate(
        metrics: QualityMetrics,
        sample_size: usize,
        population_size: Option<usize>,
    ) -> Self {
        Self::new(
            metrics,
            MetricConfidence::Approximate {
                sample_size,
                population_size,
            },
        )
    }

    /// Overall quality score, or `None` when no dimension was assessable.
    /// See [`QualityMetrics::overall_score`].
    pub fn score(&self) -> Option<f64> {
        self.scores().overall_score
    }

    /// Original aggregate scores for unchanged restored metrics; otherwise
    /// compute from the current metrics. The input snapshot prevents a caller
    /// mutating public `metrics` from accidentally retaining stale scores.
    pub fn scores(&self) -> QualityScores {
        if let (Some(scores), Some(inputs)) = (&self.scores, &self.score_inputs)
            && &self.metrics == inputs.as_ref()
        {
            return scores.clone();
        }
        QualityScores::from_metrics(&self.metrics)
    }

    /// Labels of the metric components computed from a retained sample of the
    /// scanned rows rather than from every one of them.
    ///
    /// A bounded quality sample is how a profiler keeps memory flat over a
    /// large source, so a fully scanned file can still carry sampled quality
    /// numbers. Anything deciding about the *whole source* needs to know
    /// which: a ratio over a sample bounds nothing about the rows it left out.
    /// An empty list means every computed component saw every scanned row.
    /// `None` means the assessment does not record this at all, which only a
    /// report read back from a document written before dataprof recorded it
    /// can be: unknown coverage is a third answer, not "nothing was sampled".
    ///
    /// The labels are the ones [`MetricConfidence::Mixed`] already records, so
    /// uniqueness appears as its two components, `key_uniqueness` and
    /// `duplicate_rows`, rather than as one dimension name. They carry
    /// different provenance: a full-stream row tracker counts duplicates
    /// exactly while the key scan reads the sample.
    pub fn sampled_dimensions(&self) -> Option<Vec<String>> {
        match &self.confidence {
            MetricConfidence::Exact | MetricConfidence::NotAssessed => {
                Some(self.sampled_dimensions.clone().unwrap_or_default())
            }
            MetricConfidence::Mixed {
                sampled_dimensions, ..
            } => Some(sampled_dimensions.clone()),
            // One sample produced everything, so every assessed component came
            // out of it.
            MetricConfidence::Approximate { .. } => Some(self.metrics.recorded_signal_components()),
            MetricConfidence::Unrecorded => None,
        }
    }

    /// [`Self::sampled_dimensions`] without the labels whose sampling stays
    /// in unscored diagnostics ([`QualityMetrics::component_samples_score`]):
    /// the coverage a decision about a score reads. A check about a
    /// diagnostic, such as an outlier finding, reads the full list.
    pub fn score_sampled_dimensions(&self) -> Option<Vec<String>> {
        self.sampled_dimensions()
            .map(|sampled| self.metrics.score_sampled(&sampled))
    }

    /// The labels of [`Self::sampled_dimensions`] whose dimension carries a
    /// score that the sampling does not reach: accuracy with exact range and
    /// sign rules and sampled outlier fences. The flat summary records them
    /// beside the sampled list, since it carries no contributions to tell.
    pub fn diagnostic_sampled_dimensions(&self) -> Vec<String> {
        self.sampled_dimensions()
            .unwrap_or_default()
            .into_iter()
            .filter(|component| {
                self.metrics.component_is_scored(component)
                    && !self.metrics.component_samples_score(component)
            })
            .collect()
    }

    /// Labels of the metric components computed from every scanned row: the
    /// counterpart of [`Self::sampled_dimensions`], in the same labels.
    ///
    /// For [`MetricConfidence::Mixed`] it is the recorded list. An exact or
    /// not-assessed assessment returns its recorded list when diagnostic
    /// components were sampled, or every component carrying signal in a
    /// dimension that assessed something, which is what its document keeps,
    /// and an approximate one none. `None` when the assessment does not
    /// record its coverage. The flat summary writes it beside the sampled
    /// list, so a reader of the summary can apply
    /// [`Self::unlisted_components`] (#1027).
    pub fn exact_dimensions(&self) -> Option<Vec<String>> {
        match &self.confidence {
            MetricConfidence::Exact | MetricConfidence::NotAssessed => {
                if let Some(exact) = &self.exact_dimensions {
                    Some(exact.clone())
                } else if let Some(sampled) = &self.sampled_dimensions {
                    Some(
                        self.metrics
                            .recorded_signal_components()
                            .into_iter()
                            .filter(|label| !sampled.contains(label))
                            .collect(),
                    )
                } else {
                    Some(self.metrics.recorded_signal_components())
                }
            }
            MetricConfidence::Mixed {
                exact_dimensions, ..
            } => Some(exact_dimensions.clone()),
            MetricConfidence::Approximate { .. } => Some(Vec::new()),
            MetricConfidence::Unrecorded => None,
        }
    }

    /// Components this assessment computed with signal that its recorded
    /// confidence lists neither as exact nor as sampled.
    ///
    /// Every release that records these lists (0.6 onward) names each such
    /// component in one of the two; this one does so by the same test
    /// [`QualityMetrics::signal_components`] applies, and earlier ones listed both
    /// uniqueness components unconditionally. So a report this build or an
    /// earlier one wrote returns an empty list. A non-empty list
    /// comes from a document written another way, by a later release or by
    /// hand, and the coverage of what it names is not recorded (#749).
    pub fn unlisted_components(&self) -> Vec<String> {
        let (exact_dimensions, sampled_dimensions) = match &self.confidence {
            MetricConfidence::Mixed {
                exact_dimensions,
                sampled_dimensions,
                ..
            } => (exact_dimensions, sampled_dimensions),
            MetricConfidence::Exact | MetricConfidence::NotAssessed => {
                match (&self.exact_dimensions, &self.sampled_dimensions) {
                    (Some(exact), Some(sampled)) => (exact, sampled),
                    _ => return Vec::new(),
                }
            }
            _ => return Vec::new(),
        };
        self.metrics
            .recorded_signal_components()
            .into_iter()
            .filter(|label| {
                !exact_dimensions.contains(label) && !sampled_dimensions.contains(label)
            })
            .collect()
    }
}

impl QualityMetrics {
    /// The component labels these metrics carry signal for: one per
    /// dimension present, with uniqueness split into `key_uniqueness` (when
    /// a key was measured) and `duplicate_rows` (when rows were checked).
    ///
    /// Reads only which dimensions are present and those two uniqueness
    /// facts, so a reader holding just those can apply the same rule.
    pub fn signal_components(&self) -> Vec<String> {
        QualityDimension::all()
            .into_iter()
            .filter(|dimension| self.supports_dimension(*dimension))
            .flat_map(|dimension| self.component_labels(dimension))
            .collect()
    }

    /// [`Self::signal_components`] over the dimensions a document keeps:
    /// those that assessed something, since serialization drops the rest.
    /// A report and the same report read back from its document give the
    /// same list.
    fn recorded_signal_components(&self) -> Vec<String> {
        QualityDimension::all()
            .into_iter()
            .filter(|dimension| match dimension {
                QualityDimension::Completeness => !is_unassessed(&self.completeness),
                QualityDimension::Consistency => !is_unassessed(&self.consistency),
                QualityDimension::Uniqueness => !is_unassessed(&self.uniqueness),
                QualityDimension::Accuracy => !is_unassessed(&self.accuracy),
                QualityDimension::Timeliness => !is_unassessed(&self.timeliness),
                QualityDimension::Validity => !is_unassessed(&self.validity),
                QualityDimension::Precision => !is_unassessed(&self.precision),
            })
            .flat_map(|dimension| self.component_labels(dimension))
            .collect()
    }

    /// The components carrying signal that neither recorded list names: the
    /// rule [`QualityAssessment::unlisted_components`] applies to a full
    /// document, for any reader that has the two lists (#749, #1027).
    ///
    /// It reads which dimensions are present, not their counts, so it expects
    /// metrics rebuilt from a document, which keeps only assessed dimensions.
    /// Live metrics can hold an unassessed dimension; use
    /// [`QualityAssessment::unlisted_components`] for those.
    pub fn unlisted_components(&self, exact: &[String], sampled: &[String]) -> Vec<String> {
        self.signal_components()
            .into_iter()
            .filter(|label| !exact.contains(label) && !sampled.contains(label))
            .collect()
    }

    /// The component labels a dimension contributes, skipping components that
    /// were computed but carry no signal.
    fn component_labels(&self, dimension: QualityDimension) -> Vec<String> {
        let QualityDimension::Uniqueness = dimension else {
            return vec![dimension.to_string()];
        };
        let mut labels = Vec::new();
        if let Some(uniqueness) = &self.uniqueness {
            if uniqueness.key_measured() {
                labels.push("key_uniqueness".to_string());
            }
            if uniqueness.rows_checked > 0 {
                labels.push("duplicate_rows".to_string());
            }
        }
        labels
    }
}

impl From<QualityMetrics> for QualityAssessment {
    fn from(metrics: QualityMetrics) -> Self {
        Self::exact(metrics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_skip_reason_name_is_its_serialized_spelling() {
        // A new reason gets its own line here; `name()` will not compile
        // without an arm for it.
        let reason = ValueChecksSkipReason::Nested;
        assert_eq!(
            serde_json::to_value(reason).unwrap(),
            serde_json::json!(reason.name())
        );
    }

    fn sample_bounds() -> ScoreBounds {
        let interval = |lower, upper| Some(ScoreInterval { lower, upper });
        ScoreBounds::new(
            0.999,
            interval(97.25, 99.5),
            QualityDimension::all()
                .into_iter()
                .map(|dimension| (dimension.to_string(), interval(96.0, 100.0)))
                .collect(),
        )
    }

    #[test]
    fn score_bounds_survive_a_saved_document() {
        let assessment = QualityAssessment::approximate(perfect_assessed(), 10, Some(100))
            .with_score_bounds(Some(sample_bounds()));
        let text = serde_json::to_string(&assessment).unwrap();
        let restored: QualityAssessment = serde_json::from_str(&text).unwrap();

        assert_eq!(restored.score_bounds(), Some(&sample_bounds()));
    }

    #[test]
    fn an_exact_assessment_writes_no_bounds() {
        let text = serde_json::to_string(&QualityAssessment::exact(perfect_assessed())).unwrap();
        let document: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert!(document.get("score_bounds").is_none());
    }

    #[test]
    fn edited_metrics_lose_the_bounds_computed_for_the_old_ones() {
        let mut assessment = QualityAssessment::approximate(perfect_assessed(), 10, Some(100))
            .with_score_bounds(Some(sample_bounds()));
        assessment
            .metrics
            .consistency
            .as_mut()
            .unwrap()
            .format_violations = 50;

        assert_eq!(assessment.score_bounds(), None);
        let text = serde_json::to_string(&assessment).unwrap();
        assert!(!text.contains("score_bounds"));
    }

    #[test]
    fn a_document_with_inverted_or_out_of_range_bounds_is_refused() {
        let assessment = QualityAssessment::approximate(perfect_assessed(), 10, Some(100))
            .with_score_bounds(Some(sample_bounds()));
        let document = serde_json::to_value(&assessment).unwrap();
        for (pointer, value) in [
            ("/score_bounds/overall_score/lower", serde_json::json!(99.9)),
            (
                "/score_bounds/overall_score/upper",
                serde_json::json!(100.5),
            ),
            ("/score_bounds/confidence_level", serde_json::json!(1.0)),
            (
                "/score_bounds/dimension_scores/validity/lower",
                serde_json::json!(-1.0),
            ),
        ] {
            let mut broken = document.clone();
            *broken.pointer_mut(pointer).unwrap() = value;
            assert!(
                serde_json::from_value::<QualityAssessment>(broken).is_err(),
                "{pointer} was accepted"
            );
        }
    }

    #[test]
    fn saved_aggregate_scores_survive_rounding_their_inputs() {
        let metrics = QualityMetrics {
            completeness: Some(CompletenessMetrics {
                missing_values_ratio: 32.77465638193188,
                complete_records_ratio: 67.22534361806812,
                null_columns: vec![],
                total_cells: 100,
                contributions: None,
            }),
            ..QualityMetrics::default()
        };
        let assessment = QualityAssessment::exact(metrics);
        let document = serde_json::to_value(&assessment).unwrap();
        assert_eq!(document["scores"]["overall_score"], 67.23);
        let mut restored: QualityAssessment = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(restored.score(), Some(67.23));
        assert_eq!(
            restored.scores().dimension_scores["completeness"],
            Some(67.23)
        );
        assert_eq!(serde_json::to_value(&restored).unwrap(), document);

        // Public metrics may be edited by Rust callers, including below the
        // serialization precision. Any actual edit invalidates retained scores.
        restored
            .metrics
            .completeness
            .as_mut()
            .unwrap()
            .missing_values_ratio += 0.0001;
        assert_eq!(restored.score(), restored.metrics.overall_score());
        assert_ne!(restored.score(), Some(67.23));
    }

    #[test]
    fn legacy_quality_without_saved_scores_remains_readable() {
        let assessment = QualityAssessment::exact(perfect_assessed());
        let mut document = serde_json::to_value(&assessment).unwrap();
        document.as_object_mut().unwrap().remove("scores");
        let restored: QualityAssessment = serde_json::from_value(document).unwrap();
        assert_eq!(restored.score(), restored.metrics.overall_score());
    }

    #[test]
    fn saved_scores_cannot_fabricate_assessed_dimensions() {
        let assessment = QualityAssessment::exact(QualityMetrics::default());
        let mut document = serde_json::to_value(&assessment).unwrap();
        document["scores"]["dimension_scores"]["accuracy"] = serde_json::json!(100.0);
        assert!(serde_json::from_value::<QualityAssessment>(document).is_err());
        let mut document = serde_json::to_value(&assessment).unwrap();
        document["scores"]["dimension_scores"]
            .as_object_mut()
            .unwrap()
            .remove("accuracy");
        assert!(serde_json::from_value::<QualityAssessment>(document).is_err());
    }

    #[test]
    fn saved_scores_for_unknown_dimensions_are_range_checked() {
        let assessment = QualityAssessment::exact(perfect_assessed());
        let mut document = serde_json::to_value(&assessment).unwrap();
        document["scores"]["dimension_scores"]["lineage"] = serde_json::json!(55.0);
        let restored: QualityAssessment = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(restored.scores().dimension_scores["lineage"], Some(55.0));
        document["scores"]["dimension_scores"]["lineage"] = serde_json::json!(1000.0);
        assert!(serde_json::from_value::<QualityAssessment>(document).is_err());
    }

    /// Metrics where every dimension has data to assess and a perfect score.
    fn perfect_assessed() -> QualityMetrics {
        QualityMetrics {
            completeness: Some(CompletenessMetrics {
                missing_values_ratio: 0.0,
                complete_records_ratio: 100.0,
                null_columns: vec![],
                total_cells: 100,
                contributions: None,
            }),
            consistency: Some(ConsistencyMetrics {
                data_type_consistency: 100.0,
                format_violations: 0,
                encoding_issues: 0,
                values_checked: 100,
                contributions: None,
            }),
            uniqueness: Some(UniquenessMetrics {
                duplicate_rows: 0,
                key_uniqueness: None,
                high_cardinality_warning: false,
                rows_checked: 100,
                key_column: None,
                key_values_checked: None,
                duplicate_rows_approximate: false,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            accuracy: Some(AccuracyMetrics {
                outlier_ratio: 0.0,
                outlier_values_checked: Some(100),
                range_violations: 0,
                negative_values_in_positive: 0,
                numeric_values_checked: 100,
                rule_values_checked: 0,
                rule_violating_values: 0,
                contributions: None,
            }),
            timeliness: Some(TimelinessMetrics {
                future_dates_count: 0,
                future_dates_survive_slash_order: None,
                stale_data_ratio: 0.0,
                temporal_violations: 0,
                temporal_violations_survive_slash_order: None,
                invalid_date_values: 0,
                date_values_checked: 100,
                temporal_pairs_checked: 100,
                clock: None,
                contributions: None,
            }),
            validity: Some(ValidityMetrics {
                valid_values_ratio: 100.0,
                invalid_values: 0,
                values_checked: 100,
                contributions: None,
            }),
            precision: Some(PrecisionMetrics {
                decimal_places_consistency: 100.0,
                inconsistent_precision_values: 0,
                numeric_values_checked: 100,
                contributions: None,
            }),
            low_sample_warning: false,
            score_weights: QualityScoreWeights::default(),
        }
    }

    #[test]
    fn test_custom_weights_change_and_survive_serialized_score() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut c) = metrics.completeness {
            c.missing_values_ratio = 100.0;
            c.complete_records_ratio = 0.0;
        }
        metrics.score_weights = QualityScoreWeights {
            completeness: 1.0,
            consistency: 0.0,
            uniqueness: 0.0,
            accuracy: 0.0,
            timeliness: 0.0,
            validity: 0.0,
            precision: 0.0,
        };

        assert_eq!(metrics.overall_score(), Some(0.0));

        let json = serde_json::to_string(&metrics).expect("serialize custom weights");
        assert!(json.contains("score_weights"));
        let restored: QualityMetrics =
            serde_json::from_str(&json).expect("deserialize custom weights");
        assert_eq!(restored.score_weights, metrics.score_weights);
        assert_eq!(restored.overall_score(), metrics.overall_score());
        assert_eq!(
            restored.assessed_dimensions(),
            vec![QualityDimension::Completeness]
        );
    }

    #[test]
    fn test_empty_metrics_nothing_assessed() {
        let metrics = QualityMetrics::empty();
        assert!(metrics.assessed_dimensions().is_empty());
        // Every denominator is zero, so there is nothing to average. A 0.0
        // here would read as "this data is terrible" (#571).
        assert_eq!(metrics.overall_score(), None);
    }

    #[test]
    fn test_unassessable_assessment_reports_no_score_and_no_confidence() {
        let assessment = QualityAssessment::exact(QualityMetrics::empty());
        assert_eq!(assessment.score(), None);
        assert!(
            matches!(assessment.confidence, MetricConfidence::NotAssessed),
            "confidence must not claim exactness about a score that was never computed, got {:?}",
            assessment.confidence
        );

        let sampled = QualityAssessment::approximate(QualityMetrics::empty(), 0, Some(0));
        assert!(matches!(sampled.confidence, MetricConfidence::NotAssessed));
    }

    #[test]
    fn test_assessed_assessment_keeps_its_confidence() {
        let assessment = QualityAssessment::exact(perfect_assessed());
        assert_eq!(assessment.score(), Some(100.0));
        assert!(matches!(assessment.confidence, MetricConfidence::Exact));
    }

    #[test]
    fn test_perfect_assessed_scores_100() {
        let metrics = perfect_assessed();
        assert_eq!(metrics.assessed_dimensions().len(), 7);
        assert_eq!(metrics.overall_score(), Some(100.0));
    }

    #[test]
    fn test_quality_score_completeness_weight() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut c) = metrics.completeness {
            c.missing_values_ratio = 100.0;
            c.complete_records_ratio = 0.0;
        }
        assert_eq!(metrics.overall_score(), Some(75.0));
    }

    #[test]
    fn test_quality_score_all_bad() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut c) = metrics.completeness {
            c.missing_values_ratio = 100.0;
            c.complete_records_ratio = 0.0;
        }
        if let Some(ref mut c) = metrics.consistency {
            c.data_type_consistency = 0.0;
        }
        if let Some(ref mut u) = metrics.uniqueness {
            u.duplicate_rows = 100;
        }
        if let Some(ref mut a) = metrics.accuracy {
            a.outlier_ratio = 100.0;
        }
        if let Some(ref mut t) = metrics.timeliness {
            t.stale_data_ratio = 100.0;
        }
        if let Some(ref mut v) = metrics.validity {
            v.valid_values_ratio = 0.0;
        }
        if let Some(ref mut p) = metrics.precision {
            p.decimal_places_consistency = 0.0;
        }

        // Assessed and genuinely bad: 0.0, not None.
        assert_eq!(metrics.overall_score(), Some(0.0));
    }

    #[test]
    fn test_vacuous_dimensions_drop_out() {
        // Text-only dataset shape: nothing numeric, no dates, no rows scanned
        // for duplicates. Under the old aggregation these dimensions counted
        // as perfect and floored the score at 70; now they are excluded and
        // the weights renormalize over what was actually assessed.
        let mut metrics = perfect_assessed();
        if let Some(ref mut c) = metrics.completeness {
            c.missing_values_ratio = 50.0;
            c.complete_records_ratio = 50.0;
        }
        if let Some(ref mut u) = metrics.uniqueness {
            u.rows_checked = 0;
        }
        if let Some(ref mut a) = metrics.accuracy {
            // Neither component had units: nothing tested, no rule applied.
            a.outlier_values_checked = Some(0);
            a.rule_values_checked = 0;
        }
        if let Some(ref mut t) = metrics.timeliness {
            t.date_values_checked = 0;
        }
        if let Some(ref mut v) = metrics.validity {
            v.values_checked = 0;
        }
        if let Some(ref mut p) = metrics.precision {
            p.numeric_values_checked = 0;
        }

        assert_eq!(
            metrics.assessed_dimensions(),
            vec![
                QualityDimension::Completeness,
                QualityDimension::Consistency
            ]
        );
        // (0.25 * 50 + 0.20 * 100) / 0.45 = 72.22..
        assert!((metrics.overall_score().expect("assessed") - 72.2222).abs() < 0.01);
    }

    #[test]
    fn test_duplicate_rows_lower_uniqueness_score() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut u) = metrics.uniqueness {
            u.duplicate_rows = 30;
        }
        let score = metrics
            .uniqueness_score()
            .expect("uniqueness should be assessed");
        assert!((score - 70.0).abs() < 0.01);
    }

    #[test]
    fn test_key_only_uniqueness_when_duplicate_scan_not_assessable() {
        // Streaming shape: per-column samples are misaligned so the
        // duplicate scan did not run, but key uniqueness is exact.
        let mut metrics = perfect_assessed();
        if let Some(ref mut u) = metrics.uniqueness {
            u.rows_checked = 0;
            u.key_column = Some("order_id".to_string());
            u.key_uniqueness = Some(90.0);
        }
        let score = metrics
            .uniqueness_score()
            .expect("key component alone should keep uniqueness assessed");
        assert!((score - 90.0).abs() < 0.01);
    }

    #[test]
    fn test_key_column_blends_into_uniqueness_score() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut u) = metrics.uniqueness {
            u.key_column = Some("order_id".to_string());
            u.key_uniqueness = Some(60.0);
        }
        // mean(duplicate-free score 100, key uniqueness 60)
        let score = metrics
            .uniqueness_score()
            .expect("uniqueness should be assessed");
        assert!((score - 80.0).abs() < 0.01);
    }

    #[test]
    fn test_format_and_encoding_violations_lower_consistency_score() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut c) = metrics.consistency {
            c.format_violations = 5;
            c.encoding_issues = 5;
        }
        let score = metrics
            .consistency_score()
            .expect("consistency should be assessed");
        assert!((score - 90.0).abs() < 0.01);
    }

    #[test]
    fn test_range_and_negative_violations_lower_accuracy_score() {
        // 20 values under a rule, 2 of them violating: one breaks two range
        // rules and the sign rule, one a range rule. The penalty is 2 in 20,
        // whatever the per-rule failure counts and the numeric values beside.
        let mut metrics = perfect_assessed();
        if let Some(ref mut a) = metrics.accuracy {
            a.outlier_ratio = 10.0;
            a.range_violations = 3;
            a.negative_values_in_positive = 1;
            a.rule_values_checked = 20;
            a.rule_violating_values = 2;
        }
        let score = metrics
            .accuracy_score()
            .expect("accuracy should be assessed");
        assert!((score - 80.0).abs() < 0.01, "{score}");
    }

    /// A report written before the rule units were recorded (0.11, which
    /// saved no scores) scores as its release did: failures over every
    /// numeric value.
    #[test]
    fn accuracy_without_rule_units_scores_as_recorded() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut a) = metrics.accuracy {
            a.outlier_ratio = 10.0;
            a.range_violations = 5;
            a.negative_values_in_positive = 5;
        }
        let score = metrics
            .accuracy_score()
            .expect("accuracy should be assessed");
        assert!((score - 80.0).abs() < 0.01, "{score}");
    }

    #[test]
    fn test_future_dates_and_temporal_violations_lower_timeliness_score() {
        let mut metrics = perfect_assessed();
        if let Some(ref mut t) = metrics.timeliness {
            t.stale_data_ratio = 20.0;
            t.future_dates_count = 5;
            t.temporal_violations = 5;
        }
        let score = metrics
            .timeliness_score()
            .expect("timeliness should be assessed");
        assert!((score - 70.0).abs() < 0.01);
    }

    #[test]
    fn test_legacy_json_without_denominators_is_not_assessed() {
        // Reports serialized before the denominator fields existed
        // deserialize with zero denominators: facts remain readable, but no
        // dimension is assessable and no score is fabricated.
        let json = r#"{
            "completeness": {
                "missing_values_ratio": 5.0,
                "complete_records_ratio": 95.0,
                "null_columns": []
            }
        }"#;
        let metrics: QualityMetrics = serde_json::from_str(json).unwrap();

        assert!((metrics.missing_values_ratio() - 5.0).abs() < 0.01);
        assert!(metrics.completeness_score().is_none());
        assert!(metrics.assessed_dimensions().is_empty());
    }

    #[test]
    fn an_unmeasured_mixed_confidence_keeps_its_provenance_lists() {
        // No dimension carries a score, so `Mixed` becomes `NotAssessed`; the
        // lists still record that the diagnostics came from a sample.
        let assessment = QualityAssessment::new(
            QualityMetrics::default(),
            MetricConfidence::Mixed {
                exact_dimensions: vec!["precision".to_string()],
                sampled_dimensions: vec!["accuracy".to_string()],
                sample_size: 10_000,
            },
        );
        assert!(matches!(
            assessment.confidence,
            MetricConfidence::NotAssessed
        ));
        assert_eq!(
            assessment.sampled_dimensions(),
            Some(vec!["accuracy".to_string()])
        );
        assert_eq!(
            assessment.exact_dimensions(),
            Some(vec!["precision".to_string()])
        );
    }

    #[test]
    fn test_partial_dimensions_only_completeness() {
        let metrics = QualityMetrics {
            completeness: Some(CompletenessMetrics {
                complete_records_ratio: 100.0,
                missing_values_ratio: 0.0,
                null_columns: vec![],
                total_cells: 10,
                contributions: None,
            }),
            ..QualityMetrics::default()
        };

        assert!(metrics.completeness.is_some());
        assert!(metrics.consistency.is_none());
        assert!(metrics.uniqueness.is_none());
        assert!(metrics.accuracy.is_none());
        assert!(metrics.timeliness.is_none());
        assert_eq!(metrics.overall_score(), Some(100.0));
    }

    #[test]
    fn test_partial_dimensions_two_dimensions() {
        let metrics = QualityMetrics {
            completeness: Some(CompletenessMetrics {
                missing_values_ratio: 50.0,
                complete_records_ratio: 50.0,
                null_columns: vec![],
                total_cells: 100,
                contributions: None,
            }),
            uniqueness: Some(UniquenessMetrics {
                duplicate_rows: 20,
                key_uniqueness: None,
                high_cardinality_warning: false,
                rows_checked: 100,
                key_column: None,
                key_values_checked: None,
                duplicate_rows_approximate: false,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            ..QualityMetrics::default()
        };

        // (0.25 * 50 + 0.15 * 80) / 0.40 = 61.25
        assert!((metrics.overall_score().expect("assessed") - 61.25).abs() < 0.01);
    }

    #[test]
    fn test_all_dimensions_none_score_is_none() {
        let metrics = QualityMetrics::default();

        assert_eq!(metrics.overall_score(), None);
        assert!(metrics.assessed_dimensions().is_empty());
    }

    #[test]
    fn test_partial_dimensions_json_skips_none() {
        let metrics = QualityMetrics {
            completeness: Some(CompletenessMetrics {
                total_cells: 10,
                ..CompletenessMetrics::default()
            }),
            ..QualityMetrics::default()
        };

        // Top-level keys: `score_weights` names every dimension inside it.
        let json = serde_json::to_value(&metrics).unwrap();
        assert!(json.get("completeness").is_some());
        assert!(json.get("consistency").is_none());
        assert!(json.get("uniqueness").is_none());
        assert!(json.get("accuracy").is_none());
        assert!(json.get("timeliness").is_none());
    }

    #[test]
    fn a_dimension_with_no_denominator_is_not_serialized() {
        // `empty()` builds every dimension with zero counters, which is what an
        // engine produces for a header-only file. Serializing those defaults
        // published `valid_values_ratio: 100.0` from `values_checked: 0` (#622).
        let metrics = QualityMetrics::empty();
        assert!(metrics.assessed_dimensions().is_empty());

        let json = serde_json::to_value(&metrics).unwrap();
        for dimension in [
            "completeness",
            "consistency",
            "uniqueness",
            "accuracy",
            "timeliness",
            "validity",
            "precision",
        ] {
            assert!(
                json.get(dimension).is_none(),
                "{dimension} was serialized without having assessed anything: {json}"
            );
        }
    }

    #[test]
    fn a_zero_weighted_dimension_keeps_its_evidence() {
        // Serialization asks "did this measure anything", which is a wider
        // question than "is this behind the overall score". A weight of 0.0
        // removes a dimension from `assessed_dimensions` and from the
        // aggregate, and removes nothing from what it actually observed.
        let mut metrics = QualityMetrics::empty();
        metrics.validity = Some(ValidityMetrics {
            valid_values_ratio: 80.0,
            invalid_values: 2,
            values_checked: 10,
            contributions: None,
        });
        metrics.score_weights = QualityScoreWeights {
            validity: 0.0,
            ..QualityScoreWeights::default()
        };

        assert!(metrics.validity.as_ref().expect("present").is_assessed());
        assert!(metrics.validity_score().is_some());
        assert!(
            !metrics
                .assessed_dimensions()
                .contains(&QualityDimension::Validity)
        );
        assert_eq!(metrics.overall_score(), None);

        let json = serde_json::to_string(&metrics).unwrap();
        assert!(
            json.contains("valid_values_ratio"),
            "a measured dimension was dropped for carrying no weight: {json}"
        );
    }

    #[test]
    fn serialized_dimensions_are_exactly_the_ones_with_a_denominator() {
        let mut metrics = QualityMetrics::empty();
        metrics.completeness = Some(CompletenessMetrics {
            missing_values_ratio: 10.0,
            complete_records_ratio: 90.0,
            null_columns: vec!["a".to_string()],
            total_cells: 100,
            contributions: None,
        });
        metrics.validity = Some(ValidityMetrics {
            valid_values_ratio: 80.0,
            invalid_values: 2,
            values_checked: 10,
            contributions: None,
        });

        let assessed = metrics.assessed_dimensions();
        assert_eq!(
            assessed,
            vec![QualityDimension::Completeness, QualityDimension::Validity]
        );

        let json = serde_json::to_value(&metrics).unwrap();
        assert!(json.get("completeness").is_some());
        assert!(json.get("validity").is_some());
        assert!(json.get("consistency").is_none());
        assert!(json.get("precision").is_none());
    }

    #[test]
    fn is_assessed_agrees_with_the_dimension_score() {
        // One definition of "assessed" behind both, so a score can never be
        // None while its evidence claims to have measured something.
        let assessed = QualityMetrics {
            uniqueness: Some(UniquenessMetrics {
                duplicate_rows: 0,
                key_uniqueness: Some(100.0),
                high_cardinality_warning: false,
                rows_checked: 0,
                // No rows scanned, but a key column was identified, so the key
                // component alone still carries a measurement.
                key_column: Some("id".to_string()),
                key_values_checked: Some(10),
                duplicate_rows_approximate: false,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            ..QualityMetrics::default()
        };
        let uniqueness = assessed.uniqueness.as_ref().expect("present");
        assert!(uniqueness.is_assessed());
        assert!(assessed.uniqueness_score().is_some());

        let unassessed = QualityMetrics::empty();
        for metrics in [
            unassessed.completeness.as_ref().map(|m| m.is_assessed()),
            unassessed.consistency.as_ref().map(|m| m.is_assessed()),
            unassessed.uniqueness.as_ref().map(|m| m.is_assessed()),
            unassessed.accuracy.as_ref().map(|m| m.is_assessed()),
            unassessed.timeliness.as_ref().map(|m| m.is_assessed()),
            unassessed.validity.as_ref().map(|m| m.is_assessed()),
            unassessed.precision.as_ref().map(|m| m.is_assessed()),
        ] {
            assert_eq!(metrics, Some(false));
        }
    }

    #[test]
    fn test_partial_dimensions_flat_accessors_return_defaults() {
        let metrics = QualityMetrics::default();

        assert!((metrics.complete_records_ratio() - 100.0).abs() < 0.01);
        assert!((metrics.data_type_consistency() - 100.0).abs() < 0.01);
        assert_eq!(metrics.key_uniqueness(), None);
        assert!((metrics.missing_values_ratio() - 0.0).abs() < 0.01);
        assert_eq!(metrics.duplicate_rows(), 0);
        assert!(!metrics.high_cardinality_warning());
    }

    #[test]
    fn test_partial_dimension_flat_defaults_table() {
        struct Case {
            name: &'static str,
            metrics: QualityMetrics,
            has_completeness: bool,
            has_uniqueness: bool,
            has_accuracy: bool,
            missing_values_ratio: f64,
            key_uniqueness: Option<f64>,
            outlier_ratio: f64,
        }

        let cases = [
            Case {
                name: "only completeness",
                metrics: QualityMetrics {
                    completeness: Some(CompletenessMetrics {
                        missing_values_ratio: 12.5,
                        complete_records_ratio: 87.5,
                        null_columns: vec!["email".to_string()],
                        total_cells: 16,
                        contributions: None,
                    }),
                    ..QualityMetrics::default()
                },
                has_completeness: true,
                has_uniqueness: false,
                has_accuracy: false,
                missing_values_ratio: 12.5,
                key_uniqueness: None,
                outlier_ratio: 0.0,
            },
            Case {
                name: "only uniqueness",
                metrics: QualityMetrics {
                    uniqueness: Some(UniquenessMetrics {
                        duplicate_rows: 2,
                        key_uniqueness: Some(92.0),
                        high_cardinality_warning: true,
                        rows_checked: 25,
                        key_column: Some("user_id".to_string()),
                        key_values_checked: Some(25),
                        duplicate_rows_approximate: false,
                        duplicate_rows_exact_limit: None,
                        contributions: None,
                    }),
                    ..QualityMetrics::default()
                },
                has_completeness: false,
                has_uniqueness: true,
                has_accuracy: false,
                missing_values_ratio: 0.0,
                key_uniqueness: Some(92.0),
                outlier_ratio: 0.0,
            },
            Case {
                name: "only accuracy",
                metrics: QualityMetrics {
                    accuracy: Some(AccuracyMetrics {
                        outlier_ratio: 6.25,
                        outlier_values_checked: Some(16),
                        range_violations: 1,
                        negative_values_in_positive: 1,
                        numeric_values_checked: 16,
                        rule_values_checked: 8,
                        rule_violating_values: 1,
                        contributions: None,
                    }),
                    ..QualityMetrics::default()
                },
                has_completeness: false,
                has_uniqueness: false,
                has_accuracy: true,
                missing_values_ratio: 0.0,
                key_uniqueness: None,
                outlier_ratio: 6.25,
            },
        ];

        for case in cases {
            assert_eq!(
                case.metrics.completeness.is_some(),
                case.has_completeness,
                "{} completeness presence",
                case.name
            );
            assert_eq!(
                case.metrics.uniqueness.is_some(),
                case.has_uniqueness,
                "{} uniqueness presence",
                case.name
            );
            assert_eq!(
                case.metrics.accuracy.is_some(),
                case.has_accuracy,
                "{} accuracy presence",
                case.name
            );
            assert!(
                (case.metrics.missing_values_ratio() - case.missing_values_ratio).abs() < 0.01,
                "{} missing_values_ratio",
                case.name
            );
            match (case.metrics.key_uniqueness(), case.key_uniqueness) {
                (Some(got), Some(want)) => assert!(
                    (got - want).abs() < 0.01,
                    "{} key_uniqueness: got {got}, want {want}",
                    case.name
                ),
                (got, want) => assert_eq!(got, want, "{} key_uniqueness", case.name),
            }
            assert!(
                (case.metrics.outlier_ratio() - case.outlier_ratio).abs() < 0.01,
                "{} outlier_ratio",
                case.name
            );
        }
    }

    #[test]
    fn unmeasured_key_uniqueness_serializes_as_null() {
        let without_key = QualityMetrics {
            uniqueness: Some(UniquenessMetrics {
                duplicate_rows: 1,
                key_uniqueness: None,
                high_cardinality_warning: false,
                rows_checked: 10,
                key_column: None,
                key_values_checked: None,
                duplicate_rows_approximate: false,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            ..QualityMetrics::default()
        };
        let document = serde_json::to_value(&without_key).unwrap();
        assert_eq!(
            document["uniqueness"]["key_uniqueness"],
            serde_json::Value::Null
        );

        let all_null_key = QualityMetrics {
            uniqueness: Some(UniquenessMetrics {
                duplicate_rows: 0,
                key_uniqueness: None,
                high_cardinality_warning: false,
                rows_checked: 10,
                key_column: Some("id".to_string()),
                key_values_checked: Some(0),
                duplicate_rows_approximate: false,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            ..QualityMetrics::default()
        };
        let document = serde_json::to_value(&all_null_key).unwrap();
        assert_eq!(document["uniqueness"]["key_column"], "id");
        assert_eq!(document["uniqueness"]["key_values_checked"], 0);
        assert_eq!(
            document["uniqueness"]["key_uniqueness"],
            serde_json::Value::Null
        );

        let measured_key = QualityMetrics {
            uniqueness: Some(UniquenessMetrics {
                duplicate_rows: 0,
                key_uniqueness: Some(66.6666),
                high_cardinality_warning: false,
                rows_checked: 3,
                key_column: Some("id".to_string()),
                key_values_checked: Some(3),
                duplicate_rows_approximate: false,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            ..QualityMetrics::default()
        };
        let document = serde_json::to_value(&measured_key).unwrap();
        assert_eq!(document["uniqueness"]["key_uniqueness"], 66.67);
    }

    #[test]
    fn legacy_report_placeholder_key_uniqueness_loads_as_none() {
        // 0.14.x report with key_column: null and placeholder key_uniqueness: 100.0
        let v014_null_key = serde_json::json!({
            "duplicate_rows": 2,
            "key_uniqueness": 100.0,
            "high_cardinality_warning": false,
            "rows_checked": 10,
            "key_column": null
        });
        let loaded: UniquenessMetrics = serde_json::from_value(v014_null_key).unwrap();
        assert_eq!(loaded.key_column, None);
        assert_eq!(loaded.key_uniqueness, None);
        assert!(!loaded.key_measured());

        // Pre-0.13 report with no key_column field at all: follows key_measured()
        // and reads key_uniqueness as None.
        let pre_013_no_key = serde_json::json!({
            "duplicate_rows": 0,
            "key_uniqueness": 100.0,
            "high_cardinality_warning": false,
            "rows_checked": 10
        });
        let loaded: UniquenessMetrics = serde_json::from_value(pre_013_no_key).unwrap();
        assert_eq!(loaded.key_column, None);
        assert_eq!(loaded.key_uniqueness, None);

        // 0.13/0.14 report with declared all-null key (key_values_checked: 0)
        let all_null_key = serde_json::json!({
            "duplicate_rows": 5,
            "key_uniqueness": 100.0,
            "high_cardinality_warning": false,
            "rows_checked": 10,
            "key_column": "id",
            "key_values_checked": 0
        });
        let loaded: UniquenessMetrics = serde_json::from_value(all_null_key).unwrap();
        assert_eq!(loaded.key_column.as_deref(), Some("id"));
        assert_eq!(loaded.key_values_checked, Some(0));
        assert_eq!(loaded.key_uniqueness, None);
        assert!(!loaded.key_measured());

        // Pre-0.13 report with key_column present and no key_values_checked keeps its number.
        let pre_013_with_key = serde_json::json!({
            "duplicate_rows": 0,
            "key_uniqueness": 95.0,
            "high_cardinality_warning": false,
            "rows_checked": 20,
            "key_column": "order_id"
        });
        let loaded: UniquenessMetrics = serde_json::from_value(pre_013_with_key).unwrap();
        assert_eq!(loaded.key_column.as_deref(), Some("order_id"));
        assert_eq!(loaded.key_uniqueness, Some(95.0));
        assert!(loaded.key_measured());

        // Saved QualityAssessment from 0.14.x with placeholder 100.0 and saved scores
        // still passes saved-score validation and reads key_uniqueness as None.
        let assessment = QualityAssessment::exact(perfect_assessed());
        let mut document = serde_json::to_value(&assessment).unwrap();
        document["metrics"]["uniqueness"]["key_uniqueness"] = serde_json::json!(100.0);
        document["metrics"]["uniqueness"]["key_column"] = serde_json::Value::Null;
        let restored: QualityAssessment = serde_json::from_value(document).unwrap();
        assert_eq!(restored.metrics.key_uniqueness(), None);
        assert_eq!(restored.score(), Some(100.0));
    }
}
