use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use dataprof_core::{
    AccuracyComparison, AccuracyScoring, AnalysisOptions, ColumnProfile, CompletenessScoring,
    CsvSourceMetadata, DataSource, DateForms, DateStatistics, DecimalSeparatorValues,
    DeclaredTextTyping, DistinctRatioUnits, ExecutionMetadata, FileFormat, GroupBySettings,
    JsonNumberReading, KeyColumnSource, KeyUniquenessUnits, Locale, MetricPack, NullTokenSet,
    OutlierSpread, OutlierUnits, PatternMatchCount, PrecisionScoring, ProfileGroups,
    QualityScoreWeights, RangeRuleCount, SampledScoreEstimator, SemanticHintBinding,
    ShapeMomentEstimator, SlashDateConsistency, StatisticRounding, TemporalPairOrder,
    TextLengthUnit, TimelinessStaleness, ValueFacts,
};
use dataprof_metrics::{
    AccuracyMetrics, CompletenessMetrics, ConsistencyMetrics, MetricConfidence, PrecisionMetrics,
    QualityAssessment, QualityMetrics, TimelinessMetrics, ValidityMetrics,
};

use crate::quality_gate::unchanged_content::{ContentChange, content_change, unchanged_since};

/// Version of the serialized `ProfileReport` schema written by this build.
///
/// This is intentionally independent of the package version: the document
/// format only changes when the schema itself changes, not on every release.
///
/// Compatibility policy for readers:
/// - Documents without a `schema_version` field are legacy pre-0.10 reports
///   and deserialize with `schema_version == 0`.
/// - Unknown *additive* fields written by a newer dataprof are ignored, so a
///   reader accepts any document whose `schema_version` is at most this
///   constant.
/// - A document with a `schema_version` greater than this constant fails to
///   deserialize with an explicit error instead of being partially decoded
///   into a plausible-but-wrong report.
pub const REPORT_SCHEMA_VERSION: u32 = 1;

/// Why a report does or does not carry a quality assessment.
///
/// `quality` alone cannot answer that. A run that never asked for quality
/// metrics and a run whose quality computation failed both leave it `None`,
/// so absence itself became the plausible value that hid the failure. This
/// names the difference: a consumer deciding on a report can tell "you did
/// not ask for this" from "this broke" from "there was nothing to measure".
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum QualityAnalysisStatus {
    /// Computed: `quality` carries the assessment.
    Computed,
    /// Not requested for this run — the quality pack was deselected.
    NotRequested,
    /// Requested, but no quality sample was supplied to the assembler.
    /// An empty sample is analyzed and reports `Computed`, even without columns.
    NoData,
    /// Requested, but every requested dimension measures whole rows and the
    /// run profiled a subset of columns. Completeness and uniqueness mean
    /// something else after projection, and the report cannot label only
    /// their row-level fields as projected, so they are withheld rather than
    /// published under full-row names.
    WithheldByProjection,
    /// Requested and attempted; the computation failed. `quality` is absent
    /// because the computation broke, not because nothing was asked for.
    Failed {
        /// The error the metrics calculator reported.
        error: String,
    },
    /// Written by a release that did not record this. Only reachable by
    /// deserializing a document from before the field existed that carries no
    /// quality assessment; a stored assessment is read back as `Computed`.
    Unrecorded,
}

/// Algorithm used for a column's canonical value fingerprint.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub enum ColumnFingerprintAlgorithm {
    /// XXH3-128 per canonical cell, summed modulo 2^128.
    #[serde(rename = "xxh3_128_sum_v1")]
    Xxh3_128SumV1,
}

impl ColumnFingerprintAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Xxh3_128SumV1 => "xxh3_128_sum_v1",
        }
    }
}

/// Algorithm used for the whole-row fingerprint.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub enum RowFingerprintAlgorithm {
    /// XXH3-128 per canonical row, summed modulo 2^128.
    #[serde(rename = "xxh3_128_row_sum_v1")]
    Xxh3_128SumV1,
}

impl RowFingerprintAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Xxh3_128SumV1 => "xxh3_128_row_sum_v1",
        }
    }
}

/// How the measurements in a report were defined.
///
/// `schema_version` answers whether a document validates. It cannot answer
/// whether two valid documents measured the same way: text lengths counted
/// UTF-8 bytes through 0.11 and count Unicode scalar values since, with no
/// change to the document's shape. This records each intentionally changed
/// definition by name, so a comparison can check exactly the ones both
/// reports declare.
///
/// Every field is optional. A field missing from a stored report means the
/// release that wrote it did not record that definition: unknown, never the
/// current one. Later releases add fields, which older readers ignore.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct MetricSemantics {
    /// Unit of `min_length`, `max_length` and `avg_length` on text columns.
    ///
    /// Absent means not recorded; an explicit null is malformed, so neither
    /// the reader nor the schema accepts one.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "TextLengthUnit")]
    pub text_length_unit: Option<TextLengthUnit>,
    /// The text and numeric values counted as null, which every `null_count`,
    /// inferred type, statistic and completeness figure depend on.
    ///
    /// Either `"common_markers"` for the frozen default vocabulary or a
    /// validated version-1 object carrying the default rule and optional
    /// per-column overrides. Absent means not recorded: the release that wrote
    /// the report counted only empty, `null` and `nan`, or recorded nothing at
    /// all.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "NullTokenSet")]
    pub null_tokens: Option<NullTokenSet>,
    /// Whether a top-level Arrow struct's null rows become null in its children.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "StructParentNulls")]
    pub struct_parent_nulls: Option<StructParentNulls>,
    /// What every pattern's `match_count` and `match_percentage` count.
    ///
    /// Absent means not recorded: through 0.12 they counted every regular
    /// expression match, validated or not.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "PatternMatchCount")]
    pub pattern_match_count: Option<PatternMatchCount>,
    /// The estimator behind every column's `skewness` and `kurtosis`.
    ///
    /// Absent means not recorded: through 0.12 both used a form that matches
    /// neither the population nor the adjusted estimators.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "ShapeMomentEstimator")]
    pub shape_moments: Option<ShapeMomentEstimator>,
    /// How every column's `mean`, `std_dev`, `variance`, `skewness` and
    /// `kurtosis` are rounded when serialized.
    ///
    /// Absent means not recorded: through 0.13 they kept 4 decimal places at
    /// any magnitude, where accumulation order could change the last digits.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "StatisticRounding")]
    pub statistic_rounding: Option<StatisticRounding>,
    /// What the range and sign rules behind the accuracy score count.
    ///
    /// Absent means not recorded: through 0.12 every rule failure counted,
    /// over the numeric values of every column.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "RangeRuleCount")]
    pub range_rule_count: Option<RangeRuleCount>,
    /// What `key_uniqueness` divides the key's distinct values by.
    ///
    /// Absent means not recorded: through 0.12 it divided by every row,
    /// nulls included.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "KeyUniquenessUnits")]
    pub key_uniqueness_units: Option<KeyUniquenessUnits>,
    /// What `uniqueness_ratio` and `high_cardinality_warning` divide a
    /// column's distinct values by.
    ///
    /// Absent means not recorded: through 0.14 both divided by every row,
    /// nulls included.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "DistinctRatioUnits")]
    pub distinct_ratio_units: Option<DistinctRatioUnits>,
    /// What `outlier_ratio` is measured over.
    ///
    /// Absent means not recorded: through 0.12 an untested source read 0 and
    /// still assessed accuracy.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "OutlierUnits")]
    pub outlier_units: Option<OutlierUnits>,
    /// Which column `key_uniqueness` may measure.
    ///
    /// Absent means not recorded: through 0.12 the first column with an
    /// id-like name was the key when none was declared.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "KeyColumnSource")]
    pub key_column_source: Option<KeyColumnSource>,
    /// How the accuracy score compares a value with its outlier fences and
    /// its range and sign bounds.
    ///
    /// Absent means not recorded: through 0.13 both comparisons went through
    /// the value's nearest `f64`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "AccuracyComparison")]
    pub accuracy_comparison: Option<AccuracyComparison>,
    /// How a JSON number whose value its nearest `f64` does not hold is read.
    ///
    /// Absent means not recorded: through 0.13 such a number was read as its
    /// nearest `f64`, which moved the consistency, precision, uniqueness,
    /// accuracy and overall scores of the same bytes.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "JsonNumberReading")]
    pub json_number_reading: Option<JsonNumberReading>,
    /// How a score computed over a retained sample estimates the score over
    /// every scanned value.
    ///
    /// Absent means not recorded: through 0.13 a sampled score pooled the
    /// column samples, so it could fall outside its own `score_bounds`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "SampledScoreEstimator")]
    pub sampled_score_estimator: Option<SampledScoreEstimator>,
    /// Which values a date column's `min_datetime`, `max_datetime`,
    /// `duration_days`, distributions, `slash_date_order` and `largest_gap`
    /// are computed over.
    ///
    /// Absent means not recorded: through 0.13 an engine that retained a
    /// bounded sample computed them from it, so on a source larger than the
    /// sample a date outside it was missing.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "DateStatistics")]
    pub date_statistics: Option<DateStatistics>,
    /// Which columns the outlier test behind `outlier_ratio` runs on.
    ///
    /// Absent means not recorded: through 0.13 a column whose quartiles
    /// coincided was tested, and every value off them was an outlier.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "OutlierSpread")]
    pub outlier_spread: Option<OutlierSpread>,
    /// Which text forms read as dates.
    ///
    /// Absent means not recorded: through 0.13 the spaced ISO datetime with a
    /// fraction or an offset (`2026-06-01 12:00:00+00:00`) was text.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "DateForms")]
    pub date_forms: Option<DateForms>,
    /// Which values are counted by column type inference and quality checks,
    /// and which dimensions carry `score_bounds` intervals. Absent for reports
    /// through 0.14, which used retained samples for several of these checks.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "ValueFacts")]
    pub value_facts: Option<ValueFacts>,
    /// Which columns timeliness checks for stale dates, and where unparseable
    /// dates on inferred `Date` columns are scored. Absent for reports through
    /// 0.14, which checked staleness and invalid dates on every inferred date
    /// column under timeliness.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "TimelinessStaleness")]
    pub timeliness_staleness: Option<TimelinessStaleness>,
    /// How precision reads decimal scale and whether it enters the overall
    /// score. Absent for reports through 0.14, which stripped trailing zeros
    /// and scored precision into `overall_score`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "PrecisionScoring")]
    pub precision_scoring: Option<PrecisionScoring>,
    /// Which components participate in the accuracy score (rules only;
    /// outliers reported as unscored diagnostics). Absent in older reports.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "AccuracyScoring")]
    pub accuracy_scoring: Option<AccuracyScoring>,
    /// Which components participate in the completeness score (cell share only;
    /// `incomplete_rows` reported as an unscored diagnostic). Absent in older
    /// reports.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "CompletenessScoring")]
    pub completeness_scoring: Option<CompletenessScoring>,
    /// Algorithm for `fingerprint` on a column. Absent in older reports.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "ColumnFingerprintAlgorithm")]
    pub column_fingerprint: Option<ColumnFingerprintAlgorithm>,
    /// Algorithm for `row_fingerprint`. Absent in older reports.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "RowFingerprintAlgorithm")]
    pub row_fingerprint: Option<RowFingerprintAlgorithm>,
    /// How consistency scores a column with mixed slash-date order
    /// (`slash_date_order: "mixed"`). Absent in older reports, which scored
    /// mixed slash-date columns without penalizing contradicting orders.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "SlashDateConsistency")]
    pub slash_date_consistency: Option<SlashDateConsistency>,
    /// What timeliness compares in a start/end pair. Absent in older reports,
    /// which compared calendar days.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "TemporalPairOrder")]
    pub temporal_pair_order: Option<TemporalPairOrder>,
    /// Which values consistency checks for mixed decimal separators. Absent
    /// in older reports, which checked every value, sentences included.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "DecimalSeparatorValues")]
    pub decimal_separator_values: Option<DecimalSeparatorValues>,
    /// When a column its source declares as text is typed numeric. Absent in
    /// older reports, which typed it from more than 80% numbers.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "DeclaredTextTyping")]
    pub declared_text_typing: Option<DeclaredTextTyping>,
}

/// Decode a field that may be absent (serde's `default` covers that) but,
/// when present, must carry a value: `Option<T>` alone reads `null` as `None`.
pub(crate) fn present_value<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl MetricSemantics {
    /// The definitions this build measures with.
    pub fn current() -> Self {
        Self {
            text_length_unit: Some(TextLengthUnit::UnicodeScalar),
            null_tokens: Some(NullTokenSet::CommonMarkers),
            struct_parent_nulls: Some(StructParentNulls::Propagated),
            pattern_match_count: Some(PatternMatchCount::Validated),
            shape_moments: Some(ShapeMomentEstimator::AdjustedSample),
            statistic_rounding: Some(StatisticRounding::FourDecimalsTwelveSignificant),
            range_rule_count: Some(RangeRuleCount::ViolatingValues),
            key_uniqueness_units: Some(KeyUniquenessUnits::NonNullValues),
            distinct_ratio_units: Some(DistinctRatioUnits::NonNullValues),
            outlier_units: Some(OutlierUnits::TestedValues),
            key_column_source: Some(KeyColumnSource::Declared),
            accuracy_comparison: Some(AccuracyComparison::ExactValues),
            json_number_reading: Some(JsonNumberReading::LiteralDigits),
            sampled_score_estimator: Some(SampledScoreEstimator::PopulationWeighted),
            date_statistics: Some(DateStatistics::EveryValue),
            outlier_spread: Some(OutlierSpread::NonzeroIqr),
            date_forms: Some(DateForms::TwoDigitYears),
            value_facts: Some(ValueFacts::ScanTallies),
            timeliness_staleness: Some(TimelinessStaleness::DeclaredOnly),
            precision_scoring: Some(PrecisionScoring::DiagnosticLiteralScale),
            accuracy_scoring: Some(AccuracyScoring::RulesOnly),
            completeness_scoring: Some(CompletenessScoring::CellShare),
            column_fingerprint: Some(ColumnFingerprintAlgorithm::Xxh3_128SumV1),
            row_fingerprint: Some(RowFingerprintAlgorithm::Xxh3_128SumV1),
            slash_date_consistency: Some(SlashDateConsistency::MajorityOrder),
            temporal_pair_order: Some(TemporalPairOrder::Timestamp),
            decimal_separator_values: Some(DecimalSeparatorValues::Numbers),
            declared_text_typing: Some(DeclaredTextTyping::EveryValueNumeric),
        }
    }

    /// Three-way comparison of two recorded semantics objects:
    ///
    /// - `Some(false)` when any definition recorded on both sides disagrees,
    ///   even if some unrelated definition is absent on either side.
    /// - `Some(true)` when every definition this build knows is recorded on
    ///   both sides and matches.
    /// - `None` when no recorded pair disagrees and at least one definition is
    ///   absent on either side.
    ///
    /// Destructured so a new field fails to compile here until it is compared.
    pub(crate) fn compare(&self, other: &Self) -> Option<bool> {
        let mut all_recorded = true;
        fn check<T: PartialEq>(
            left: &Option<T>,
            right: &Option<T>,
            all_recorded: &mut bool,
        ) -> bool {
            match (left, right) {
                (Some(left), Some(right)) => left == right,
                _ => {
                    *all_recorded = false;
                    true
                }
            }
        }
        let Self {
            text_length_unit,
            null_tokens,
            struct_parent_nulls,
            pattern_match_count,
            shape_moments,
            statistic_rounding,
            range_rule_count,
            key_uniqueness_units,
            distinct_ratio_units,
            outlier_units,
            key_column_source,
            accuracy_comparison,
            json_number_reading,
            sampled_score_estimator,
            date_statistics,
            outlier_spread,
            date_forms,
            value_facts,
            timeliness_staleness,
            precision_scoring,
            accuracy_scoring,
            completeness_scoring,
            column_fingerprint,
            row_fingerprint,
            slash_date_consistency,
            temporal_pair_order,
            decimal_separator_values,
            declared_text_typing,
        } = self;
        if !check(text_length_unit, &other.text_length_unit, &mut all_recorded)
            || !check(null_tokens, &other.null_tokens, &mut all_recorded)
            || !check(
                struct_parent_nulls,
                &other.struct_parent_nulls,
                &mut all_recorded,
            )
            || !check(
                pattern_match_count,
                &other.pattern_match_count,
                &mut all_recorded,
            )
            || !check(shape_moments, &other.shape_moments, &mut all_recorded)
            || !check(
                statistic_rounding,
                &other.statistic_rounding,
                &mut all_recorded,
            )
            || !check(range_rule_count, &other.range_rule_count, &mut all_recorded)
            || !check(
                key_uniqueness_units,
                &other.key_uniqueness_units,
                &mut all_recorded,
            )
            || !check(
                distinct_ratio_units,
                &other.distinct_ratio_units,
                &mut all_recorded,
            )
            || !check(outlier_units, &other.outlier_units, &mut all_recorded)
            || !check(
                key_column_source,
                &other.key_column_source,
                &mut all_recorded,
            )
            || !check(
                accuracy_comparison,
                &other.accuracy_comparison,
                &mut all_recorded,
            )
            || !check(
                json_number_reading,
                &other.json_number_reading,
                &mut all_recorded,
            )
            || !check(
                sampled_score_estimator,
                &other.sampled_score_estimator,
                &mut all_recorded,
            )
            || !check(date_statistics, &other.date_statistics, &mut all_recorded)
            || !check(outlier_spread, &other.outlier_spread, &mut all_recorded)
            || !check(date_forms, &other.date_forms, &mut all_recorded)
            || !check(value_facts, &other.value_facts, &mut all_recorded)
            || !check(
                timeliness_staleness,
                &other.timeliness_staleness,
                &mut all_recorded,
            )
            || !check(
                precision_scoring,
                &other.precision_scoring,
                &mut all_recorded,
            )
            || !check(accuracy_scoring, &other.accuracy_scoring, &mut all_recorded)
            || !check(
                completeness_scoring,
                &other.completeness_scoring,
                &mut all_recorded,
            )
            || !check(
                column_fingerprint,
                &other.column_fingerprint,
                &mut all_recorded,
            )
            || !check(row_fingerprint, &other.row_fingerprint, &mut all_recorded)
            || !check(
                slash_date_consistency,
                &other.slash_date_consistency,
                &mut all_recorded,
            )
            || !check(
                temporal_pair_order,
                &other.temporal_pair_order,
                &mut all_recorded,
            )
            || !check(
                decimal_separator_values,
                &other.decimal_separator_values,
                &mut all_recorded,
            )
            || !check(
                declared_text_typing,
                &other.declared_text_typing,
                &mut all_recorded,
            )
        {
            return Some(false);
        }
        all_recorded.then_some(true)
    }
}

/// How Arrow struct row nulls affect the profiled child columns.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum StructParentNulls {
    /// A null struct row makes each child null.
    Propagated,
}

/// The locale a report's detected patterns were ranked with: `none`, or the
/// ISO 3166-1 alpha-2 code of a [`Locale`] the pattern catalogue supports.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub enum PatternLocale {
    /// No locale: patterns were ranked without a locale preference.
    #[serde(rename = "none")]
    Unset,
    /// Canada.
    #[serde(rename = "CA")]
    Ca,
    /// Germany.
    #[serde(rename = "DE")]
    De,
    /// France.
    #[serde(rename = "FR")]
    Fr,
    /// United Kingdom.
    #[serde(rename = "GB")]
    Gb,
    /// Italy.
    #[serde(rename = "IT")]
    It,
    /// United States.
    #[serde(rename = "US")]
    Us,
}

impl From<Option<Locale>> for PatternLocale {
    fn from(locale: Option<Locale>) -> Self {
        match locale {
            None => Self::Unset,
            Some(Locale::Ca) => Self::Ca,
            Some(Locale::De) => Self::De,
            Some(Locale::Fr) => Self::Fr,
            Some(Locale::Gb) => Self::Gb,
            Some(Locale::It) => Self::It,
            Some(Locale::Us) => Self::Us,
        }
    }
}

impl PatternLocale {
    /// The locale, or `None` when patterns were ranked without one.
    pub fn locale(self) -> Option<Locale> {
        match self {
            Self::Unset => None,
            Self::Ca => Some(Locale::Ca),
            Self::De => Some(Locale::De),
            Self::Fr => Some(Locale::Fr),
            Self::Gb => Some(Locale::Gb),
            Self::It => Some(Locale::It),
            Self::Us => Some(Locale::Us),
        }
    }
}

/// Which of the source's columns a run profiled.
///
/// A projection that names a column the source lacks is refused before
/// profiling, so a report with [`ColumnSelection::All`] that has no profile
/// for a column shows the source has no such column, and one with
/// [`ColumnSelection::Listed`] shows only that the caller did not select it.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(tag = "selection", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ColumnSelection {
    /// Every column of the source.
    All,
    /// Only the named columns.
    #[non_exhaustive]
    Listed {
        /// The names as the caller gave them.
        names: Vec<String>,
    },
}

impl ColumnSelection {
    /// The selection `options` profile with.
    pub fn from_options(options: &AnalysisOptions) -> Self {
        match options.columns() {
            None => Self::All,
            Some(names) => Self::Listed {
                names: names.to_vec(),
            },
        }
    }

    /// Whether the selection includes `column`, which a source that has the
    /// column profiles.
    pub fn includes(&self, column: &str) -> bool {
        match self {
            Self::All => true,
            Self::Listed { names } => names.iter().any(|name| name == column),
        }
    }
}

/// The analysis settings a report was profiled with that change what its
/// scores measure on unchanged data and are recorded nowhere else in it.
///
/// [`MetricSemantics`] records how a release defines its measurements; this
/// records what the caller chose. The score weights live in the quality
/// assessment and the semantic hints in the hint bindings, so they are not
/// repeated here. Later releases add fields, which older readers ignore, and a
/// field missing from a stored report means the release did not record it.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct AnalysisSettings {
    /// The locale detected patterns were ranked with, which the validity
    /// score reads.
    pub pattern_locale: PatternLocale,
    /// The columns the run profiled. A dataset-level score has the column
    /// set as its subject, and a report without a column's profile needs this
    /// to tell a column the source lacks from one that was not selected.
    pub columns: ColumnSelection,
    /// The metric packs the run computed, `schema` always among them, in a
    /// fixed order: `schema`, `statistics`, `patterns`, `quality`. Without
    /// `patterns` no column has detected patterns, so validity is not
    /// assessed and the overall score averages the other dimensions; an
    /// empty `quality_dimensions` selection drops `quality`. Absent from a
    /// report written before 0.14, which did not record them.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "Vec<MetricPack>")]
    pub metric_packs: Option<Vec<MetricPack>>,
    /// The start/end column pairs `temporal_pairs` declared, each once,
    /// sorted by start then end. Timeliness counts a row whose start date
    /// falls after its end date in a declared pair, so two runs that pair
    /// the same columns differently score timeliness differently. The
    /// calculator compares each pair once whatever order the list gives, so
    /// the record keeps direction and drops order and repetition. Empty when
    /// none were declared; absent from a report written before 0.14, which
    /// recorded only the columns the pairs named.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "Vec<TemporalPair>")]
    pub temporal_pairs: Option<Vec<TemporalPair>>,
    /// Caller-chosen exact distinct limits, by profiled column name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unique_count_exact_limits: BTreeMap<String, usize>,
    /// Caller-chosen exact value-counts caps, by profiled column name (#1067).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub value_counts: BTreeMap<String, usize>,
    /// Requested grouping column and effective group cap (#1154).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "GroupBySettings")]
    pub group_by: Option<GroupBySettings>,
    /// Requested key groups and their effective distinct limit.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "crate::UniqueKeySettings")]
    pub unique_keys: Option<crate::UniqueKeySettings>,
    /// Columns excluded from the whole-row fingerprint used by
    /// `max_unchanged_days`, sorted and deduplicated (#1661). Absent when
    /// none were ignored.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unchanged_ignore_columns: Vec<String>,
}

/// A start/end column pair declared through `temporal_pairs`.
///
/// Read only from its object form, `{"start": ..., "end": ...}`: a derived
/// reader would also take a two-element list, which the schema and the
/// Python reader reject.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct TemporalPair {
    /// The column whose date must not fall after `end`'s.
    pub start: String,
    /// The column whose date must not fall before `start`'s.
    pub end: String,
}

impl<'de> serde::Deserialize<'de> for TemporalPair {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PairVisitor;

        impl<'de> serde::de::Visitor<'de> for PairVisitor {
            type Value = TemporalPair;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str(r#"a temporal pair {"start": ..., "end": ...}"#)
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<TemporalPair, A::Error> {
                use serde::de::Error;
                let (mut start, mut end) = (None, None);
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "start" if start.is_some() => {
                            return Err(A::Error::duplicate_field("start"));
                        }
                        "end" if end.is_some() => return Err(A::Error::duplicate_field("end")),
                        "start" => start = Some(map.next_value::<String>()?),
                        "end" => end = Some(map.next_value::<String>()?),
                        // A later writer may add keys, which this reader ignores.
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(TemporalPair {
                    start: start.ok_or_else(|| A::Error::missing_field("start"))?,
                    end: end.ok_or_else(|| A::Error::missing_field("end"))?,
                })
            }
        }

        deserializer.deserialize_map(PairVisitor)
    }
}

impl TemporalPair {
    /// The pair comparing `start` with `end`.
    pub fn new(start: impl Into<String>, end: impl Into<String>) -> Self {
        Self {
            start: start.into(),
            end: end.into(),
        }
    }

    /// The pairs `declared` names, each once, sorted: what the calculator
    /// compares, whatever order or repetition the list was given in.
    pub fn canonical(declared: &[(String, String)]) -> Vec<Self> {
        let mut pairs: Vec<Self> = declared
            .iter()
            .map(|(start, end)| Self::new(start.clone(), end.clone()))
            .collect();
        pairs.sort();
        pairs.dedup();
        pairs
    }
}

impl AnalysisSettings {
    /// The settings `options` profile with.
    pub fn from_options(options: &AnalysisOptions) -> Self {
        Self {
            pattern_locale: options.locale().into(),
            columns: ColumnSelection::from_options(options),
            metric_packs: Some(options.selected_metric_packs()),
            temporal_pairs: Some(TemporalPair::canonical(
                &options.semantic_hints().temporal_pairs,
            )),
            unique_count_exact_limits: options.unique_count_exact_limits().clone(),
            value_counts: options.value_counts().clone(),
            group_by: GroupBySettings::from_options(options),
            unique_keys: crate::UniqueKeySettings::from_options(options),
            unchanged_ignore_columns: options.unchanged_ignore_columns().to_vec(),
        }
    }
}

/// The dataprof build that produced a report.
///
/// `version` alone cannot tell a development build from the release it
/// follows: both carry the workspace version until the next release bumps it.
/// The commit and the dirty flag tell them apart where the build knows them.
///
/// Absent `commit` and `dirty` mean the build did not record them: a crate
/// built from a package rather than a git checkout, or a build without a
/// usable `git`. An explicit null is malformed, so neither the reader nor the
/// schema accepts one.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct ReportGenerator {
    /// The dataprof package version, such as `"0.13.0"`.
    pub version: String,
    /// The full git commit hash the build was compiled from.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "String")]
    pub commit: Option<String>,
    /// Whether the compiled sources (`Cargo.toml`, `Cargo.lock` and `crates/`)
    /// had uncommitted changes when the build ran.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "bool")]
    pub dirty: Option<bool>,
}

/// The commit and dirty flag the embedding build recorded, if any.
static BUILD_IDENTITY: OnceLock<(Option<&'static str>, Option<bool>)> = OnceLock::new();

/// Record the build identity of the binary embedding this crate.
///
/// A build script here would rerun on every source change and rebuild every
/// crate that depends on this one, so the leaf crate that owns the build
/// (the Python extension) reads git and records the result once, at load.
/// Only the first call takes effect; reports built before it, and in builds
/// that never call it, record the version alone.
#[doc(hidden)]
pub fn record_build_identity(commit: Option<&'static str>, dirty: Option<bool>) {
    let _ = BUILD_IDENTITY.set((commit, dirty));
}

impl ReportGenerator {
    /// The build running now.
    pub fn current() -> Self {
        let (commit, dirty) = BUILD_IDENTITY.get().copied().unwrap_or((None, None));
        Self {
            version: env!("CARGO_PKG_VERSION").to_string(),
            commit: commit.map(str::to_string),
            dirty,
        }
    }
}

/// HTTP validators observed during a remote read.
///
/// Recorded under [`SourceIdentity::http`] whenever a report was read over
/// HTTP, including when the server sent no validator headers (in which case
/// both `etag` and `last_modified` are `None`).
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct HttpSourceIdentity {
    /// The HTTP `ETag` header verbatim as sent by the server (including quotes
    /// and any weak `W/` prefix). `None` when the server sent no usable `ETag`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "String")]
    pub etag: Option<String>,
    /// The HTTP `Last-Modified` header verbatim as sent by the server. `None`
    /// when the server sent no usable `Last-Modified` header.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "String")]
    pub last_modified: Option<String>,
    /// Whether every byte the report read came from one consistent HTTP
    /// representation: true when all bytes came from one single HTTP response,
    /// or when every ranged read was verified against a strong `ETag`. False
    /// otherwise.
    pub pinned: bool,
}

impl HttpSourceIdentity {
    /// HTTP validators observed during a remote read.
    pub fn new(etag: Option<String>, last_modified: Option<String>, pinned: bool) -> Self {
        Self {
            etag,
            last_modified,
            pinned,
        }
    }
}

/// Which data a report describes, as far as the caller or the read can say.
///
/// [`DataSource`] says where the data was read from; a path or a stream name
/// is a location, and the data behind it can change. This records an identity
/// of the data itself, so a pipeline can check that what it promotes is what
/// was profiled. Each member names its kind; a later release may add others,
/// such as a digest of the bytes read, and a reader ignores members it does
/// not know.
///
/// It is provenance, not a metric: two input paths over the same logical data
/// carry different identities, so it stays outside the serialized-value
/// parity comparison.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct SourceIdentity {
    /// Number of files in a Parquet dataset.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "usize")]
    pub part_count: Option<usize>,
    /// Total bytes of all Parquet parts, including in flat summaries.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "u64")]
    pub parts_size_bytes: Option<u64>,
    /// SHA-256 of ordered Parquet part names and sizes.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "dataprof_core::serde_helpers::deserialize_sha256_hex"
    )]
    #[schemars(with = "String", regex(pattern = "^[0-9a-f]{64}$"))]
    pub parts_sha256: Option<String>,
    /// A version of the source supplied by the caller and recorded verbatim:
    /// a table snapshot ID, a commit version, a load or batch ID. dataprof
    /// neither interprets nor verifies it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "String")]
    pub version: Option<String>,
    /// HTTP validators observed during a remote HTTP read; see
    /// [`HttpSourceIdentity`]. `None` when no HTTP read happened.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "HttpSourceIdentity")]
    pub http: Option<HttpSourceIdentity>,
    /// Lowercase hexadecimal SHA-256 digest of the raw input bytes.
    /// Complete text scans hash files, buffers and readers by default.
    /// An opted-in Parquet digest covers the entire file or buffer even
    /// when a row cap limits profiling.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "dataprof_core::serde_helpers::deserialize_sha256_hex"
    )]
    #[schemars(with = "String", regex(pattern = "^[0-9a-f]{64}$"))]
    pub content_sha256: Option<String>,
}

impl SourceIdentity {
    /// An identity holding a caller-supplied version.
    pub fn with_version(version: impl Into<String>) -> Self {
        Self {
            version: Some(version.into()),
            ..Self::default()
        }
    }

    /// An identity holding HTTP validators from a remote read.
    pub fn with_http(http: HttpSourceIdentity) -> Self {
        Self {
            http: Some(http),
            ..Self::default()
        }
    }

    /// An identity holding the lowercase hex SHA-256 digest of the file's raw
    /// on-disk bytes.
    pub fn with_content_sha256(digest: impl Into<String>) -> Self {
        Self {
            content_sha256: Some(digest.into()),
            ..Self::default()
        }
    }
}

/// The days on which a report's content was seen (#1546).
///
/// A day is the reference date of a run: the `reference_date` the caller gave,
/// or the UTC date it ran on.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct ContentSeen {
    /// The earliest day this content is known from. A new report has its own
    /// day here; [`ProfileReport::for_promotion`] carries the baseline's while
    /// the content stays the same.
    #[schemars(with = "String", extend("format" = "date"))]
    pub first: chrono::NaiveDate,
    /// The day of the report itself.
    #[schemars(with = "String", extend("format" = "date"))]
    pub last: chrono::NaiveDate,
}

impl ContentSeen {
    /// Content seen on `date` only.
    pub(crate) fn on(date: chrono::NaiveDate) -> Self {
        Self {
            first: date,
            last: date,
        }
    }

    /// The same day, for content already seen on `first`.
    pub(crate) fn carried_from(self, first: chrono::NaiveDate) -> Self {
        Self {
            first: self.first.min(first),
            ..self
        }
    }

    /// The days from [`Self::first`] to [`Self::last`].
    pub fn days_unchanged(self) -> i64 {
        (self.last - self.first).num_days()
    }
}

/// Complete profiling report for a data source.
///
/// Contains column-level statistics, execution metadata, and an optional
/// Quality assessment informed by ISO 8000/25012 concepts. This is the primary output of all
/// profiling operations (`Profiler::analyze_file`, `Profiler::analyze_source`, etc.).
#[derive(Debug, Clone, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ProfileReport {
    /// Version of the serialized report schema (see [`REPORT_SCHEMA_VERSION`]).
    ///
    /// `0` means the document predates schema versioning (a 0.9-era report).
    /// Deserialization rejects versions newer than [`REPORT_SCHEMA_VERSION`].
    #[schemars(schema_with = "schema_version_schema")]
    pub schema_version: u32,
    /// Unique identifier for this report (UUID v4)
    pub id: String,
    /// Timestamp when the report was generated (ISO 8601 / RFC 3339)
    pub timestamp: String,
    /// Data source metadata (file, query, etc.)
    pub data_source: DataSource,
    /// Column-level profiling results
    pub column_profiles: Vec<ColumnProfile>,
    /// Execution metadata (timing, rows processed, truncation info, etc.)
    pub execution: ExecutionMetadata,
    /// Data quality assessment (optional — partial analysis may skip quality)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality: Option<QualityAssessment>,
    /// What happened to the quality computation. Always present: it is the
    /// reason `quality` is or is not there, and a report must never leave a
    /// failed computation to a log line. Additive field — documents written
    /// before it deserialize as [`QualityAnalysisStatus::Unrecorded`], or as
    /// `Computed` when they carry an assessment.
    ///
    /// This and `quality` are two halves of one fact:
    /// [`Computed`](QualityAnalysisStatus::Computed) accompanies an assessment
    /// and every other status accompanies its absence. Construction goes
    /// through [`ReportAssembler`](crate::ReportAssembler), which derives one
    /// from the other, and deserialization rejects a document that pairs them
    /// any other way. Assigning either field directly can still break the
    /// pair, and such a report serializes into a document this crate will
    /// refuse to read back.
    pub quality_status: QualityAnalysisStatus,
    /// Per-column evidence of how each semantic hint bound to the data.
    ///
    /// Empty when no hints were supplied. Recorded for provenance: a hint proven
    /// inert over the full data is rejected before a report is returned, so a
    /// successful report only carries bindings that matched something or whose
    /// evidence was sampled. Additive field — older readers ignore it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub semantic_hint_bindings: Vec<SemanticHintBinding>,
    /// How this report's measurements were defined; see [`MetricSemantics`].
    ///
    /// Every report this build produces records [`MetricSemantics::current`].
    /// `None` is a document written before dataprof recorded it, and its
    /// definitions are unknown. Loading and saving keep the value the
    /// document had rather than the reader's. Additive field.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "MetricSemantics")]
    pub metric_semantics: Option<MetricSemantics>,
    /// Columns that gained logical nulls from an Arrow struct's parent mask
    /// in the rows read. Omitted when none gained nulls or the writer did not
    /// record this evidence. See `metric_semantics.struct_parent_nulls`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub struct_parent_null_columns: BTreeSet<String>,
    /// The analysis settings it was profiled with; see [`AnalysisSettings`].
    ///
    /// Every report a profiling run assembles records them. `None` is a
    /// document written before dataprof recorded them, or a report built
    /// directly with [`ProfileReport::new`]: the settings are unknown, not the
    /// defaults. Additive field.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "AnalysisSettings")]
    pub analysis_settings: Option<AnalysisSettings>,
    /// Repeat counts for explicitly requested key groups.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Vec<crate::CompositeKeySummary>")]
    pub composite_keys: Option<Vec<crate::CompositeKeySummary>>,
    /// Per-group profiles when `group_by` was requested (#1154). Absent when
    /// grouping was not requested or on reports written before it existed.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "ProfileGroups")]
    pub groups: Option<ProfileGroups>,
    /// The dataprof build that produced the report; see [`ReportGenerator`].
    ///
    /// Every report this build produces records [`ReportGenerator::current`].
    /// `None` is a document written before dataprof recorded it. Loading and
    /// saving keep the value the document had rather than the reader's.
    /// Additive field.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "ReportGenerator")]
    pub generator: Option<ReportGenerator>,
    /// Which data the report describes; see [`SourceIdentity`].
    ///
    /// `None` when nothing was recorded: HTTP routes record [`HttpSourceIdentity`]
    /// automatically, and callers that know the version they profiled supply
    /// `version`. Loading and saving keep it. Additive field.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "SourceIdentity")]
    pub source_identity: Option<SourceIdentity>,
    /// Order-independent fingerprint of whole rows on a complete scalar read.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "dataprof_core::serde_helpers::deserialize_column_fingerprint"
    )]
    #[schemars(
        with = "String",
        regex(pattern = "^[0-9a-f]{32}$"),
        length(min = 32, max = 32)
    )]
    pub row_fingerprint: Option<String>,
    /// Per-column carried lag in calendar days (`reference_date - max_datetime`)
    /// recorded for baseline-relative freshness checks (#1533).
    ///
    /// Populated for every date column with a valid `max_datetime` when the
    /// report carries a timeliness clock. Across promoted baselines
    /// ([`ProfileReport::for_promotion`]), a column whose `max_datetime` did
    /// not advance keeps the smaller of the baseline's carried lag and the
    /// current lag so a stalled feed cannot creep across repeated promotions.
    ///
    /// `None` on reports written before 0.16, when no timeliness clock was
    /// recorded, or when no column has a valid newest date; an explicit JSON
    /// `null` is malformed. Additive field.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "BTreeMap<String, i64>")]
    pub date_lag_days: Option<BTreeMap<String, i64>>,
    /// When this content was seen, for a check on a source that stopped
    /// changing (`max_unchanged_days`, #1546); see [`ContentSeen`].
    ///
    /// `None` on reports written before 0.16; an explicit JSON `null` is
    /// malformed. Additive field.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "ContentSeen")]
    pub content_seen: Option<ContentSeen>,
}

fn schema_version_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "integer",
        "const": REPORT_SCHEMA_VERSION,
        "minimum": 0
    })
}

/// The canonical persisted report and the legacy Python compatibility summary.
///
/// New JSON saves in both languages use `ProfileReport`. Python's `to_dict()`
/// remains a convenience projection, produced by `PythonProfileReportDocument`
/// below. Existing flat documents cannot acquire the source/quality provenance
/// they never recorded, so the v1 union remains an intentional compatibility
/// surface for loading and resaving those documents.
#[allow(dead_code)]
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(untagged)]
#[schemars(title = "ProfileReport")]
enum SerializedProfileReport {
    Rust(Box<ProfileReport>),
    Python(Box<PythonProfileReportDocument>),
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonProfileReportDocument {
    #[schemars(schema_with = "schema_version_schema")]
    schema_version: u32,
    source: String,
    source_type: PythonSourceType,
    /// The format a file, bytes or stream source was parsed as (#1028).
    /// Absent for a query or dataframe source, for a stream that recorded
    /// none, and in summaries written before 0.14.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "FileFormat")]
    source_format: Option<FileFormat>,
    /// Whether a dataframe source listed its columns before its rows (#1469).
    /// Absent for another kind of source and in summaries written before 0.15.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "bool")]
    columns_declared: Option<bool>,
    execution: PythonExecutionDocument,
    columns: Vec<PythonColumnDocument>,
    quality: Option<PythonQualityDocument>,
    quality_status: QualityAnalysisStatus,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    semantic_hint_bindings: Vec<SemanticHintBinding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "MetricSemantics")]
    metric_semantics: Option<MetricSemantics>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    struct_parent_null_columns: BTreeSet<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "AnalysisSettings")]
    analysis_settings: Option<AnalysisSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Vec<crate::CompositeKeySummary>")]
    composite_keys: Option<Vec<crate::CompositeKeySummary>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "PythonProfileGroupsDocument")]
    groups: Option<PythonProfileGroupsDocument>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "ReportGenerator")]
    generator: Option<ReportGenerator>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "SourceIdentity")]
    source_identity: Option<SourceIdentity>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "dataprof_core::serde_helpers::deserialize_column_fingerprint"
    )]
    #[schemars(
        with = "String",
        regex(pattern = "^[0-9a-f]{32}$"),
        length(min = 32, max = 32)
    )]
    row_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "CsvSourceMetadata")]
    csv_metadata: Option<CsvSourceMetadata>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
enum PythonSourceType {
    File,
    Query,
    Dataframe,
    Stream,
    Bytes,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonExecutionDocument {
    engine: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery_events: Option<Vec<dataprof_core::execution::RecoveryEvent>>,
    rows_processed: usize,
    columns_detected: usize,
    scan_time_ms: u128,
    source_exhausted: bool,
    truncation_reason: Option<String>,
    bytes_consumed: Option<u64>,
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_4_opt")]
    throughput_rows_sec: Option<f64>,
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2_opt")]
    memory_peak_mb: Option<f64>,
    error_count: usize,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "usize")]
    ragged_row_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unterminated_quote: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    nested_records: Option<dataprof_core::NestedRecords>,
    sampling_applied: bool,
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_4_opt")]
    sampling_ratio: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sampled_row_ranges: Option<Vec<[u64; 2]>>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonColumnDocument {
    name: String,
    data_type: PythonDataType,
    total_count: usize,
    null_count: usize,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "dataprof_core::serde_helpers::deserialize_column_fingerprint"
    )]
    #[schemars(
        with = "String",
        regex(pattern = "^[0-9a-f]{32}$"),
        length(min = 32, max = 32)
    )]
    fingerprint: Option<String>,
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2_opt")]
    null_percentage: Option<f64>,
    unique_count: Option<usize>,
    unique_count_is_approximate: Option<bool>,
    /// Distinct values as a fraction of the column's non-null values
    /// (`unique_count / (total_count - null_count)`), or `null` when distinct
    /// values were not counted or the column holds no non-null values.
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_4_opt")]
    uniqueness_ratio: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    invalid_count: Option<usize>,
    /// Counts per lexical class. The Python dialect writes them as a plain
    /// mapping, but it is the same four-key object the Rust dialect writes, so
    /// it is described by the same definition: a reader that accepted a partial
    /// mapping here would validate a document the Python loader then discards
    /// as incomplete rather than inventing the missing counts.
    #[serde(skip_serializing_if = "Option::is_none")]
    type_homogeneity: Option<dataprof_core::TypeHomogeneity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    locale_number_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    zero_padded_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dot_grouped_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    date_formats: Option<std::collections::BTreeMap<String, usize>>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    has_native_dates: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    numeric_date_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    numeric_date_form: Option<dataprof_core::NumericDateForm>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pattern_values_checked: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native_type: Option<dataprof_core::NativeType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_counts: Option<dataprof_core::ColumnValueCounts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_bounds: Option<dataprof_core::ColumnValueBounds>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stats: Option<PythonColumnStatsDocument>,
    #[serde(skip_serializing_if = "Option::is_none")]
    patterns: Option<Vec<PythonPatternDocument>>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
enum PythonDataType {
    String,
    Identifier,
    Integer,
    Float,
    Date,
    Boolean,
    Nested,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonColumnStatsDocument {
    #[serde(skip_serializing_if = "Option::is_none")]
    min: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mean: Option<f64>,
    // Outer None means this statistic does not apply to the column. An inner
    // None is a numeric spread that overflowed: keep its explicit JSON null.
    #[serde(
        default,
        deserialize_with = "deserialize_present_nullable_stat",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<f64>")]
    std_dev: Option<Option<f64>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present_nullable_stat",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<f64>")]
    variance: Option<Option<f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    median: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    skewness: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kurtosis: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    coefficient_of_variation: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    quartiles: Option<dataprof_core::Quartiles>,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_approximate: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outlier_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    exact: Option<dataprof_core::ExactNumericStats>,
    /// Shortest value, in Unicode scalar values. Not UTF-8 bytes and not
    /// grapheme clusters: ASCII text is unaffected by that distinction, while a
    /// combining sequence counts each scalar, so the decomposed and precomposed
    /// spellings of the same word report different lengths.
    #[serde(skip_serializing_if = "Option::is_none")]
    min_length: Option<usize>,
    /// Longest value, in Unicode scalar values. See `min_length`.
    #[serde(skip_serializing_if = "Option::is_none")]
    max_length: Option<usize>,
    /// Mean length, in Unicode scalar values. See `min_length`.
    #[serde(skip_serializing_if = "Option::is_none")]
    avg_length: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    true_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    false_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    true_ratio: Option<f64>,
    /// Earliest parsed date or datetime (`YYYY-MM-DD`), over every value read.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "String")]
    min_datetime: Option<String>,
    /// Latest parsed date or datetime (`YYYY-MM-DD`), over every value read.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "String")]
    max_datetime: Option<String>,
    /// Days between `min_datetime` and `max_datetime`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "f64")]
    duration_days: Option<f64>,
    /// Value counts by calendar year.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "BTreeMap<i32, usize>")]
    year_distribution: Option<BTreeMap<i32, usize>>,
    /// Value counts by calendar month (`1`..=`12`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "BTreeMap<u32, usize>")]
    month_distribution: Option<BTreeMap<u32, usize>>,
    /// Value counts by weekday name (`"Monday"`..=`"Sunday"`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "BTreeMap<String, usize>")]
    day_of_week_distribution: Option<BTreeMap<String, usize>>,
    /// Value counts by UTC hour (`0`..=`23`), present when any value carries a
    /// time of day.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "BTreeMap<u32, usize>")]
    hour_distribution: Option<BTreeMap<u32, usize>>,
    /// How the column's `NN/NN/YYYY` values were read (#811); absent when the
    /// column holds no slash dates.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "dataprof_core::SlashDateOrder")]
    slash_date_order: Option<dataprof_core::SlashDateOrder>,
    /// The longest stretch between two consecutive distinct days of the column
    /// (#1300); absent when no value parsed as a date or dates span more than
    /// 10,000 distinct years.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "dataprof_core::DateGap")]
    largest_gap: Option<dataprof_core::DateGap>,
}

fn deserialize_present_nullable_stat<'de, D>(
    deserializer: D,
) -> Result<Option<Option<f64>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde::Deserialize::deserialize(deserializer).map(Some)
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonPatternDocument {
    name: String,
    regex: String,
    match_count: usize,
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2")]
    match_percentage: f64,
    category: dataprof_core::PatternCategory,
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_4")]
    confidence: f64,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonQualityDocument {
    /// Null when no dimension was assessable; `assessed_dimensions` is then
    /// empty and every entry in `dimension_scores` is null.
    overall_score: Option<f64>,
    assessed_dimensions: Vec<PythonQualityDimension>,
    dimension_scores: std::collections::BTreeMap<PythonQualityDimension, Option<f64>>,
    low_sample_warning: bool,
    /// Metric components computed from every scanned row, in the labels of
    /// `sampled_dimensions`. With both lists recorded, a component carrying
    /// signal that neither names has unrecorded coverage, as on the full
    /// document (#1027). Absent in summaries written before 0.14, which read
    /// as before: a component not listed as sampled is exact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exact_dimensions: Option<Vec<String>>,
    /// Metric components computed from a retained quality sample rather than
    /// from every scanned row. Additive field: a document written before it
    /// existed omits it, and its absence is preserved on reload because
    /// unknown coverage is not the same statement as "nothing was sampled".
    /// Uniqueness appears here as `key_uniqueness` and `duplicate_rows`.
    #[serde(skip_serializing_if = "Option::is_none")]
    sampled_dimensions: Option<Vec<String>>,
    /// Labels of `sampled_dimensions` whose sampling no score reads: a
    /// scored dimension whose sampled numbers are all unscored diagnostics,
    /// such as accuracy with exact range and sign rules beside sampled
    /// outlier fences. The full document tells this from its contributions;
    /// the summary carries none. Absent when empty, and in summaries written
    /// before it existed, where every sampled label of a scored dimension
    /// reaches its score.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    diagnostic_sampled_dimensions: Option<Vec<String>>,
    /// Where the scores over every scanned row lie, when some were computed over a
    /// retained sample. Additive field, absent when every score is exact and
    /// on documents written before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    score_bounds: Option<dataprof_metrics::ScoreBounds>,
    /// Columns whose values no value-level check read, each with the reason,
    /// so a reader of `overall_score` sees which columns those checks never
    /// read (#1134).
    /// Empty when every column was checked. Absent in summaries written
    /// before 0.14, which did not record it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "Vec<dataprof_metrics::ColumnWithoutValueChecks>")]
    columns_without_value_checks: Option<Vec<dataprof_metrics::ColumnWithoutValueChecks>>,
    /// Weights behind `overall_score`, always written as the canonical
    /// document writes them, default weights included (#749). Summaries
    /// written before 0.13 omitted default weights, and before the field
    /// existed dropped custom ones too, so its absence there does not show
    /// which weights applied.
    #[serde(default)]
    score_weights: QualityScoreWeights,
    #[serde(skip_serializing_if = "Option::is_none")]
    completeness: Option<CompletenessMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    consistency: Option<ConsistencyMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uniqueness: Option<PythonUniquenessDocument>,
    #[serde(skip_serializing_if = "Option::is_none")]
    accuracy: Option<AccuracyMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timeliness: Option<TimelinessMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    validity: Option<ValidityMetrics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    precision: Option<PrecisionMetrics>,
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
enum PythonQualityDimension {
    Completeness,
    Consistency,
    Uniqueness,
    Accuracy,
    Timeliness,
    Validity,
    Precision,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonUniquenessDocument {
    duplicate_rows: usize,
    key_uniqueness: Option<f64>,
    /// True when any non-identifier column has a distinct-value ratio over its
    /// non-null values (`unique_count / (total_count - null_count)`) strictly
    /// above `high_cardinality_threshold` (default: 95%).
    high_cardinality_warning: bool,
    rows_checked: usize,
    key_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_values_checked: Option<usize>,
    duplicate_rows_approximate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    duplicate_rows_exact_limit: Option<usize>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    #[schemars(with = "Vec<dataprof_metrics::QualityContribution>")]
    contributions: Option<Vec<dataprof_metrics::QualityContribution>>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct PythonGroupProfileDocument {
    key: Vec<Option<String>>,
    rows: usize,
    column_profiles: Vec<PythonColumnDocument>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
enum PythonProfileGroupsDocument {
    Complete {
        columns: Vec<String>,
        limit: usize,
        items: Vec<PythonGroupProfileDocument>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slash_date_order: Option<dataprof_core::SlashDateOrder>,
    },
    Exceeded {
        columns: Vec<String>,
        limit: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slash_date_order: Option<dataprof_core::SlashDateOrder>,
    },
    Withheld {
        columns: Vec<String>,
        limit: usize,
        reason: String,
    },
}

fn python_column_document(column: &ColumnProfile) -> serde_json::Result<PythonColumnDocument> {
    use dataprof_core::{ColumnStats, DataType};

    let stats = match &column.stats {
        ColumnStats::Numeric(stats) => Some(serde_json::to_value(stats)?),
        ColumnStats::Text(stats) if column.total_count > 0 => Some(serde_json::to_value(stats)?),
        ColumnStats::DateTime(stats) => Some(serde_json::to_value(stats)?),
        ColumnStats::Boolean(stats) => Some(serde_json::to_value(stats)?),
        _ => None,
    }
    .map(serde_json::from_value)
    .transpose()?;
    Ok(PythonColumnDocument {
        name: column.name.clone(),
        data_type: match column.data_type {
            DataType::String => PythonDataType::String,
            DataType::Identifier => PythonDataType::Identifier,
            DataType::Integer => PythonDataType::Integer,
            DataType::Float => PythonDataType::Float,
            DataType::Date => PythonDataType::Date,
            DataType::Boolean => PythonDataType::Boolean,
            DataType::Nested => PythonDataType::Nested,
        },
        total_count: column.total_count,
        null_count: column.null_count,
        fingerprint: column.fingerprint.clone(),
        null_percentage: (column.total_count > 0)
            .then(|| column.null_count as f64 / column.total_count as f64 * 100.0),
        unique_count: column.unique_count,
        unique_count_is_approximate: column.unique_count_is_approximate,
        uniqueness_ratio: column.uniqueness_ratio(),
        invalid_count: column.invalid_count,
        type_homogeneity: column.type_homogeneity,
        locale_number_count: column.locale_number_count,
        zero_padded_count: column.zero_padded_count,
        dot_grouped_count: column.dot_grouped_count,
        date_formats: column.date_formats.clone(),
        has_native_dates: column.has_native_dates,
        numeric_date_count: column.numeric_date_count,
        numeric_date_form: column.numeric_date_form,
        pattern_values_checked: column.pattern_values_checked,
        native_type: column.native_type.clone(),
        value_counts: column.value_counts.clone(),
        value_bounds: column.value_bounds,
        stats,
        patterns: column.patterns.as_ref().map(|patterns| {
            patterns
                .iter()
                .map(|pattern| PythonPatternDocument {
                    name: pattern.name.clone(),
                    regex: pattern.regex.clone(),
                    match_count: pattern.match_count,
                    match_percentage: pattern.match_percentage,
                    category: pattern.category.clone(),
                    confidence: pattern.confidence,
                })
                .collect()
        }),
    })
}

fn python_groups_document(
    groups: &ProfileGroups,
) -> serde_json::Result<PythonProfileGroupsDocument> {
    Ok(match groups {
        ProfileGroups::Complete {
            columns,
            limit,
            items,
            slash_date_order,
            ..
        } => {
            let items = items
                .iter()
                .map(|item| {
                    Ok(PythonGroupProfileDocument {
                        key: item.key.clone(),
                        rows: item.rows,
                        column_profiles: item
                            .column_profiles
                            .iter()
                            .map(python_column_document)
                            .collect::<serde_json::Result<Vec<_>>>()?,
                    })
                })
                .collect::<serde_json::Result<Vec<_>>>()?;
            PythonProfileGroupsDocument::Complete {
                columns: columns.clone(),
                limit: *limit,
                items,
                slash_date_order: *slash_date_order,
            }
        }
        ProfileGroups::Exceeded {
            columns,
            limit,
            slash_date_order,
            ..
        } => PythonProfileGroupsDocument::Exceeded {
            columns: columns.clone(),
            limit: *limit,
            slash_date_order: *slash_date_order,
        },
        ProfileGroups::Withheld {
            columns,
            limit,
            reason,
            ..
        } => PythonProfileGroupsDocument::Withheld {
            columns: columns.clone(),
            limit: *limit,
            reason: reason.clone(),
        },
        _ => PythonProfileGroupsDocument::Exceeded {
            columns: groups.columns().to_vec(),
            limit: groups.limit(),
            slash_date_order: None,
        },
    })
}

impl PythonProfileReportDocument {
    fn from_report(report: &ProfileReport) -> serde_json::Result<Self> {
        use dataprof_core::TruncationReason;

        // Reuse the serialized metric blocks: their Serde implementations own
        // rounding and omission, rather than repeating those rules in Python.
        let columns = report
            .column_profiles
            .iter()
            .map(python_column_document)
            .collect::<serde_json::Result<Vec<_>>>()?;
        let groups = report
            .groups
            .as_ref()
            .map(python_groups_document)
            .transpose()?;

        let mut execution = serde_json::to_value(&report.execution)?;
        execution["truncation_reason"] =
            serde_json::to_value(report.execution.truncation_reason.as_ref().map(|reason| {
                match reason {
                    TruncationReason::MaxRows(n) => format!("max_rows({n})"),
                    TruncationReason::MaxBytes(n) => format!("max_bytes({n})"),
                    TruncationReason::MemoryPressure => "memory_pressure".to_string(),
                    TruncationReason::StopCondition(s) => format!("stop_condition({s})"),
                    TruncationReason::StreamClosed => "stream_closed".to_string(),
                    TruncationReason::Timeout => "timeout".to_string(),
                }
            }))?;

        let quality = report
            .quality
            .as_ref()
            .map(|assessment| {
                let metrics = &assessment.metrics;
                let mut document = serde_json::to_value(metrics)?;
                let scores = serde_json::to_value(assessment.scores())?;
                document["overall_score"] = scores["overall_score"].clone();
                // A document from a later v1 release may retain scores for a
                // dimension this build does not know. The canonical document
                // keeps them; the summary lists only the dimensions it types.
                let known: Vec<String> = dataprof_core::QualityDimension::all()
                    .into_iter()
                    .map(|dimension| dimension.to_string())
                    .collect();
                document["dimension_scores"] = scores["dimension_scores"]
                    .as_object()
                    .expect("dimension scores serialize as an object")
                    .iter()
                    .filter(|(name, _)| known.contains(name))
                    .map(|(name, score)| (name.clone(), score.clone()))
                    .collect();
                document["assessed_dimensions"] =
                    serde_json::to_value(metrics.assessed_dimensions())?;
                document["low_sample_warning"] =
                    serde_json::Value::Bool(metrics.low_sample_warning);
                if let Some(exact) = assessment.exact_dimensions() {
                    document["exact_dimensions"] = serde_json::to_value(exact)?;
                }
                if let Some(sampled) = assessment.sampled_dimensions() {
                    document["sampled_dimensions"] = serde_json::to_value(sampled)?;
                }
                let diagnostic = assessment.diagnostic_sampled_dimensions();
                if !diagnostic.is_empty() {
                    document["diagnostic_sampled_dimensions"] = serde_json::to_value(diagnostic)?;
                }
                if let Some(bounds) = assessment.score_bounds() {
                    document["score_bounds"] = serde_json::to_value(bounds)?;
                }
                if let Some(columns) = assessment.columns_without_value_checks() {
                    document["columns_without_value_checks"] = serde_json::to_value(columns)?;
                }
                // The summary has always included this boolean, even when false.
                if let Some(uniqueness) = document.get_mut("uniqueness") {
                    uniqueness["duplicate_rows_approximate"] = serde_json::Value::Bool(
                        metrics
                            .uniqueness
                            .as_ref()
                            .expect("serialized uniqueness is present")
                            .duplicate_rows_approximate,
                    );
                }
                serde_json::from_value(document)
            })
            .transpose()?;

        Ok(Self {
            schema_version: report.schema_version,
            source: report.data_source.identifier(),
            source_type: match report.data_source {
                DataSource::File { .. } => PythonSourceType::File,
                DataSource::Query { .. } => PythonSourceType::Query,
                DataSource::DataFrame { .. } => PythonSourceType::Dataframe,
                DataSource::Stream { .. } => PythonSourceType::Stream,
                DataSource::Bytes { .. } => PythonSourceType::Bytes,
            },
            source_format: report.data_source.format().cloned(),
            columns_declared: report.data_source.columns_declared(),
            execution: serde_json::from_value(execution)?,
            columns,
            quality,
            quality_status: report.quality_status.clone(),
            semantic_hint_bindings: report.semantic_hint_bindings.clone(),
            metric_semantics: report.metric_semantics.clone(),
            struct_parent_null_columns: report.struct_parent_null_columns.clone(),
            analysis_settings: report.analysis_settings.clone(),
            composite_keys: report.composite_keys.clone(),
            groups,
            generator: report.generator.clone(),
            row_fingerprint: report.row_fingerprint.clone(),
            source_identity: report.source_identity.clone(),
            csv_metadata: report.data_source.csv_metadata().cloned(),
        })
    }
}

/// Generate the JSON Schema 2020-12 document for the current serialized report.
///
/// This is primarily used by the repository's schema generator and drift tests.
/// The committed, versioned document under `docs/schema/` is the public
/// interoperability contract.
#[doc(hidden)]
pub fn profile_report_schema_document() -> serde_json::Value {
    let mut document = schema_document::<SerializedProfileReport>(&format!(
        "profile-report.v{REPORT_SCHEMA_VERSION}"
    ));
    make_compatibility_defaults_optional(&mut document);
    document
}

/// The committed form of a serialized document's JSON Schema: published under
/// `name`, open to additive properties, in one key order.
pub(crate) fn schema_document<T: schemars::JsonSchema>(name: &str) -> serde_json::Value {
    let settings = schemars::generate::SchemaSettings::draft2020_12().for_serialize();
    let schema = settings.into_generator().into_root_schema_for::<T>();
    let mut document =
        serde_json::to_value(schema).expect("a Schemars schema must serialize to a JSON document");
    document
        .as_object_mut()
        .expect("a root Schemars schema must be a JSON object")
        .insert(
            "$id".to_string(),
            serde_json::Value::String(format!(
                "https://andreabozzo.github.io/dataprof/schema/{name}.schema.json"
            )),
        );
    allow_additive_properties(&mut document);
    canonicalize_key_order(&mut document);
    document
}

/// Sort every object's keys so the committed schema has one canonical byte
/// layout.
///
/// Key order carries no meaning in JSON Schema, but the committed document is a
/// reviewed artifact: it must not churn because `serde_json` switched its map
/// backing (`preserve_order`) or because Schemars changed the order in which it
/// builds a schema. Arrays such as `required` and `oneOf` keep their order,
/// which *is* meaningful.
fn canonicalize_key_order(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(object) => {
            for child in object.values_mut() {
                canonicalize_key_order(child);
            }
            let mut sorted: Vec<(String, serde_json::Value)> =
                std::mem::take(object).into_iter().collect();
            sorted.sort_by(|(left, _), (right, _)| left.cmp(right));
            object.extend(sorted);
        }
        serde_json::Value::Array(items) => {
            for item in items {
                canonicalize_key_order(item);
            }
        }
        _ => {}
    }
}

/// Drop fields that this build always writes but a reader supplies a default
/// for, from the schema's `required` lists.
///
/// A document written under an earlier v1 build does not carry them. Declaring
/// them required would fail validation for documents the readers accept, which
/// is the opposite of what an additive widening means.
fn make_compatibility_defaults_optional(document: &mut serde_json::Value) {
    for (pointer, field) in [
        ("/$defs/ProfileReport/required", "quality_status"),
        (
            "/$defs/PythonProfileReportDocument/required",
            "quality_status",
        ),
        (
            "/$defs/PythonQualityDocument/required",
            "sampled_dimensions",
        ),
        ("/$defs/QualityAssessment/required", "scores"),
        // Written always since 0.13 (#749), omitted at the defaults before.
        ("/$defs/QualityMetrics/required", "score_weights"),
        ("/$defs/PythonQualityDocument/required", "score_weights"),
        // Written only when some score was sampled.
        ("/$defs/QualityAssessment/required", "score_bounds"),
        // Written always since 0.14 (#1134), absent before.
        (
            "/$defs/QualityAssessment/required",
            "columns_without_value_checks",
        ),
        // Written only alongside Exact/NotAssessed confidence when unscored
        // diagnostic dimensions came from a retained sample.
        ("/$defs/QualityAssessment/required", "exact_dimensions"),
        ("/$defs/QualityAssessment/required", "sampled_dimensions"),
        // Written always since 0.13 (#1005), absent before.
        ("/$defs/AccuracyMetrics/required", "rule_values_checked"),
        ("/$defs/AccuracyMetrics/required", "rule_violating_values"),
    ] {
        if let Some(required) = document
            .pointer_mut(pointer)
            .and_then(serde_json::Value::as_array_mut)
        {
            required.retain(|declared| declared.as_str() != Some(field));
        }
    }
    // A definition left with nothing required carries no `required` list.
    if let Some(definitions) = document
        .pointer_mut("/$defs")
        .and_then(serde_json::Value::as_object_mut)
    {
        for definition in definitions.values_mut() {
            if let Some(object) = definition.as_object_mut()
                && object
                    .get("required")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(Vec::is_empty)
            {
                object.remove("required");
            }
        }
    }
}

fn allow_additive_properties(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(object) => {
            if object.get("additionalProperties") == Some(&serde_json::Value::Bool(false)) {
                object.remove("additionalProperties");
            }
            for child in object.values_mut() {
                allow_additive_properties(child);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                allow_additive_properties(item);
            }
        }
        _ => {}
    }
}

/// Compute per-column calendar-day lags (`reference_date - max_datetime`) from
/// a report's column profiles and timeliness clock. Returns `None` when no
/// timeliness clock was recorded or no column has a valid newest date.
fn compute_date_lag_days(
    columns: &[ColumnProfile],
    quality: Option<&QualityAssessment>,
) -> Option<BTreeMap<String, i64>> {
    let reference_date = quality?.metrics.timeliness.as_ref()?.clock?.reference_date;
    let mut lags = BTreeMap::new();
    // A report rebuilt from a document can repeat a name; like the gate, read
    // only the first profile of each name, even when its date is unusable.
    let mut seen = std::collections::HashSet::new();
    for column in columns {
        if !seen.insert(column.name.as_str()) {
            continue;
        }
        if let crate::quality_gate::NewestDate::Date { date, .. } =
            crate::quality_gate::newest_date(column)
        {
            lags.insert(column.name.clone(), (reference_date - date).num_days());
        }
    }
    (!lags.is_empty()).then_some(lags)
}

impl ProfileReport {
    /// Serialize the canonical persisted document with deterministic object-key
    /// order. Array order (columns, patterns, recovery events) is preserved.
    pub fn to_json(&self) -> serde_json::Result<String> {
        let mut document = serde_json::to_value(self)?;
        canonicalize_key_order(&mut document);
        serde_json::to_string_pretty(&document)
    }

    /// Serialize Python's historical summary projection. It deliberately omits
    /// some runtime metadata; use [`Self::to_json`] for lossless persistence.
    #[doc(hidden)]
    pub fn summary_json(&self) -> serde_json::Result<String> {
        let summary = PythonProfileReportDocument::from_report(self)?;
        serde_json::to_string(&summary)
    }

    /// Serialize `self.groups` in the flat Python summary form, if present.
    #[doc(hidden)]
    pub fn groups_summary_json(&self) -> serde_json::Result<Option<String>> {
        self.groups
            .as_ref()
            .map(|groups| {
                let doc = python_groups_document(groups)?;
                serde_json::to_string(&doc)
            })
            .transpose()
    }

    /// Create a new ProfileReport with auto-generated id and timestamp
    pub fn new(
        data_source: DataSource,
        column_profiles: Vec<ColumnProfile>,
        execution: ExecutionMetadata,
        quality: Option<QualityAssessment>,
    ) -> Self {
        let date_lag_days = compute_date_lag_days(&column_profiles, quality.as_ref());
        let now = chrono::Utc::now();
        Self {
            schema_version: REPORT_SCHEMA_VERSION,
            id: uuid::Uuid::new_v4().to_string(),
            timestamp: now.to_rfc3339(),
            data_source,
            column_profiles,
            execution,
            quality_status: match quality {
                Some(_) => QualityAnalysisStatus::Computed,
                // A caller constructing a report directly did not compute
                // quality; `ReportAssembler` overrides this with the reason it
                // actually observed.
                None => QualityAnalysisStatus::NotRequested,
            },
            quality,
            semantic_hint_bindings: Vec::new(),
            metric_semantics: Some(MetricSemantics::current()),
            struct_parent_null_columns: BTreeSet::new(),
            // Only the assembler knows the options a report was profiled
            // with; it records them through `with_analysis_settings`.
            analysis_settings: None,
            composite_keys: None,
            groups: None,
            generator: Some(ReportGenerator::current()),
            row_fingerprint: None,
            source_identity: None,
            date_lag_days,
            // The assembler replaces it with the run's reference date.
            content_seen: Some(ContentSeen::on(now.date_naive())),
        }
    }

    /// Return a copy of this report prepared for promotion as the next baseline
    /// after passing against `baseline` (#1533, #1546).
    ///
    /// While the content is the same as `baseline`'s, [`Self::content_seen`]
    /// keeps the day it was first seen. Content that changed, or that cannot be
    /// compared, starts from this report's day.
    ///
    /// For each date column with a recorded lag on both sides and comparable
    /// date parsing, when this report's newest date (`max_datetime`) did not
    /// advance past `baseline`'s, the promoted report carries the smaller of
    /// `baseline`'s carried lag and this report's lag in [`Self::date_lag_days`].
    /// When `max_datetime` moved later than `baseline`'s, the column refreshes
    /// to this report's own lag.
    pub fn for_promotion(&self, baseline: &crate::ReportSide) -> Self {
        let mut promoted = self.clone();
        self.carry_content_seen(baseline, &mut promoted);
        let current_side = crate::ReportSide::from_report(self);
        let Some(lags) = promoted.date_lag_days.as_mut() else {
            return promoted;
        };
        let baseline_columns: std::collections::HashMap<&str, &crate::report_delta::ColumnSide> =
            baseline
                .columns()
                .iter()
                .map(|column| (column.name.as_str(), column))
                .collect();
        let current_date_forms = self.metric_semantics.as_ref().and_then(|s| s.date_forms);
        let baseline_date_forms = baseline.date_forms();
        let current_null_tokens = self
            .metric_semantics
            .as_ref()
            .and_then(|s| s.null_tokens.as_ref());
        let baseline_null_tokens = baseline.null_tokens();

        let mut seen = std::collections::HashSet::new();
        for column in &self.column_profiles {
            if !seen.insert(column.name.as_str()) {
                continue;
            }
            let Some(current_lag) = lags.get_mut(&column.name) else {
                continue;
            };
            let crate::quality_gate::NewestDate::Date {
                date: current_max, ..
            } = crate::quality_gate::newest_date(column)
            else {
                continue;
            };
            // Pair the column as the gate does (#1631): exact name first,
            // else the single baseline column it matches after trimming.
            let (base_col, base_name) = match crate::quality_gate::find_baseline_column(
                baseline,
                &baseline_columns,
                &current_side,
                &column.name,
            ) {
                crate::quality_gate::BaselineColumnMatch::Exact(base_col) => {
                    (base_col, column.name.as_str())
                }
                crate::quality_gate::BaselineColumnMatch::Trimmed { column, name } => {
                    (column, name)
                }
                _ => continue,
            };
            let Some(base_stats) = base_col.date_stats.as_ref() else {
                continue;
            };
            let (Some(base_max), Some(base_lag)) =
                (base_stats.max_datetime, base_stats.carried_lag_days)
            else {
                continue;
            };
            let tokens_equal = match (baseline_null_tokens, current_null_tokens) {
                (Some(left), Some(right)) => {
                    left.rule_for_column(base_name) == right.rule_for_column(&column.name)
                }
                _ => false,
            };
            if !tokens_equal {
                continue;
            }
            let both_native_date = base_col
                .native_type
                .as_ref()
                .is_some_and(dataprof_core::NativeType::declares_date)
                && column
                    .native_type
                    .as_ref()
                    .is_some_and(dataprof_core::NativeType::declares_date);
            if !both_native_date
                && (baseline_date_forms.is_none() || baseline_date_forms != current_date_forms)
            {
                continue;
            }
            if current_max <= base_max {
                *current_lag = (*current_lag).min(base_lag);
            }
        }
        promoted
    }

    fn carry_content_seen(&self, baseline: &crate::ReportSide, promoted: &mut Self) {
        let Some(seen) = promoted.content_seen.as_mut() else {
            return;
        };
        let current = crate::ReportSide::from_report(self);
        let delta = crate::ReportDelta::between_sides(baseline, &current);
        let sides = crate::Sides {
            a: baseline,
            b: &current,
        };
        if content_change(&delta, &sides) == ContentChange::Unchanged
            && let Some(first) = unchanged_since(&sides)
        {
            *seen = seen.carried_from(first);
        }
    }

    /// Record the analysis settings the report was profiled with.
    pub(crate) fn with_analysis_settings(mut self, settings: Option<AnalysisSettings>) -> Self {
        self.analysis_settings = settings;
        self
    }

    /// Record what happened to the quality computation.
    ///
    /// Deliberately not public. `quality_status` and `quality` are two halves
    /// of one fact, and [`check_quality_pairing`](Self::check_quality_pairing)
    /// refuses to decode a document that pairs them wrongly — so a public
    /// setter would let a caller build a report that serializes and then
    /// cannot be read back by this same crate. Every path assigns the status
    /// through [`ReportAssembler`](crate::ReportAssembler), which derives it
    /// from the computation that produced the assessment.
    pub(crate) fn with_quality_status(mut self, status: QualityAnalysisStatus) -> Self {
        self.quality_status = status;
        self
    }

    /// Attach per-column semantic-hint binding evidence.
    pub fn with_semantic_hint_bindings(mut self, bindings: Vec<SemanticHintBinding>) -> Self {
        self.semantic_hint_bindings = bindings;
        self
    }

    /// Override the auto-generated ID (useful for deterministic caching/testing)
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Override the auto-generated timestamp
    pub fn with_timestamp(mut self, timestamp: impl Into<String>) -> Self {
        self.timestamp = timestamp.into();
        self
    }

    /// Calculate the overall quality score (weighted across the assessed
    /// dimensions). Returns `None` if quality metrics were not computed, or
    /// if no dimension had anything to assess (e.g. an empty dataset) —
    /// absence of evidence is neither a perfect score nor a zero.
    pub fn quality_score(&self) -> Option<f64> {
        self.quality.as_ref().and_then(|q| q.score())
    }

    /// Get the data source identifier (for backwards compatibility)
    pub fn source_identifier(&self) -> String {
        self.data_source.identifier()
    }

    /// Reject a document whose `quality_status` contradicts its `quality`.
    ///
    /// `Computed` and an assessment imply each other: no writer can produce one
    /// without the other, because [`ReportAssembler`](crate::ReportAssembler)
    /// derives the status from the computation that produced the assessment. A
    /// document that pairs them any other way is internally inconsistent, and
    /// loading it would hand a consumer a report that states a verdict its own
    /// contents contradict — a gate could act on an assessment the report says
    /// failed. Failing the decode is the answer the rest of this crate gives to
    /// a malformed document, rather than repairing it into something plausible.
    fn check_quality_pairing(self) -> Result<Self, String> {
        let assessed = self.quality.is_some();
        let claims_computed = matches!(self.quality_status, QualityAnalysisStatus::Computed);
        if claims_computed == assessed {
            return Ok(self);
        }
        Err(if assessed {
            format!(
                "report carries a quality assessment but reports quality_status \
                 {:?}; only `computed` may accompany an assessment",
                self.quality_status
            )
        } else {
            "report reports quality_status `computed` but carries no quality assessment".to_string()
        })
    }
}

/// Mirror of [`ProfileReport`] carrying the field-level deserialization
/// rules (legacy aliases, quality compat). Kept private: the public entry
/// point is the manual [`serde::Deserialize`] impl below, which gates on
/// `schema_version` before any of these fields decode.
#[derive(serde::Deserialize)]
struct ProfileReportFields {
    #[serde(default)]
    schema_version: u32,
    id: String,
    timestamp: String,
    data_source: DataSource,
    column_profiles: Vec<ColumnProfile>,
    #[serde(alias = "scan_info")]
    execution: ExecutionMetadata,
    #[serde(
        alias = "data_quality_metrics",
        default,
        deserialize_with = "deserialize_quality_compat"
    )]
    quality: Option<QualityAssessment>,
    #[serde(default)]
    quality_status: Option<QualityAnalysisStatus>,
    #[serde(default)]
    semantic_hint_bindings: Vec<SemanticHintBinding>,
    #[serde(default)]
    metric_semantics: Option<MetricSemantics>,
    #[serde(default)]
    struct_parent_null_columns: BTreeSet<String>,
    #[serde(default)]
    analysis_settings: Option<AnalysisSettings>,
    #[serde(default)]
    composite_keys: Option<Vec<crate::CompositeKeySummary>>,
    #[serde(default)]
    groups: Option<ProfileGroups>,
    #[serde(default)]
    generator: Option<ReportGenerator>,
    #[serde(default)]
    source_identity: Option<SourceIdentity>,
    #[serde(
        default,
        deserialize_with = "dataprof_core::serde_helpers::deserialize_column_fingerprint"
    )]
    row_fingerprint: Option<String>,
    #[serde(default)]
    date_lag_days: Option<BTreeMap<String, i64>>,
    #[serde(default)]
    content_seen: Option<ContentSeen>,
}

impl From<ProfileReportFields> for ProfileReport {
    fn from(fields: ProfileReportFields) -> Self {
        Self {
            schema_version: fields.schema_version,
            id: fields.id,
            timestamp: fields.timestamp,
            data_source: fields.data_source,
            column_profiles: fields.column_profiles,
            execution: fields.execution,
            // A document written before the field: a stored assessment proves
            // the computation ran, and nothing else about it is knowable.
            quality_status: fields.quality_status.unwrap_or({
                if fields.quality.is_some() {
                    QualityAnalysisStatus::Computed
                } else {
                    QualityAnalysisStatus::Unrecorded
                }
            }),
            quality: fields.quality,
            semantic_hint_bindings: fields.semantic_hint_bindings,
            metric_semantics: fields.metric_semantics,
            struct_parent_null_columns: fields.struct_parent_null_columns,
            analysis_settings: fields.analysis_settings,
            composite_keys: fields.composite_keys,
            groups: fields.groups,
            generator: fields.generator,
            row_fingerprint: fields.row_fingerprint,
            source_identity: fields.source_identity,
            date_lag_days: fields.date_lag_days,
            content_seen: fields.content_seen,
        }
    }
}

/// Manual deserialization so the `schema_version` gate runs before any other
/// field decodes. A derived deserializer visits fields in document order, so
/// an unsupported future document that also changed structure could fail with
/// a confusing structural error instead of the actionable version error; by
/// buffering the document first, the version check always wins.
impl<'de> serde::Deserialize<'de> for ProfileReport {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use crate::flat_summary::{RawValue, deserialize_object_only};
        use serde::de::Error;

        let value = RawValue::deserialize(deserializer)?;
        match value.get("schema_version") {
            // Absent field: legacy pre-0.10 document, defaults to version 0.
            None => {}
            Some(v) if v.as_u64().is_some() => {
                let version = v.as_u64().unwrap_or_default();
                if version > u64::from(REPORT_SCHEMA_VERSION) {
                    return Err(D::Error::custom(format!(
                        "report schema version {version} is newer than the latest supported \
                         version {REPORT_SCHEMA_VERSION}; upgrade dataprof to read this report"
                    )));
                }
            }
            // An explicit null or non-integer is malformed, not legacy.
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "report schema_version must be a non-negative integer, got {other}"
                )));
            }
        }
        // `quality_status` deserializes through `Option`, which cannot tell an
        // absent field from an explicit null. Only the absent one is legacy;
        // a null is a malformed current document, and the fallback would
        // silently repair it into a plausible reason it never recorded.
        if value.get("quality_status").is_some_and(RawValue::is_null) {
            return Err(D::Error::custom(
                "report quality_status must be an object; an explicit null is malformed, \
                 not a document written before the field existed",
            ));
        }
        // Same rule: absent is "not recorded", which reads back as unknown;
        // a null would be a current writer's malformed output.
        for key in [
            "metric_semantics",
            "analysis_settings",
            "composite_keys",
            "groups",
            "generator",
            "source_identity",
            "date_lag_days",
            "content_seen",
        ] {
            if value.get(key).is_some_and(RawValue::is_null) {
                return Err(D::Error::custom(format!(
                    "report {key} must be an object; an explicit null is malformed, \
                     not a document written before the field existed"
                )));
            }
        }
        let report = deserialize_object_only::<ProfileReportFields>(&value)
            .map(ProfileReport::from)
            .map_err(D::Error::custom)?;
        report.check_quality_pairing().map_err(D::Error::custom)
    }
}

/// Custom deserializer that handles both legacy `DataQualityMetrics` (flat)
/// and new `QualityAssessment` (wrapped with confidence) JSON formats.
fn deserialize_quality_compat<'de, D>(
    deserializer: D,
) -> Result<Option<QualityAssessment>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use crate::flat_summary::{RawKey, RawValue, deserialize_object_only};
    use serde::Deserialize;

    let value: Option<RawValue> = Option::deserialize(deserializer)?;
    match value {
        None => Ok(None),
        Some(mut v) => {
            // Either wrapper key marks the canonical shape. Read as flat
            // metrics, a canonical object matches no field and decodes as an
            // empty assessment, dropping every metric without an error.
            if v.get("metrics").is_some() || v.get("confidence").is_some() {
                if let RawValue::Object(entries) = &mut v
                    && !entries
                        .iter()
                        .any(|(k, _)| matches!(k, RawKey::Text(s) if s == "confidence"))
                {
                    entries.push((
                        RawKey::Text("confidence".to_string()),
                        RawValue::Str("Unrecorded".to_string()),
                    ));
                }
                let assessment: QualityAssessment =
                    deserialize_object_only(&v).map_err(serde::de::Error::custom)?;
                Ok(Some(assessment))
            } else {
                let metrics: QualityMetrics =
                    deserialize_object_only(&v).map_err(serde::de::Error::custom)?;
                // A flat legacy quality object says nothing about how its
                // numbers were obtained. Recording `Exact` here would invent
                // that, and a gate asked about the whole source would then
                // rest a verdict on numbers that may have come from a sample.
                Ok(Some(QualityAssessment::new(
                    metrics,
                    MetricConfidence::Unrecorded,
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof_core::FileFormat;
    use dataprof_metrics::MetricConfidence;
    use serde_json::json;

    fn report_without_quality() -> ProfileReport {
        ProfileReport::new(
            DataSource::File {
                path: "test.csv".to_string(),
                format: FileFormat::Csv,
                size_bytes: 1024,
                modified_at: None,
                parquet_metadata: None,
                csv_metadata: None,
            },
            vec![],
            ExecutionMetadata::new(100, 5, 50),
            None,
        )
    }

    /// The `state` strings are the wire vocabulary: consumers branch on them,
    /// the Python binding repeats them by hand, and the committed schema
    /// enumerates them. Pin them here so a variant rename has to be deliberate.
    #[test]
    fn every_status_has_a_stable_wire_name() {
        let cases = [
            (QualityAnalysisStatus::Computed, "computed"),
            (QualityAnalysisStatus::NotRequested, "not_requested"),
            (QualityAnalysisStatus::NoData, "no_data"),
            (
                QualityAnalysisStatus::WithheldByProjection,
                "withheld_by_projection",
            ),
            (
                QualityAnalysisStatus::Failed {
                    error: "boom".to_string(),
                },
                "failed",
            ),
            (QualityAnalysisStatus::Unrecorded, "unrecorded"),
        ];

        for (status, name) in cases {
            let value = serde_json::to_value(&status).unwrap();
            assert_eq!(value.get("state"), Some(&json!(name)), "{status:?}");
            let restored: QualityAnalysisStatus = serde_json::from_value(value).unwrap();
            assert_eq!(restored, status);
        }
    }

    /// A document may not claim one thing in `quality_status` and another in
    /// `quality`. Loading one would let a consumer act on an assessment the
    /// report says never completed.
    #[test]
    fn contradictory_status_and_assessment_fail_to_decode() {
        let with_assessment =
            report_without_quality().with_quality_status(QualityAnalysisStatus::Failed {
                error: "boom".to_string(),
            });
        let mut document = serde_json::to_value(&with_assessment).unwrap();
        document.as_object_mut().unwrap().insert(
            "quality".to_string(),
            serde_json::to_value(QualityAssessment::exact(QualityMetrics::empty())).unwrap(),
        );
        let error = serde_json::from_value::<ProfileReport>(document)
            .expect_err("an assessment under a `failed` status is not a readable report");
        assert!(
            error.to_string().contains("only `computed`"),
            "unhelpful error: {error}"
        );

        let mut document = serde_json::to_value(
            report_without_quality().with_quality_status(QualityAnalysisStatus::Computed),
        )
        .unwrap();
        document.as_object_mut().unwrap().remove("quality");
        let error = serde_json::from_value::<ProfileReport>(document)
            .expect_err("`computed` without an assessment is not a readable report");
        assert!(
            error.to_string().contains("carries no quality assessment"),
            "unhelpful error: {error}"
        );
    }

    /// An absent field is a document written before it existed. An explicit
    /// null is a malformed current one, and the legacy fallback would repair it
    /// into a reason the writer never recorded.
    #[test]
    fn an_explicit_null_status_is_malformed_not_legacy() {
        let mut document = serde_json::to_value(report_without_quality()).unwrap();
        document
            .as_object_mut()
            .unwrap()
            .insert("quality_status".to_string(), serde_json::Value::Null);

        let error = serde_json::from_value::<ProfileReport>(document)
            .expect_err("an explicit null is not a readable status");
        assert!(
            error.to_string().contains("explicit null is malformed"),
            "unhelpful error: {error}"
        );
    }

    fn summary_value(report: &ProfileReport) -> serde_json::Value {
        serde_json::from_str(&report.summary_json().unwrap()).unwrap()
    }

    /// A report built by this crate records how it measured, in both dialects.
    /// A document written before the field reads back as unknown, and saving
    /// it again must not stamp it with the reader's definitions.
    #[test]
    fn metric_semantics_are_recorded_and_absence_survives_a_roundtrip() {
        let report = report_without_quality();
        assert_eq!(report.metric_semantics, Some(MetricSemantics::current()));
        let mut document = serde_json::to_value(&report).unwrap();
        let recorded = json!({
            "text_length_unit": "unicode_scalar",
            "null_tokens": "common_markers",
            "struct_parent_nulls": "propagated",
            "pattern_match_count": "validated",
            "shape_moments": "adjusted_sample",
            "statistic_rounding": "four_decimals_twelve_significant",
            "range_rule_count": "violating_values",
            "key_uniqueness_units": "non_null_values",
            "distinct_ratio_units": "non_null_values",
            "outlier_units": "tested_values",
            "key_column_source": "declared",
            "accuracy_comparison": "exact_values",
            "json_number_reading": "literal_digits",
            "sampled_score_estimator": "population_weighted",
            "date_statistics": "every_value",
            "outlier_spread": "nonzero_iqr",
            "date_forms": "two_digit_years",
            "value_facts": "scan_tallies",
            "timeliness_staleness": "declared_only",
            "precision_scoring": "diagnostic_literal_scale",
            "accuracy_scoring": "rules_only",
            "completeness_scoring": "cell_share",
            "column_fingerprint": "xxh3_128_sum_v1",
            "row_fingerprint": "xxh3_128_row_sum_v1",
            "slash_date_consistency": "majority_order",
            "temporal_pair_order": "timestamp",
            "decimal_separator_values": "numbers",
            "declared_text_typing": "every_value_numeric",
        });
        assert_eq!(document["metric_semantics"], recorded);
        assert_eq!(summary_value(&report)["metric_semantics"], recorded);

        document.as_object_mut().unwrap().remove("metric_semantics");
        let legacy: ProfileReport = serde_json::from_value(document).unwrap();
        assert_eq!(legacy.metric_semantics, None);
        assert!(
            serde_json::to_value(&legacy)
                .unwrap()
                .get("metric_semantics")
                .is_none()
        );
        assert!(summary_value(&legacy).get("metric_semantics").is_none());
    }

    #[test]
    fn malformed_metric_semantics_fail_to_decode() {
        for value in [
            serde_json::Value::Null,
            json!("unicode_scalar"),
            json!({"text_length_unit": "utf8_byte"}),
            json!({"text_length_unit": null}),
            json!({"null_tokens": "empty_null_nan"}),
            json!({"null_tokens": null}),
            json!({"pattern_match_count": "regex"}),
            json!({"pattern_match_count": null}),
            json!({"shape_moments": "population"}),
            json!({"shape_moments": null}),
            json!({"range_rule_count": "rule_failures"}),
            json!({"range_rule_count": null}),
            json!({"key_uniqueness_units": "rows"}),
            json!({"key_uniqueness_units": null}),
            json!({"distinct_ratio_units": "rows"}),
            json!({"distinct_ratio_units": null}),
            json!({"outlier_units": "numeric_values"}),
            json!({"outlier_units": null}),
            json!({"key_column_source": "name_heuristic"}),
            json!({"key_column_source": null}),
            json!({"accuracy_comparison": "nearest_f64"}),
            json!({"accuracy_comparison": null}),
            json!({"json_number_reading": "nearest_f64"}),
            json!({"json_number_reading": null}),
            json!({"outlier_spread": "every_column"}),
            json!({"outlier_spread": null}),
            json!({"date_forms": "plain_spaced_datetimes"}),
            json!({"date_forms": null}),
        ] {
            let mut document = serde_json::to_value(report_without_quality()).unwrap();
            document["metric_semantics"] = value.clone();
            assert!(
                serde_json::from_value::<ProfileReport>(document).is_err(),
                "{value} decoded"
            );
        }
    }

    /// Later releases add definitions; an older reader keeps the ones it knows.
    #[test]
    fn unknown_metric_definitions_are_ignored() {
        let mut document = serde_json::to_value(report_without_quality()).unwrap();
        document["metric_semantics"]["grapheme_policy"] = json!("extended");
        let restored: ProfileReport = serde_json::from_value(document).unwrap();
        assert_eq!(restored.metric_semantics, Some(MetricSemantics::current()));
    }

    #[test]
    fn quality_status_survives_a_json_roundtrip() {
        let report = report_without_quality().with_quality_status(QualityAnalysisStatus::Failed {
            error: "Metrics calculation failed: no data columns found".to_string(),
        });

        let json = serde_json::to_string(&report).unwrap();
        let restored: ProfileReport = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.quality_status, report.quality_status);
        assert!(restored.quality.is_none());
    }

    /// The serialized document is the contract, so the two states have to be
    /// distinguishable there and not only in the Rust value.
    #[test]
    fn serialized_failure_and_skip_differ() {
        let failed = serde_json::to_value(report_without_quality().with_quality_status(
            QualityAnalysisStatus::Failed {
                error: "boom".to_string(),
            },
        ))
        .unwrap();
        let skipped = serde_json::to_value(
            report_without_quality().with_quality_status(QualityAnalysisStatus::NotRequested),
        )
        .unwrap();

        assert_eq!(
            failed.get("quality_status"),
            Some(&json!({"state": "failed", "error": "boom"}))
        );
        assert_eq!(
            skipped.get("quality_status"),
            Some(&json!({"state": "not_requested"}))
        );
        assert!(failed.get("quality").is_none());
        assert!(skipped.get("quality").is_none());
    }

    /// A document written before the field existed: an assessment proves the
    /// computation ran, and its absence proves nothing.
    #[test]
    fn documents_without_the_field_read_back_honestly() {
        let mut document = serde_json::to_value(report_without_quality()).unwrap();
        document.as_object_mut().unwrap().remove("quality_status");

        let restored: ProfileReport = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(restored.quality_status, QualityAnalysisStatus::Unrecorded);

        document.as_object_mut().unwrap().insert(
            "quality".to_string(),
            serde_json::to_value(QualityAssessment::exact(QualityMetrics::empty())).unwrap(),
        );
        let restored: ProfileReport = serde_json::from_value(document).unwrap();
        assert_eq!(restored.quality_status, QualityAnalysisStatus::Computed);
    }

    #[test]
    fn test_profile_report_json_roundtrip() {
        let report = ProfileReport::new(
            DataSource::File {
                path: "test.csv".to_string(),
                format: FileFormat::Csv,
                size_bytes: 1024,
                modified_at: None,
                parquet_metadata: None,
                csv_metadata: None,
            },
            vec![],
            ExecutionMetadata::new(100, 5, 50),
            Some(QualityAssessment::exact(QualityMetrics::empty())),
        );

        let json = serde_json::to_string(&report).unwrap();
        let deserialized: ProfileReport = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized.id, report.id);
        assert_eq!(deserialized.timestamp, report.timestamp);
        assert_eq!(deserialized.source_identifier(), "test.csv");
        assert_eq!(deserialized.execution.rows_processed, 100);
        assert!(deserialized.quality.is_some());
        assert_eq!(deserialized.schema_version, REPORT_SCHEMA_VERSION);
    }

    /// The weights determine the aggregate score, so a summary that drops
    /// custom ones reloads with a score its weights no longer produce.
    #[test]
    fn summary_names_its_score_weights_including_defaults() {
        let summary_quality = |weights| {
            let mut metrics = QualityMetrics::empty();
            metrics.score_weights = weights;
            let report = ProfileReport::new(
                DataSource::File {
                    path: "test.csv".to_string(),
                    format: FileFormat::Csv,
                    size_bytes: 1024,
                    modified_at: None,
                    parquet_metadata: None,
                    csv_metadata: None,
                },
                vec![],
                ExecutionMetadata::new(100, 5, 50),
                Some(QualityAssessment::exact(metrics)),
            );
            let summary: serde_json::Value =
                serde_json::from_str(&report.summary_json().unwrap()).unwrap();
            summary["quality"].clone()
        };

        let custom = QualityScoreWeights {
            completeness: 1.0,
            consistency: 0.0,
            uniqueness: 0.0,
            accuracy: 0.0,
            timeliness: 0.0,
            validity: 0.0,
            precision: 3.0,
        };
        assert_eq!(
            summary_quality(custom)["score_weights"],
            serde_json::to_value(custom).unwrap()
        );
        // Defaults too: a stored score has to name the weights behind it in
        // case a later release changes the defaults (#749).
        assert_eq!(
            summary_quality(QualityScoreWeights::default())["score_weights"],
            serde_json::to_value(QualityScoreWeights::default()).unwrap()
        );
    }

    #[test]
    fn test_serialized_report_carries_schema_version() {
        let report = ProfileReport::new(
            DataSource::File {
                path: "test.csv".to_string(),
                format: FileFormat::Csv,
                size_bytes: 1024,
                modified_at: None,
                parquet_metadata: None,
                csv_metadata: None,
            },
            vec![],
            ExecutionMetadata::new(100, 5, 50),
            None,
        );

        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(
            value.get("schema_version").and_then(|v| v.as_u64()),
            Some(u64::from(REPORT_SCHEMA_VERSION))
        );
    }

    #[test]
    fn test_profile_report_without_quality() {
        let report = ProfileReport::new(
            DataSource::File {
                path: "test.csv".to_string(),
                format: FileFormat::Csv,
                size_bytes: 1024,
                modified_at: None,
                parquet_metadata: None,
                csv_metadata: None,
            },
            vec![],
            ExecutionMetadata::new(100, 5, 50),
            None,
        );

        let json = serde_json::to_string(&report).unwrap();
        let deserialized: ProfileReport = serde_json::from_str(&json).unwrap();

        assert!(deserialized.quality.is_none());
        assert_eq!(deserialized.execution.rows_processed, 100);
    }

    #[test]
    fn test_profile_report_deserializes_legacy_quality_metrics() {
        let json = json!({
            "id": "legacy-report",
            "timestamp": "2026-05-22T10:00:00Z",
            "data_source": {
                "type": "file",
                "path": "test.csv",
                "format": "csv",
                "size_bytes": 42
            },
            "column_profiles": [],
            "scan_info": {
                "rows_processed": 10,
                "columns_detected": 2,
                "scan_time_ms": 5,
                "error_count": 0,
                "source_exhausted": true,
                "sampling_applied": false
            },
            "data_quality_metrics": {
                "completeness": {
                    "missing_values_ratio": 0.0,
                    "complete_records_ratio": 100.0,
                    "null_columns": []
                }
            }
        });

        let report: ProfileReport = serde_json::from_value(json).unwrap();

        assert_eq!(report.id, "legacy-report");
        // A document without a schema_version field is a legacy pre-0.10
        // report; it must load and be identifiable as such.
        assert_eq!(report.schema_version, 0);
        assert_eq!(report.execution.rows_processed, 10);
        // Legacy metrics predate the assessability denominators: the facts
        // stay readable, but no score is fabricated from them.
        assert!(report.quality_score().is_none());
        let quality = report
            .quality
            .expect("expected legacy quality to deserialize");
        // Nothing was assessable, so the assessment says so rather than
        // claiming exactness about a score it never produced (#571).
        assert!(matches!(quality.confidence, MetricConfidence::NotAssessed));
        let completeness = quality
            .metrics
            .completeness
            .as_ref()
            .expect("legacy completeness facts should deserialize");
        assert!((completeness.complete_records_ratio - 100.0).abs() < 0.01);
        assert!(quality.metrics.assessed_dimensions().is_empty());
    }

    /// A canonical quality object that lost its `confidence` still holds its
    /// metrics. The flat legacy reader dropped every one of them without an
    /// error; they are kept, and the missing provenance stays unknown.
    #[test]
    fn a_canonical_quality_without_confidence_keeps_its_metrics() {
        let mut document = current_document();
        document["quality"] = json!({
            "metrics": {
                "completeness": {
                    "missing_values_ratio": 0.0,
                    "complete_records_ratio": 100.0,
                    "null_columns": []
                }
            }
        });

        let report: ProfileReport = serde_json::from_value(document).unwrap();

        let quality = report.quality.expect("the assessment survives");
        let completeness = quality
            .metrics
            .completeness
            .as_ref()
            .expect("the metrics survive");
        assert!((completeness.complete_records_ratio - 100.0).abs() < 0.01);
        assert!(!matches!(quality.confidence, MetricConfidence::Exact));
    }

    /// A `confidence` with no `metrics` is a malformed canonical object, not
    /// an empty legacy one.
    #[test]
    fn a_canonical_quality_without_metrics_is_malformed() {
        let mut document = current_document();
        document["quality"] = json!({ "confidence": "Exact" });

        assert!(serde_json::from_value::<ProfileReport>(document).is_err());
    }

    fn current_document() -> serde_json::Value {
        json!({
            "schema_version": REPORT_SCHEMA_VERSION,
            "id": "current-report",
            "timestamp": "2026-07-16T10:00:00Z",
            "data_source": {
                "type": "file",
                "path": "test.csv",
                "format": "csv",
                "size_bytes": 42
            },
            "column_profiles": [],
            "execution": {
                "rows_processed": 10,
                "columns_detected": 2,
                "scan_time_ms": 5,
                "error_count": 0,
                "source_exhausted": true,
                "sampling_applied": false
            }
        })
    }

    #[test]
    fn test_additive_fields_from_newer_writer_are_ignored() {
        // A newer dataprof may add fields within the same schema version;
        // a compatible reader must not break on them.
        let mut json = current_document();
        json["a_future_additive_field"] = json!({"anything": true});
        json["column_profiles"] = json!([]);

        let report: ProfileReport = serde_json::from_value(json).unwrap();
        assert_eq!(report.schema_version, REPORT_SCHEMA_VERSION);
        assert_eq!(report.id, "current-report");
    }

    #[test]
    fn test_unsupported_future_schema_version_fails_explicitly() {
        let mut json = current_document();
        json["schema_version"] = json!(REPORT_SCHEMA_VERSION + 1);

        let err = serde_json::from_value::<ProfileReport>(json).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("schema version") && msg.contains("upgrade dataprof"),
            "expected an actionable schema-version error, got: {msg}"
        );
    }

    #[test]
    fn test_version_error_wins_over_structural_errors() {
        // A future document that also broke structure, with schema_version
        // appearing after the broken field, must still fail with the version
        // error — not a confusing type error from the field encountered first.
        let json_text = format!(
            r#"{{"column_profiles": "not-an-array", "schema_version": {}}}"#,
            REPORT_SCHEMA_VERSION + 1
        );
        let err = serde_json::from_str::<ProfileReport>(&json_text).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("upgrade dataprof"),
            "expected the schema-version error to win, got: {msg}"
        );
    }

    #[test]
    fn test_null_schema_version_is_malformed_not_legacy() {
        let mut json = current_document();
        json["schema_version"] = json!(null);

        let err = serde_json::from_value::<ProfileReport>(json).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("schema_version must be a non-negative integer"),
            "expected explicit rejection of null schema_version, got: {msg}"
        );
    }

    #[test]
    fn test_non_integer_schema_version_is_rejected() {
        for bad in [json!("1"), json!(1.5), json!(-1), json!(true)] {
            let mut json = current_document();
            json["schema_version"] = bad.clone();
            let err = serde_json::from_value::<ProfileReport>(json).unwrap_err();
            assert!(
                err.to_string().contains("non-negative integer"),
                "expected rejection of {bad}, got: {err}"
            );
        }
    }
}
