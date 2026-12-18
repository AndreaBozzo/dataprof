/// ISO 25012 quality dimensions that can be selectively requested.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum QualityDimension {
    Completeness,
    Consistency,
    Uniqueness,
    Accuracy,
    Timeliness,
    Validity,
    Precision,
}

impl QualityDimension {
    /// All currently implemented dimensions.
    pub fn all() -> Vec<Self> {
        vec![
            Self::Completeness,
            Self::Consistency,
            Self::Uniqueness,
            Self::Accuracy,
            Self::Timeliness,
            Self::Validity,
            Self::Precision,
        ]
    }
}

impl std::str::FromStr for QualityDimension {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "completeness" => Ok(Self::Completeness),
            "consistency" => Ok(Self::Consistency),
            "uniqueness" => Ok(Self::Uniqueness),
            "accuracy" => Ok(Self::Accuracy),
            "timeliness" => Ok(Self::Timeliness),
            "validity" => Ok(Self::Validity),
            "precision" => Ok(Self::Precision),
            _ => Err(format!("Unknown quality dimension: {s}")),
        }
    }
}

impl std::fmt::Display for QualityDimension {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Completeness => write!(f, "completeness"),
            Self::Consistency => write!(f, "consistency"),
            Self::Uniqueness => write!(f, "uniqueness"),
            Self::Accuracy => write!(f, "accuracy"),
            Self::Timeliness => write!(f, "timeliness"),
            Self::Validity => write!(f, "validity"),
            Self::Precision => write!(f, "precision"),
        }
    }
}

/// What the range and sign rules of the accuracy score count, as recorded in
/// a report's metric semantics.
///
/// Only the current definition has a value. Through 0.12 every rule failure
/// counted, a value breaking two rules twice, and the failures were divided
/// by the numeric values of every column, so clean columns diluted a broken
/// one; those releases recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RangeRuleCount {
    /// Values breaking at least one rule, each counted once, over the values
    /// of the columns a rule applies to.
    ViolatingValues,
}

/// What `key_uniqueness` divides the key column's distinct values by, as
/// recorded in a report's metric semantics.
///
/// Only the current definition has a value. Through 0.12 it divided by every
/// row, nulls included, so a nullable key lost uniqueness for each null the
/// completeness score already counted; those releases recorded no
/// definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum KeyUniquenessUnits {
    /// The key column's non-null values.
    NonNullValues,
}

/// What `uniqueness_ratio` and `high_cardinality_warning` divide a column's
/// distinct count by, as recorded in a report's metric semantics.
///
/// Only the current definition has a value. Through 0.14 both divided by every
/// row, nulls included, so a nullable column whose values were all distinct
/// read below 1.0 and stopped raising the high-cardinality warning; those
/// releases recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DistinctRatioUnits {
    /// The column's non-null values.
    NonNullValues,
}

/// What `outlier_ratio` is measured over, as recorded in a report's metric
/// semantics.
///
/// Only the current definition has a value. Through 0.12 a source in which no
/// column reached `outlier_min_samples` reported `outlier_ratio` 0, and its
/// numeric values alone made the accuracy dimension assessed; those releases
/// recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum OutlierUnits {
    /// The values of the columns that reached `outlier_min_samples`. With
    /// none, the component is absent rather than 0.
    TestedValues,
}

/// Which column `key_uniqueness` may measure, as recorded in a report's
/// metric semantics.
///
/// Only the current definition has a value. Through 0.12, with no column
/// declared, the first column whose name had an `id`, `key` or `pk` word was
/// the key, so a foreign key listed first was scored as the table key and
/// column order moved the score; those releases recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum KeyColumnSource {
    /// The first `identifier_columns` entry the source has. With none
    /// declared there is no key component.
    Declared,
}

/// How the accuracy score compares a value with its outlier fences and its
/// range and sign bounds, as recorded in a report's metric semantics.
///
/// Only the current definition has a value. Through 0.13 both comparisons
/// went through the value's nearest `f64`, so a 64-bit integer past 2^53, a
/// decimal held exactly, or a literal one digit past a bound could land on
/// the other side of a fence or bound; those releases recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AccuracyComparison {
    /// Each value as written: exact Tukey fences, and bounds compared by the
    /// value's digits where its nearest `f64` equals the bound. A literal
    /// that overflows `f64` is a numeric value past every bound.
    ExactValues,
}

/// How a JSON number whose value its nearest `f64` does not hold is read, as
/// recorded in a report's metric semantics.
///
/// Only the current definition has a value. Through 0.13 such a number, like
/// `1000000000000000.01` or `1e-400`, was read as its nearest `f64`, so
/// distinct literals could count as one value and lose their decimal places;
/// those releases recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum JsonNumberReading {
    /// Its literal digits, as a CSV cell with the same text is read. Covers a
    /// field of a JSON or JSONL record on every route and a database JSON
    /// cell; a number nested in an array or object keeps its `f64`.
    LiteralDigits,
}

/// How a quality score computed over a retained sample estimates the score
/// over every scanned value, as recorded in a report's metric semantics.
///
/// Only the current definition has a value. Through 0.13 a sampled score
/// pooled every column's reservoir, so a column weighed as many values as its
/// reservoir kept, at most 10,000, and the score could fall outside its own
/// `score_bounds`; those releases recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SampledScoreEstimator {
    /// Each column's sampled failure and checked counts are scaled to its
    /// non-null values in the source before the shares are formed (#1293).
    /// A source whose samples hold every value scores as before.
    PopulationWeighted,
}

/// Which values a date column's statistics are computed over, as recorded
/// in a report's metric semantics.
///
/// Only the current definition has a value. Through 0.13 the engines that
/// retain a bounded sample of each column computed `min_datetime`,
/// `max_datetime`, `duration_days`, the year, month, weekday and hour
/// distributions and `slash_date_order` from that sample, so on a source
/// larger than the sample they described the sample; those releases recorded
/// no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DateStatistics {
    /// Every non-null value the scan read, on every engine (#1297). The
    /// `largest_gap` added in 0.14 (#1300) is computed over them too.
    EveryValue,
}

/// Which columns the outlier test behind `outlier_ratio` runs on, as
/// recorded in a report's metric semantics.
///
/// Only the current definition has a value. Through 0.13 a column whose first
/// and third quartiles were one value was tested too: its IQR was 0, so
/// every value off that quartile was an outlier, and a column of 75% zeros
/// and 25% fives reported a quarter of its values as outliers. Those releases
/// recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum OutlierSpread {
    /// Columns whose first and third quartiles differ (#1304). A column whose
    /// quartiles coincide is not tested, as one below `outlier_min_samples`
    /// is not, and adds nothing to `outlier_values_checked`.
    NonzeroIqr,
}

/// Which text forms read as dates, as recorded in a report's metric
/// semantics. Type inference, the consistency check and the timeliness
/// counts read them.
///
/// Through 0.13, and on 0.14 release candidates before #1340, the ISO
/// datetime with a space for the `T` was a date only in its plain
/// whole-second form: with a fraction or an offset
/// (`2026-06-01 12:00:00+00:00`, what Python's `str()` writes for an aware
/// datetime) it was text. Those reports recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DateForms {
    /// The spaced ISO datetime reads as a date with a fraction and an offset,
    /// as the `T` form does (#1335). Written by 0.14.
    SpacedIsoDatetimes,
    /// Every date form also reads as a date with a time of day after a space,
    /// with or without seconds (`15.01.2024 10:30`, `2024/01/15 10:30:00`),
    /// and the ISO forms also without seconds and with an hour-only or basic
    /// offset (`2024-01-15T10:30`, `2024-01-15 10:30:00+00`) (#815).
    MinuteDatetimes,
    /// As `minute_datetimes`, and the day and month of every date without a
    /// time may have one digit (`1/2/2024`, `2024-1-5`, `5.1.2024`), as may
    /// the day, month and hour of a dashed, dotted or slash datetime
    /// (`1/5/2024 8:30`). The ISO datetime keeps two digits (#815).
    SingleDigitDates,
    /// Also reads month-name dates in English, Italian, German and French.
    MonthNameDates,
    /// Also reads a four-digit year and a numeric or named month as the first day of that month.
    YearMonthDates,
    /// Also reads two-digit years in the range 1969 through 2068.
    TwoDigitYears,
}

/// Which values are counted by column type inference and quality checks,
/// and which dimensions carry `score_bounds` intervals.
///
/// Through 0.14, engines with bounded samples used those samples for type
/// inference, lexical forms, consistency, precision, accuracy rules and
/// timeliness. Reports from those releases omit this definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ValueFacts {
    /// Counts every non-null value read for type inference, lexical forms,
    /// consistency, precision, accuracy range/sign rules, value-driven hint
    /// bindings, validity and timeliness. Validity ranks built-in patterns
    /// over every value read when the pattern pack is enabled. Digit codes
    /// require at least 1% zero-padded numbers. Timeliness uses the date statistics reader and row-aligned
    /// start/end pairs, with a sample fallback at the wide-table pair cap.
    /// Intervals cover sampled dimensions and provenance lists cover assessed
    /// components, including accuracy when sampled fences leave it unassessed.
    ScanTallies,
}

/// Which columns timeliness checks for stale dates, and where unparseable
/// dates in inferred date columns are scored, as recorded in a report's metric
/// semantics.
///
/// Through 0.14, timeliness checked every inferred date column for staleness
/// (so historical columns such as `hire_date` scored 0) and scored unparseable
/// dates on inferred date columns under timeliness rather than consistency.
/// Reports from those releases omit this definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum TimelinessStaleness {
    /// Staleness (`stale_dates`) counts only on declared `temporal_columns`.
    /// Future dates and start/end ordering stay on inferred and declared
    /// temporal columns; unparseable dates (`invalid_dates`) on inferred
    /// `Date` columns are scored under consistency.
    DeclaredOnly,
}

/// How the precision dimension measures decimal scale and whether it enters
/// the overall score, as recorded in a report's metric semantics.
///
/// Through 0.14, precision stripped trailing fractional zeros (so 2-decimal
/// currency values such as `12.50` read as scale 1) and deducted off-scale
/// values from the precision dimension and overall scores. Reports from those
/// releases omit this definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum PrecisionScoring {
    /// Decimal scale keeps literal fractional digits (trailing zeros
    /// preserved, so `12.50` has scale 2), and `decimal_scale` is reported as
    /// a diagnostic (`scored: false`), excluded from `dimension_scores` and
    /// `overall_score`.
    DiagnosticLiteralScale,
}

/// Which components participate in the accuracy dimension score.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AccuracyScoring {
    /// Outliers (`outliers`) are reported as unscored diagnostics
    /// (`scored: false`); the accuracy score is computed from `range_rule` and
    /// `sign_rule` contributions only.
    RulesOnly,
}

/// Which components participate in the completeness dimension score.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum CompletenessScoring {
    /// Completeness is scored from cell share (`null_cells`) only;
    /// `incomplete_rows` (`complete_records_ratio`) stays reported as an
    /// unscored diagnostic (`scored: false`).
    CellShare,
}

/// How consistency scores a column whose slash dates force opposite day/month
/// orders (`slash_date_order: "mixed"`), as recorded in a report's metric
/// semantics.
///
/// Through 0.14, forced slash dates in opposite orders both parsed through the
/// per-value fallback and were not counted by `mixed_date_formats`, so a mixed
/// slash-date column scored full consistency. Reports from earlier releases
/// omit this definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SlashDateConsistency {
    /// Forced slash dates contradicting the column's majority forced order
    /// (ties broken in favor of day-first, so month-first values fail) fail in
    /// `mixed_date_formats`. Ambiguous values fit either order and never fail
    /// (#1451).
    MajorityOrder,
}

/// Which values consistency checks for mixed decimal separators, as recorded
/// in a report's metric semantics.
///
/// Through 0.15 every value was checked, so a sentence holding both `.` and
/// `,` failed. Reports from earlier releases omit this definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DecimalSeparatorValues {
    /// Numbers only, those written with a decimal comma or digit-group
    /// separators included (#1552).
    Numbers,
}

/// When a column its source declares as text is typed numeric, as recorded in
/// a report's metric semantics.
///
/// Through 0.15 more than 80% numbers were enough, as for a source that
/// declares no types, and the other values were counted invalid. Reports from
/// earlier releases omit this definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DeclaredTextTyping {
    /// Only when every non-null value is a number (#1551).
    EveryValueNumeric,
}

/// What timeliness compares in a start/end pair, as recorded in a report's
/// metric semantics.
///
/// Through 0.14 pairs were compared by calendar day, so an end before its start
/// on the same day was not counted. Reports from earlier releases omit this
/// definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum TemporalPairOrder {
    /// The full timestamps when both values have a time, and both or neither
    /// have an offset. The calendar days otherwise (#1471).
    Timestamp,
}

/// High-level categories of analysis that can be selectively enabled.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum MetricPack {
    /// Column names, data types, null counts — always included.
    Schema,
    /// Numeric stats (min/max/mean/median/std_dev/quartiles), text lengths.
    Statistics,
    /// Regex pattern detection (email, phone, UUID, etc.).
    Patterns,
    /// ISO 25012 quality dimensions (completeness, consistency, etc.).
    Quality,
}

impl MetricPack {
    /// All available metric packs.
    pub fn all() -> Vec<Self> {
        vec![
            Self::Schema,
            Self::Statistics,
            Self::Patterns,
            Self::Quality,
        ]
    }

    /// Whether statistics should be computed given the selected packs.
    pub fn include_statistics(packs: Option<&[Self]>) -> bool {
        match packs {
            None => true,
            Some(p) => p.contains(&Self::Statistics),
        }
    }

    /// Whether pattern detection should run given the selected packs.
    pub fn include_patterns(packs: Option<&[Self]>) -> bool {
        match packs {
            None => true,
            Some(p) => p.contains(&Self::Patterns),
        }
    }

    /// Whether quality metrics should be computed given the selected packs.
    pub fn include_quality(packs: Option<&[Self]>) -> bool {
        match packs {
            None => true,
            Some(p) => p.contains(&Self::Quality),
        }
    }

    /// Resolve the packs to compute, folding in an explicit quality-dimension
    /// selection.
    ///
    /// Requesting an empty set of dimensions (`Some(&[])`) says "assess no
    /// dimension", which is the same statement as not selecting the quality
    /// pack: nothing is analyzed, so the report carries no quality. Without
    /// this, an empty selection produces a quality object whose dimensions are
    /// all absent — an artifact that reads like a measured result.
    ///
    /// This is deliberately about what was *requested*. A caller that asks for
    /// dimensions and gets none back (an empty dataset, no date column) was
    /// still analyzed, and keeps a quality object reporting exactly that.
    pub fn resolve_with_dimensions(
        packs: Option<&[Self]>,
        dimensions: Option<&[QualityDimension]>,
    ) -> Option<Vec<Self>> {
        if !dimensions.is_some_and(<[QualityDimension]>::is_empty) {
            return packs.map(<[Self]>::to_vec);
        }
        // `None` packs means "all packs"; make that explicit before removing
        // Quality, so the result still selects everything else.
        let selected = packs.map_or_else(Self::all, <[Self]>::to_vec);
        Some(
            selected
                .into_iter()
                .filter(|pack| *pack != Self::Quality)
                .collect(),
        )
    }
}

impl std::str::FromStr for MetricPack {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "schema" => Ok(Self::Schema),
            "statistics" => Ok(Self::Statistics),
            "patterns" => Ok(Self::Patterns),
            "quality" => Ok(Self::Quality),
            _ => Err(format!(
                "Unknown metric pack: {s}. Valid packs: schema, statistics, patterns, quality"
            )),
        }
    }
}

impl std::fmt::Display for MetricPack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Schema => write!(f, "schema"),
            Self::Statistics => write!(f, "statistics"),
            Self::Patterns => write!(f, "patterns"),
            Self::Quality => write!(f, "quality"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metric_pack_include_helpers_none_means_all() {
        assert!(MetricPack::include_statistics(None));
        assert!(MetricPack::include_patterns(None));
        assert!(MetricPack::include_quality(None));
    }

    #[test]
    fn test_resolve_with_dimensions_empty_selection_drops_quality() {
        // Requesting no dimension is the same statement as not asking for
        // quality at all, so the pack must fall out and the report carry no
        // quality object.
        let resolved = MetricPack::resolve_with_dimensions(None, Some(&[])).unwrap();
        assert!(!resolved.contains(&MetricPack::Quality));
        assert!(!MetricPack::include_quality(Some(&resolved)));
        // The other packs survive: only quality was deselected.
        assert!(resolved.contains(&MetricPack::Schema));
        assert!(resolved.contains(&MetricPack::Statistics));
        assert!(resolved.contains(&MetricPack::Patterns));
    }

    #[test]
    fn test_resolve_with_dimensions_empty_selection_keeps_explicit_packs() {
        let packs = vec![MetricPack::Schema, MetricPack::Quality];
        let resolved = MetricPack::resolve_with_dimensions(Some(&packs), Some(&[])).unwrap();
        assert_eq!(resolved, vec![MetricPack::Schema]);
    }

    #[test]
    fn test_resolve_with_dimensions_non_empty_selection_is_untouched() {
        // A real selection says which dimensions to assess, not whether to.
        let dims = vec![QualityDimension::Completeness];
        assert_eq!(MetricPack::resolve_with_dimensions(None, Some(&dims)), None);
        assert!(MetricPack::include_quality(None));

        let packs = vec![MetricPack::Quality];
        let resolved = MetricPack::resolve_with_dimensions(Some(&packs), Some(&dims)).unwrap();
        assert!(MetricPack::include_quality(Some(&resolved)));
    }

    #[test]
    fn test_resolve_with_dimensions_absent_selection_is_untouched() {
        // `None` means "all dimensions", which is not the same as "none".
        assert_eq!(MetricPack::resolve_with_dimensions(None, None), None);
        let packs = vec![MetricPack::Quality];
        assert_eq!(
            MetricPack::resolve_with_dimensions(Some(&packs), None),
            Some(packs)
        );
    }

    #[test]
    fn test_metric_pack_include_helpers_selective() {
        let packs = vec![MetricPack::Schema, MetricPack::Quality];
        assert!(!MetricPack::include_statistics(Some(&packs)));
        assert!(!MetricPack::include_patterns(Some(&packs)));
        assert!(MetricPack::include_quality(Some(&packs)));
    }

    #[test]
    fn test_metric_pack_from_str() {
        assert_eq!(
            "statistics".parse::<MetricPack>().unwrap(),
            MetricPack::Statistics
        );
        assert_eq!(
            "QUALITY".parse::<MetricPack>().unwrap(),
            MetricPack::Quality
        );
        assert!("invalid".parse::<MetricPack>().is_err());
    }
}
