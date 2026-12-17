//! What changed between two reports.
//!
//! A pipeline that keeps a baseline report asks the same questions of every
//! new one: did quality move, did a column appear or vanish, did a column's
//! null rate change. [`ReportDelta`] answers them in one typed value, so the
//! answer does not depend on which language computed it, and so a policy over
//! drift can be written against a contract rather than a dictionary.
//!
//! # The contract
//!
//! The two reports are `a` and `b`, compared in that order. The serialized
//! shape is the one `ProfileReport.compare()` returns in Python, and it is
//! stable: later releases may add keys, never remove or rename one.
//!
//! - **Signs.** Every change is `b - a`. A positive `abs` on a score is an
//!   improvement, because a score is higher when quality is better. A positive
//!   `null_pct_delta` is a degradation, because it is more nulls.
//! - **Precision.** Each side's number is taken at its serialized precision
//!   (2 decimals on a 0-100 scale, 4 decimals settled for `min`/`max`, 4
//!   decimals with at most 12 significant digits for `mean`/`std_dev`, exact
//!   integers for `null_count`/`unique_count`), and the change is rounded to it
//!   too, so a report and its saved document compare alike. Where both sides
//!   record exact canonical decimal strings for `min` or `max`, `delta` is
//!   computed from their exact decimal difference before rounding.
//! - **No invented numbers.** A number one side does not carry, an
//!   unassessed dimension, an empty column or an empty report, leaves the
//!   change `None`. `rel_pct` is `None` as well when `a` is zero, where a
//!   relative change is undefined. On `min` and `max` with exact strings on
//!   both sides, `a` is the exact value: a baseline that rounds to 0 at 4
//!   decimals but is not zero still gives a `rel_pct`.
//! - **Column statistics.** Each entry of `columns` carries `statistics`: an
//!   object keyed by `null_count`, `unique_count`, `min`, `max`, `mean`,
//!   `std_dev` in that order, including only entries recorded on at least one
//!   side. Each entry is a [`StatisticChange`] with `a`, `b`, `delta`,
//!   `rel_pct` and `evidence`, plus `exact` on `min`/`max` when at least one
//!   side recorded it and `approximate` on `unique_count`.
//! - **Provenance.** Each number carries the [`Evidence`] behind it on both
//!   sides, so an exact baseline compared with a sampled or truncated run says
//!   so instead of reading a sampling difference as a change in the data.
//! - **Definitions.** `metric_semantics.comparable` is `Some(true)` only when
//!   both reports record every definition this build knows, with the same
//!   values. A difference in a measurement whose definition changed between
//!   releases is not a difference in the data.
//! - **Configuration.** `configuration` lists each recorded setting that moves
//!   a score on unchanged data (the score weights, the semantic hints, the
//!   pattern locale, the timeliness clock, the column selection, the metric
//!   packs, the declared temporal pairs, the duplicate-row exact limit) on both
//!   sides, with `same`: `Some(true)` when both recorded it and agree,
//!   `Some(false)` when they differ, `None` when either did not record it.
//!   Configuration is not comparability: a score that moved under a different
//!   setting may not reflect a change in the data. Each policy reads only the
//!   settings it depends on.
//! - **Builds.** `reports` names each side's `generator`, the build that
//!   wrote it, and its `source_identity`, the caller's version of the source,
//!   `None` where the side did not record one. `same_build` says whether one
//!   build wrote both: a difference between two builds can come from a
//!   definition that changed between them, not from the data.
//!
//! Nothing here decides whether a change is acceptable; that is a policy's
//! job. A window-over-window comparison reuses the same vocabulary: `a` and
//! `b` name the two sides without saying which came first.
//!
//! # Example
//!
//! ```no_run
//! use dataprof_runtime::{ProfileReport, ReportDelta};
//!
//! fn drift(baseline: &ProfileReport, current: &ProfileReport) {
//!     let delta = ReportDelta::between(baseline, current);
//!     if let Some(change) = delta.quality_score.abs {
//!         println!("quality moved {change:+.2} points");
//!     }
//!     for name in &delta.schema.removed {
//!         println!("column {name} is gone");
//!     }
//! }
//! ```

use std::collections::{BTreeMap, BTreeSet, HashSet};

use dataprof_core::serde_helpers::{rounded_2, rounded_statistic};
use dataprof_core::{
    ColumnProfile, ColumnStats, DataFrameLibrary, DataSource, DataType, DateForms, FileFormat,
    MetricPack, NativeType, NullTokenSet, NullTokensComparison, QualityDimension,
    QualityScoreWeights, Quartiles, SemanticHintBinding, SemanticHintKind, SlashDateOrder,
    TypeHomogeneity, ValueFacts,
};
use dataprof_metrics::{
    AccuracyMetrics, CompletenessMetrics, ConsistencyMetrics, ExactDecimal, PrecisionMetrics,
    QualityAssessment, QualityMetrics, ScoreBounds, TimelinessClock, TimelinessMetrics,
    UniquenessMetrics, ValidityMetrics,
};
use serde::ser::{SerializeMap, Serializer};

use dataprof_metrics::analysis::metrics::is_likely_date_column;

use crate::profile_report::{
    AnalysisSettings, ColumnFingerprintAlgorithm, ColumnSelection, ContentSeen, MetricSemantics,
    PatternLocale, ProfileReport, ReportGenerator, SourceIdentity, TemporalPair,
};
use crate::quality_gate::{
    Evidence, EvidenceGap, NewestDate, NormalizedDecimal, Provenance, count_change,
    date_statistics_evidence, date_statistics_evidence_from, newest_date, normalize_zero,
    overall_left_open, sampled_component_evidence, scan_coverage, scan_evidence, settled_rounded_4,
};

/// The same fact about each side of a comparison.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct Sides<T> {
    /// The first report.
    pub a: T,
    /// The second report.
    pub b: T,
}

/// Which report a side is, and how much of its source it read.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ReportReference {
    /// The report's identifier. `None` for a flat summary, which does not
    /// record one.
    pub id: Option<String>,
    /// When the report was generated. `None` for a flat summary.
    pub timestamp: Option<String>,
    /// The source identifier: a path, a query, or an in-memory label.
    pub source: String,
    /// Rows the scan read. `None` for a flat summary that did not record it.
    pub rows_processed: Option<usize>,
    /// Whether the scan covered the whole source.
    pub evidence: Evidence,
    /// The build that wrote the report, `None` when the report did not
    /// record one (before 0.13). Provenance, not a measurement: it never
    /// moves a number in the comparison.
    pub generator: Option<ReportGenerator>,
    /// The caller's version of the source the report describes, `None` when
    /// none was recorded. Provenance, like `generator`.
    pub source_identity: Option<SourceIdentity>,
}

/// The two reports a comparison read, and whether one build wrote both.
///
/// Serialized as `{"a": ..., "b": ..., "same_build": ...}`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ReportPair {
    /// The first report.
    pub a: ReportReference,
    /// The second report.
    pub b: ReportReference,
    /// Whether the same build wrote both reports, read in order and stopping
    /// at the first answer: `None` when either side recorded no build;
    /// `Some(false)` when the versions differ; `None` when either side
    /// recorded no commit; `Some(false)` when the commits differ; `None` when
    /// either side recorded no dirty flag; then `Some(true)` when both are
    /// clean, `Some(false)` when one is dirty, and `None` when both are dirty
    /// builds of one commit, whose uncommitted changes nothing records. A
    /// known difference gives `Some(false)` even when a later field is
    /// missing.
    pub same_build: Option<bool>,
}

impl ReportPair {
    fn new(a: ReportReference, b: ReportReference) -> Self {
        let same_build = same_build(a.generator.as_ref(), b.generator.as_ref());
        Self { a, b, same_build }
    }
}

/// Whether two recorded builds are the same build; see
/// [`ReportPair::same_build`] for the rule.
fn same_build(a: Option<&ReportGenerator>, b: Option<&ReportGenerator>) -> Option<bool> {
    let (a, b) = (a?, b?);
    if a.version != b.version {
        return Some(false);
    }
    let (commit_a, commit_b) = (a.commit.as_ref()?, b.commit.as_ref()?);
    if commit_a != commit_b {
        return Some(false);
    }
    match (a.dirty?, b.dirty?) {
        (false, false) => Some(true),
        (true, true) => None,
        _ => Some(false),
    }
}

/// One score on both sides and how it moved.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct ScoreChange {
    /// The score in `a`, or `None` when `a` did not assess it.
    pub a: Option<f64>,
    /// The score in `b`, or `None` when `b` did not assess it.
    pub b: Option<f64>,
    /// `b - a` in score points. Absent when a score is missing or the struct
    /// parent-null definition makes it incomparable.
    pub abs: Option<f64>,
    /// `b - a` as a percentage of `a`, available when `abs` is available and
    /// `a` is nonzero.
    pub rel_pct: Option<f64>,
    /// The evidence behind each side's score: the scan's coverage, and
    /// whether the score was computed from a retained sample of the rows.
    pub evidence: Sides<Evidence>,
}

impl ScoreChange {
    fn new(a: Option<f64>, b: Option<f64>, evidence: Sides<Evidence>) -> Self {
        let (abs, rel_pct) = match (a, b) {
            (Some(a), Some(b)) => (
                Some(rounded_2(b - a)),
                (a != 0.0).then(|| rounded_2((b - a) / a.abs() * 100.0)),
            ),
            _ => (None, None),
        };
        Self {
            a,
            b,
            abs,
            rel_pct,
            evidence,
        }
    }
}

/// One quality dimension's change. Serialized as an entry of the
/// `dimensions` object, keyed by the dimension's name.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct DimensionChange {
    /// The dimension.
    pub dimension: QualityDimension,
    /// Its score on both sides.
    pub score: ScoreChange,
}

/// A column statistic compared in [`ColumnChange::statistics`].
///
/// Variant declaration order defines the serialized key order: `null_count`,
/// `unique_count`, `min`, `max`, `mean`, `std_dev`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ColumnStatistic {
    /// Exact count of null values read for the column.
    NullCount,
    /// Distinct non-null values read for the column.
    UniqueCount,
    /// Minimum numeric value, at `round_4` settled precision.
    Min,
    /// Maximum numeric value, at `round_4` settled precision.
    Max,
    /// Arithmetic mean of numeric values, at `round_statistic` precision.
    Mean,
    /// Sample standard deviation of numeric values, at `round_statistic`
    /// precision.
    StdDev,
}

/// One side's value or signed change for a column statistic.
///
/// Counts (`null_count`, `unique_count`) stay whole numbers and serialize as
/// JSON integers rather than floats.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
#[serde(untagged)]
#[non_exhaustive]
pub enum StatisticValue {
    /// A non-negative count (`null_count`, `unique_count`).
    Count(usize),
    /// A signed difference between two counts (`b - a`).
    CountChange(i64),
    /// A finite numeric statistic or difference at its serialized precision.
    Float(f64),
}

/// One column statistic on both sides and how it moved.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct StatisticChange {
    /// The statistic in `a`, at its serialized precision, or `None` when `a`
    /// lacks it (column absent, non-numeric, no non-null values, non-finite,
    /// or unrecorded in a flat summary).
    pub a: Option<StatisticValue>,
    /// The statistic in `b`, under the same rules.
    pub b: Option<StatisticValue>,
    /// `b - a`, rounded with the same rule as the statistic (or an integer
    /// difference for counts), `None` unless both sides have a value. On `min`
    /// and `max`, when both sides record exact canonical decimal strings, this
    /// is computed from the exact decimal difference before rounding.
    pub delta: Option<StatisticValue>,
    /// `b - a` as a percentage of `|a|`, rounded to 2 decimal places, or
    /// `None` when either side lacks a value or `a` is zero. On `min` and
    /// `max` with exact strings on both sides, both come from the exact
    /// values, so a displayed `a` of 0 can carry a `rel_pct`.
    pub rel_pct: Option<f64>,
    /// The evidence behind each side's statistic: the scan's coverage combined
    /// with whether this statistic covers every value the scan read.
    pub evidence: Sides<Evidence>,
    /// Only on `min` and `max`: each side's `stats.exact` canonical decimal
    /// string (#1186), `None` where not recorded (float columns, older
    /// reports). Omitted when neither side recorded one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exact: Option<Sides<Option<String>>>,
    /// Only on `unique_count`: each side's `unique_count_is_approximate`,
    /// `None` where not recorded. Omitted on other statistics.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approximate: Option<Sides<Option<bool>>>,
}

fn rel_pct_of(a: f64, diff: f64) -> Option<f64> {
    if a == 0.0 || !a.is_finite() {
        return None;
    }
    let pct = diff / a.abs() * 100.0;
    pct.is_finite().then(|| normalize_zero(rounded_2(pct)))
}

fn exact_diff(a: &str, b: &str) -> Option<f64> {
    if let (Some(left), Some(right)) = (ExactDecimal::parse(a), ExactDecimal::parse(b))
        && let Some(diff) = right.minus(left)
    {
        return diff.is_finite().then_some(diff);
    }
    let left = NormalizedDecimal::parse(a)?;
    let right = NormalizedDecimal::parse(b)?;
    right.minus_f64(&left)
}

fn exact_baseline(a: &str) -> Option<f64> {
    NormalizedDecimal::parse(a)?.to_f64()
}

/// Whether a column statistic covers every value the scan read, apart from
/// how much of the source the scan read.
///
/// Every statistic compared here (`null_count`, `unique_count`, `min`, `max`,
/// `mean`, `std_dev`) is accumulated over every scanned value on every route
/// (streaming, columnar, Parquet/Arrow, Python in-memory, database).
/// `NumericStats::is_approximate` covers only order and shape statistics
/// (median, quartiles, mode, skewness, kurtosis, outlier fences), none of
/// which appear here; `unique_count`'s HyperLogLog spill is reported through
/// `approximate`.
fn statistic_sample_evidence(_stat: ColumnStatistic) -> Evidence {
    Evidence::Complete
}

impl StatisticChange {
    fn from_counts(
        a: Option<usize>,
        b: Option<usize>,
        evidence: Sides<Evidence>,
        approximate: Option<Sides<Option<bool>>>,
        comparable: bool,
    ) -> Self {
        let (delta, rel_pct) = match (a, b, comparable) {
            (Some(a), Some(b), true) => (
                Some(StatisticValue::CountChange(count_change(a, b))),
                rel_pct_of(a as f64, (b as i128 - a as i128) as f64),
            ),
            _ => (None, None),
        };
        Self {
            a: a.map(StatisticValue::Count),
            b: b.map(StatisticValue::Count),
            delta,
            rel_pct,
            evidence,
            exact: None,
            approximate,
        }
    }

    fn from_extreme(
        a: Option<f64>,
        b: Option<f64>,
        exact_a: Option<String>,
        exact_b: Option<String>,
        evidence: Sides<Evidence>,
        comparable: bool,
    ) -> Self {
        let (delta, rel_pct) = match (a, b, comparable) {
            (Some(a_val), Some(b_val), true) => {
                let (raw_diff, baseline) = match (exact_a.as_deref(), exact_b.as_deref()) {
                    (Some(ea), Some(eb)) => (exact_diff(ea, eb), exact_baseline(ea)),
                    _ => {
                        let d = b_val - a_val;
                        (d.is_finite().then_some(d), Some(a_val))
                    }
                };
                (
                    raw_diff.map(|d| StatisticValue::Float(normalize_zero(settled_rounded_4(d)))),
                    raw_diff
                        .zip(baseline)
                        .and_then(|(d, base)| rel_pct_of(base, d)),
                )
            }
            _ => (None, None),
        };
        let exact = (exact_a.is_some() || exact_b.is_some()).then_some(Sides {
            a: exact_a,
            b: exact_b,
        });
        Self {
            a: a.map(StatisticValue::Float),
            b: b.map(StatisticValue::Float),
            delta,
            rel_pct,
            evidence,
            exact,
            approximate: None,
        }
    }

    fn from_moment(
        a: Option<f64>,
        b: Option<f64>,
        evidence: Sides<Evidence>,
        comparable: bool,
    ) -> Self {
        let (delta, rel_pct) = match (a, b, comparable) {
            (Some(a_val), Some(b_val), true) => {
                let d = b_val - a_val;
                let raw_diff = d.is_finite().then_some(d);
                (
                    raw_diff.map(|d| StatisticValue::Float(normalize_zero(rounded_statistic(d)))),
                    raw_diff.and_then(|d| rel_pct_of(a_val, d)),
                )
            }
            _ => (None, None),
        };
        Self {
            a: a.map(StatisticValue::Float),
            b: b.map(StatisticValue::Float),
            delta,
            rel_pct,
            evidence,
            exact: None,
            approximate: None,
        }
    }
}

/// One column's change. Serialized as an entry of the `columns` object, keyed
/// by the column's name. Each side's number covers what that side's scan
/// read; see [`ReportReference::evidence`].
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct ColumnChange {
    /// The column's name.
    #[serde(skip)]
    pub name: String,
    /// Null percentage in `a`, or `None` when `a` has no such column or the
    /// column holds no values.
    pub null_pct_a: Option<f64>,
    /// Null percentage in `b`, under the same rules.
    pub null_pct_b: Option<f64>,
    /// `null_pct_b - null_pct_a`, when both are present and comparable.
    /// Positive means more nulls.
    pub null_pct_delta: Option<f64>,
    /// The type `a` inferred, by its lowercase name (`"integer"`), or `None`
    /// when `a` has no such column, read no value for it that is not null,
    /// or did not record its counts or a type this build knows. A column
    /// whose values are all null establishes no type, so two names that
    /// differ here are the change the quality gate reports as
    /// `column_type_changed`.
    #[serde(serialize_with = "serialize_type_name")]
    pub data_type_a: Option<DataType>,
    /// The type `b` inferred, under the same rules.
    #[serde(serialize_with = "serialize_type_name")]
    pub data_type_b: Option<DataType>,
    /// The type `a`'s source declared for the column (#906), or `None` when
    /// `a` has no such column or recorded no declaration. A declaration does
    /// not depend on the values, so it is kept for an all-null column too.
    pub native_type_a: Option<NativeType>,
    /// The type `b`'s source declared, under the same rules.
    pub native_type_b: Option<NativeType>,
    /// Whether the canonical column values differ, ignoring row order.
    /// `None` unless both sides record fingerprints under the same definition
    /// and record the same `date_forms`, which decides how a text value
    /// encodes.
    /// Detects accidental change. A producer can evade it with crafted rows.
    pub fingerprint_changed: Option<bool>,
    /// Per-statistic changes for this column, keyed by [`ColumnStatistic`] in
    /// the order `null_count`, `unique_count`, `min`, `max`, `mean`, `std_dev`.
    /// An entry is present when at least one side recorded that statistic.
    pub statistics: BTreeMap<ColumnStatistic, StatisticChange>,
}

pub(crate) fn fingerprint_definition(
    semantics: Option<&MetricSemantics>,
) -> Option<ColumnFingerprintAlgorithm> {
    semantics?.column_fingerprint
}

fn serialize_type_name<S: Serializer>(
    data_type: &Option<DataType>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(&data_type.as_ref().map(DataType::name), serializer)
}

/// Each side's recorded measurement definitions, and whether they agree.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct SemanticsComparison {
    /// What `a` recorded, or `None` when it predates the record.
    pub a: Option<MetricSemantics>,
    /// What `b` recorded.
    pub b: Option<MetricSemantics>,
    /// `Some(true)` when both record every definition this build knows and
    /// they match; `Some(false)` when any definition recorded on both sides
    /// differs (even when another definition is unrecorded); `None` when no
    /// recorded pair differs and either side leaves a definition unrecorded,
    /// which includes every report written before 0.12.
    pub comparable: Option<bool>,
}

/// One recorded setting on each side, and whether the two agree.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct SettingComparison<T> {
    /// What `a` recorded, or `None` when it did not record the setting.
    pub a: Option<T>,
    /// What `b` recorded.
    pub b: Option<T>,
    /// `Some(true)` when both recorded the setting and it is the same,
    /// `Some(false)` when it differs, `None` when either side did not
    /// record it.
    pub same: Option<bool>,
}

impl<T: PartialEq> SettingComparison<T> {
    fn new(a: Option<T>, b: Option<T>) -> Self {
        Self::new_by(a, b, |left, right| left == right)
    }
}

impl<T> SettingComparison<T> {
    fn new_by(a: Option<T>, b: Option<T>, same: impl Fn(&T, &T) -> bool) -> Self {
        let same = match (&a, &b) {
            (Some(left), Some(right)) => Some(same(left, right)),
            _ => None,
        };
        Self { a, b, same }
    }
}

/// Whether two selections profile the same columns. The order a `columns=`
/// list gives orders the report's columns and moves no score, so it is not
/// compared; `all` and a list are different settings even when the list
/// names every column, since only `all` follows the source's columns.
fn same_selection(a: &ColumnSelection, b: &ColumnSelection) -> bool {
    match (a, b) {
        (ColumnSelection::Listed { names: left }, ColumnSelection::Listed { names: right }) => {
            let left: HashSet<&str> = left.iter().map(String::as_str).collect();
            let right: HashSet<&str> = right.iter().map(String::as_str).collect();
            left == right
        }
        _ => a == b,
    }
}

/// Whether two records declare the same pairs. A writer records them sorted
/// and once each; a document edited by hand may not, and the calculator
/// compares each pair once in any order, so neither order nor repetition is
/// compared. Direction is: a reversed pair counts the opposite rows.
fn same_pairs(a: &[TemporalPair], b: &[TemporalPair]) -> bool {
    let left: HashSet<&TemporalPair> = a.iter().collect();
    let right: HashSet<&TemporalPair> = b.iter().collect();
    left == right
}

/// The semantic hints a report recorded, by the configuration field that
/// carries each, read from its hint bindings.
///
/// Each list is sorted and keeps the repetitions a report recorded. A report
/// written since #1004 records a repeated column once, but one written before
/// it records the column twice and scanned it twice, which moved the
/// timeliness score, so such a report and one listing the column once are not
/// the same configuration.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct RecordedHints {
    /// Columns named by `positive_columns`, sorted.
    pub positive_columns: Vec<String>,
    /// Columns named by `identifier_columns`, sorted.
    pub identifier_columns: Vec<String>,
    /// Columns named by `temporal_columns`, sorted.
    pub temporal_columns: Vec<String>,
    /// Columns named by `temporal_pairs`, sorted. The bindings record which
    /// columns the pairs named; which column pairs with which is recorded
    /// from 0.14 in `analysis_settings` (see
    /// [`ConfigurationComparison::temporal_pairs`]).
    pub temporal_pair_columns: Vec<String>,
}

impl RecordedHints {
    fn from_bindings(bindings: &[SemanticHintBinding]) -> Self {
        let columns = |kind: SemanticHintKind| {
            let mut names: Vec<String> = bindings
                .iter()
                .filter(|binding| binding.kind == kind)
                .map(|binding| binding.column.clone())
                .collect();
            names.sort();
            names
        };
        Self {
            positive_columns: columns(SemanticHintKind::Positive),
            identifier_columns: columns(SemanticHintKind::Identifier),
            temporal_columns: columns(SemanticHintKind::Temporal),
            temporal_pair_columns: columns(SemanticHintKind::TemporalPair),
        }
    }
}

/// The recorded settings that move a score on unchanged data, on each side.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct ConfigurationComparison {
    /// The weights behind the overall score. `None` on a side with no quality
    /// assessment, or on a flat summary written before 0.12, which could drop
    /// custom weights.
    pub score_weights: SettingComparison<QualityScoreWeights>,
    /// The semantic hints. `None` on a side written before 0.10, which did
    /// not record them.
    pub semantic_hints: SettingComparison<RecordedHints>,
    /// The locale detected patterns were ranked with, which the validity
    /// score reads. `None` on a side written before dataprof recorded it.
    pub pattern_locale: SettingComparison<PatternLocale>,
    /// The date the timeliness score was measured against, how it was
    /// chosen, and the age past which a value is stale (#903). `None` on a
    /// side with no timeliness assessment, or written before 0.14. Two
    /// rolling clocks read on different days differ here, as their scores
    /// were measured against different dates.
    pub timeliness_clock: SettingComparison<TimelinessClock>,
    /// Which columns each side profiled: `all`, or the `columns=` list as
    /// given. A dataset score covers only the selected columns. `same`
    /// compares the columns selected, not the order a list gives them in.
    /// `None` on a side written before 0.13.
    pub columns: SettingComparison<ColumnSelection>,
    /// The metric packs each side computed, `schema` always among them, in
    /// a fixed order. Without `patterns` validity is not assessed and the
    /// overall score averages the other dimensions. `None` on a side written
    /// before 0.14.
    pub metric_packs: SettingComparison<Vec<MetricPack>>,
    /// The start/end column pairs each side declared through
    /// `temporal_pairs`, which timeliness compares. `same` compares the
    /// pairs, direction included, not the order or repetition of a list.
    /// `None` on a side written before 0.14, which recorded only the
    /// columns the pairs named (see [`RecordedHints::temporal_pair_columns`]).
    pub temporal_pairs: SettingComparison<Vec<TemporalPair>>,
    /// Distinct rows the row tracker counted exactly before `duplicate_rows`
    /// became an estimate (#1303). Read from
    /// `quality.metrics.uniqueness.duplicate_rows_exact_limit`; `None` on a
    /// side with no uniqueness assessment or written before 0.14.
    pub duplicate_rows_exact_limit: SettingComparison<usize>,
    /// The explicitly configured distinct limits. Absent when neither report
    /// used the option. Exact counts remain comparable across limit changes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unique_count_exact_limits: Option<SettingComparison<BTreeMap<String, usize>>>,
    /// Requested key groups and effective distinct limits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unique_keys: Option<SettingComparison<crate::UniqueKeySettings>>,
}

/// Which columns each side has.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct SchemaChange {
    /// In `b` only, in `b`'s order.
    pub added: Vec<String>,
    /// In `a` only, in `a`'s order.
    pub removed: Vec<String>,
    /// In both, in `a`'s order.
    pub common: Vec<String>,
}

/// What changed between two reports. See the [module docs](self) for the
/// contract.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct ReportDelta {
    /// The overall quality score.
    pub quality_score: ScoreChange,
    /// Every quality dimension this build knows, in [`QualityDimension::all`]
    /// order, assessed or not.
    #[serde(serialize_with = "serialize_dimensions")]
    pub dimensions: Vec<DimensionChange>,
    /// The union of both sides' columns: `a`'s in its order, then the ones
    /// only `b` has, in `b`'s order.
    #[serde(serialize_with = "serialize_columns")]
    pub columns: Vec<ColumnChange>,
    /// Whether the two reports measured the same way.
    pub metric_semantics: SemanticsComparison,
    /// The settings each report was profiled with that move its scores.
    pub configuration: ConfigurationComparison,
    /// Columns added, removed and shared.
    pub schema: SchemaChange,
    /// Which two reports were compared, and whether one build wrote both.
    pub reports: ReportPair,
    #[serde(skip)]
    pub(crate) incomparable_struct_null_columns: BTreeSet<String>,
}

impl ReportDelta {
    /// Compare two reports, `a` first.
    pub fn between(a: &ProfileReport, b: &ProfileReport) -> Self {
        Self::between_sides(&ReportSide::from_report(a), &ReportSide::from_report(b))
    }

    /// Compare two sides, either of which may come from a flat summary.
    pub fn between_sides(a: &ReportSide, b: &ReportSide) -> Self {
        let pair = |a: Evidence, b: Evidence| Sides { a, b };
        let incomparable_struct_null_columns: BTreeSet<_> = [(a, b), (b, a)]
            .into_iter()
            .filter(|(recorded, legacy)| {
                recorded.records_struct_parent_nulls()
                    && !legacy.records_struct_parent_nulls()
                    && legacy.may_have_struct_parent_nulls
            })
            .flat_map(|(recorded, legacy)| {
                legacy.columns.iter().filter_map(|column| {
                    recorded
                        .struct_parent_null_columns
                        .get(&column.name)
                        .cloned()
                })
            })
            .collect();
        let a_names: HashSet<&str> = a
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        let b_names: HashSet<&str> = b
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        let a_by_name: BTreeMap<&str, &ColumnSide> = a
            .columns
            .iter()
            .map(|column| (column.name.as_str(), column))
            .collect();
        let b_by_name: BTreeMap<&str, &ColumnSide> = b
            .columns
            .iter()
            .map(|column| (column.name.as_str(), column))
            .collect();
        let added: Vec<String> = b
            .columns
            .iter()
            .filter(|column| !a_names.contains(column.name.as_str()))
            .map(|column| column.name.clone())
            .collect();
        // Report-level scores mix every profiled column, so they compare only
        // when every compared column has the same recorded null vocabulary and
        // no shared column was affected by the struct parent-null change.
        let report_null_tokens_comparable = NullTokenSet::compare_for_columns(
            a.null_tokens(),
            b.null_tokens(),
            a.columns
                .iter()
                .map(|column| column.name.as_str())
                .chain(added.iter().map(String::as_str)),
        ) == NullTokensComparison::Equal;
        let score_change = |a, b, evidence| {
            let mut score = ScoreChange::new(a, b, evidence);
            if !incomparable_struct_null_columns.is_empty() || !report_null_tokens_comparable {
                score.abs = None;
                score.rel_pct = None;
            }
            score
        };
        let dimensions: Vec<_> = a
            .dimensions
            .iter()
            .zip(&b.dimensions)
            .map(|(left, right)| {
                debug_assert_eq!(left.dimension, right.dimension);
                DimensionChange {
                    dimension: left.dimension,
                    score: score_change(
                        left.score,
                        right.score,
                        pair(left.evidence, right.evidence),
                    ),
                }
            })
            .collect();
        let quality_score = score_change(
            a.quality_score,
            b.quality_score,
            pair(a.overall_evidence, b.overall_evidence),
        );
        let fingerprint_definition_a = fingerprint_definition(a.metric_semantics.as_ref());
        let fingerprint_definition_b = fingerprint_definition(b.metric_semantics.as_ref());
        // The canonical encoding reads a value by its lexical class, so a
        // value the two date grammars class differently encodes differently
        // under the same algorithm (#815). An unrecorded grammar is unknown,
        // so two of them are not the same grammar.
        let fingerprints_comparable = fingerprint_definition_a.is_some()
            && fingerprint_definition_a == fingerprint_definition_b
            && a.date_forms().is_some()
            && a.date_forms() == b.date_forms();
        let columns = a
            .columns
            .iter()
            .map(|column| &column.name)
            .chain(&added)
            .map(|name| {
                let side_a = a_by_name.get(name.as_str()).copied();
                let side_b = b_by_name.get(name.as_str()).copied();
                let null_pct_a = side_a.and_then(|column| column.null_pct);
                let null_pct_b = side_b.and_then(|column| column.null_pct);
                let column_null_tokens_ok = NullTokenSet::compare_for_column(
                    a.null_tokens(),
                    b.null_tokens(),
                    name.as_str(),
                ) == NullTokensComparison::Equal;
                let nulls_comparable =
                    !incomparable_struct_null_columns.contains(name) && column_null_tokens_ok;
                ColumnChange {
                    name: name.clone(),
                    null_pct_a,
                    null_pct_b,
                    null_pct_delta: null_pct_a
                        .zip(null_pct_b)
                        .filter(|_| nulls_comparable)
                        .map(|(a, b)| rounded_2(b - a)),
                    data_type_a: side_a.and_then(ColumnSide::established_type),
                    data_type_b: side_b.and_then(ColumnSide::established_type),
                    native_type_a: side_a.and_then(|column| column.native_type.clone()),
                    native_type_b: side_b.and_then(|column| column.native_type.clone()),
                    fingerprint_changed: (fingerprints_comparable && nulls_comparable)
                        .then(|| {
                            let a = side_a?.fingerprint.as_ref()?;
                            let b = side_b?.fingerprint.as_ref()?;
                            Some(a != b)
                        })
                        .flatten(),
                    statistics: column_statistics(
                        side_a,
                        side_b,
                        a.reference.evidence,
                        b.reference.evidence,
                        nulls_comparable,
                    ),
                }
            })
            .collect();
        let (removed, common) = a
            .columns
            .iter()
            .map(|column| column.name.clone())
            .partition(|name| !b_names.contains(name.as_str()));

        let comparable = match (&a.metric_semantics, &b.metric_semantics) {
            (Some(left), Some(right)) => left.compare(right),
            _ => None,
        };

        Self {
            quality_score,
            dimensions,
            columns,
            metric_semantics: SemanticsComparison {
                a: a.metric_semantics.clone(),
                b: b.metric_semantics.clone(),
                comparable,
            },
            configuration: ConfigurationComparison {
                score_weights: SettingComparison::new(a.score_weights, b.score_weights),
                semantic_hints: SettingComparison::new(
                    a.semantic_hints.clone(),
                    b.semantic_hints.clone(),
                ),
                pattern_locale: SettingComparison::new(a.pattern_locale, b.pattern_locale),
                timeliness_clock: SettingComparison::new(a.timeliness_clock, b.timeliness_clock),
                columns: SettingComparison::new_by(
                    a.column_selection.clone(),
                    b.column_selection.clone(),
                    same_selection,
                ),
                metric_packs: SettingComparison::new(
                    a.metric_packs.clone(),
                    b.metric_packs.clone(),
                ),
                temporal_pairs: SettingComparison::new_by(
                    a.temporal_pairs.clone(),
                    b.temporal_pairs.clone(),
                    |left, right| same_pairs(left, right),
                ),
                duplicate_rows_exact_limit: SettingComparison::new(
                    a.duplicate_rows_exact_limit,
                    b.duplicate_rows_exact_limit,
                ),
                unique_count_exact_limits: [
                    &a.unique_count_exact_limits,
                    &b.unique_count_exact_limits,
                ]
                .into_iter()
                .any(|limits| limits.as_ref().is_some_and(|limits| !limits.is_empty()))
                .then(|| {
                    SettingComparison::new(
                        a.unique_count_exact_limits.clone(),
                        b.unique_count_exact_limits.clone(),
                    )
                }),
                unique_keys: [&a.unique_keys, &b.unique_keys]
                    .into_iter()
                    .any(|keys| keys.as_ref().is_some_and(|keys| !keys.groups.is_empty()))
                    .then(|| SettingComparison::new(a.unique_keys.clone(), b.unique_keys.clone())),
            },
            schema: SchemaChange {
                added,
                removed,
                common,
            },
            reports: ReportPair::new(a.reference.clone(), b.reference.clone()),
            incomparable_struct_null_columns,
        }
    }

    /// Whether the struct parent-null change leaves the scores incomparable:
    /// every score, overall or per dimension, once any shared column counts
    /// its nulls under a different definition on the two sides.
    pub(crate) fn struct_parent_nulls_affect_score(&self) -> bool {
        !self.incomparable_struct_null_columns.is_empty()
    }

    /// Whether both sides recorded the same effective null vocabulary for
    /// `column`.
    pub(crate) fn column_null_tokens_comparable(&self, column: &str) -> bool {
        NullTokenSet::compare_for_column(
            self.metric_semantics
                .a
                .as_ref()
                .and_then(|s| s.null_tokens.as_ref()),
            self.metric_semantics
                .b
                .as_ref()
                .and_then(|s| s.null_tokens.as_ref()),
            column,
        ) == NullTokensComparison::Equal
    }

    /// Whether both sides recorded the same effective null vocabulary for
    /// every compared column (required for report-level scores that mix
    /// columns).
    pub(crate) fn report_null_tokens_comparable(&self) -> bool {
        NullTokenSet::compare_for_columns(
            self.metric_semantics
                .a
                .as_ref()
                .and_then(|s| s.null_tokens.as_ref()),
            self.metric_semantics
                .b
                .as_ref()
                .and_then(|s| s.null_tokens.as_ref()),
            self.columns.iter().map(|column| column.name.as_str()),
        ) == NullTokensComparison::Equal
    }
}

fn serialize_dimensions<S: Serializer>(
    dimensions: &[DimensionChange],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(dimensions.len()))?;
    for change in dimensions {
        map.serialize_entry(&change.dimension.to_string(), &change.score)?;
    }
    map.end()
}

fn serialize_columns<S: Serializer>(
    columns: &[ColumnChange],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(columns.len()))?;
    for change in columns {
        map.serialize_entry(&change.name, change)?;
    }
    map.end()
}

/// What a comparison reads from one report.
///
/// Built from a [`ProfileReport`], or from a flat summary (the document
/// [`ProfileReport::summary_json`] writes, and the one Python's `to_dict()`
/// and pre-0.12 `save()` produced). A flat summary never becomes a
/// `ProfileReport`, because it cannot acquire provenance it never recorded,
/// but it carries everything a comparison reads, and what it did not record
/// is read as unrecorded.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ReportSide {
    reference: ReportReference,
    /// When the side's content was seen, `None` when it did not record it:
    /// a report written before 0.16, or a flat summary.
    pub(crate) content_seen: Option<ContentSeen>,
    quality_score: Option<f64>,
    overall_evidence: Evidence,
    /// [`DimensionSide::sample_evidence`] for the overall score.
    overall_sample_evidence: Evidence,
    dimensions: Vec<DimensionSide>,
    /// The recorded intervals for the scores over every scanned row, `None`
    /// when the side recorded none: nothing was sampled, or it predates them.
    score_bounds: Option<ScoreBounds>,
    columns: Vec<ColumnSide>,
    unterminated_quote: bool,
    metric_semantics: Option<MetricSemantics>,
    struct_parent_null_columns: BTreeSet<String>,
    /// Could the old import have discarded an Arrow struct's row mask?
    may_have_struct_parent_nulls: bool,
    score_weights: Option<QualityScoreWeights>,
    semantic_hints: Option<RecordedHints>,
    /// The `identifier_columns` hint in the order it was given, which
    /// [`RecordedHints`] sorts away. The first one present is the key the
    /// uniqueness score reads, so the quality gate compares this order.
    identifier_order: Option<Vec<String>>,
    pattern_locale: Option<PatternLocale>,
    timeliness_clock: Option<TimelinessClock>,
    /// Which columns the side profiled, `None` when it did not record it.
    column_selection: Option<ColumnSelection>,
    /// The metric packs the side computed, `None` when it did not record
    /// them.
    metric_packs: Option<Vec<MetricPack>>,
    /// The temporal pairs the side declared, `None` when it did not record
    /// them.
    temporal_pairs: Option<Vec<TemporalPair>>,
    /// Distinct rows the row tracker counted exactly before `duplicate_rows`
    /// became an estimate, `None` when not recorded.
    duplicate_rows_exact_limit: Option<usize>,
    unique_count_exact_limits: Option<BTreeMap<String, usize>>,
    unique_keys: Option<crate::UniqueKeySettings>,
    /// Whether the source declares its columns up front, so the column set
    /// does not depend on how many rows were read.
    schema_declared: bool,
    /// Whether the source may hold a JSON number. True when the side did not
    /// record its kind and format.
    json_numbers: bool,
    /// Whether the consistency score holds a mixed-separator failure. True
    /// when the side has the score and did not record what is behind it.
    separator_failures: bool,
    /// Components carrying signal that neither recorded coverage list names,
    /// so their coverage is unrecorded (#749). Empty for a flat summary that
    /// records no exact list (#1027).
    unlisted_components: Vec<String>,
}

/// The identifier hint's columns in binding order, the order they were given.
fn identifier_order(bindings: &[SemanticHintBinding]) -> Vec<String> {
    bindings
        .iter()
        .filter(|binding| binding.kind == SemanticHintKind::Identifier)
        .map(|binding| binding.column.clone())
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
struct DimensionSide {
    dimension: QualityDimension,
    score: Option<f64>,
    evidence: Evidence,
    /// Whether the score covers every value the scan read, apart from how
    /// much of the source the scan read (#1317).
    sample_evidence: Evidence,
}

/// The numeric column statistics a comparison reads, already settled to their
/// serialized precision.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct NumericColumnStats {
    pub(crate) min: Option<f64>,
    pub(crate) max: Option<f64>,
    pub(crate) mean: Option<f64>,
    pub(crate) std_dev: Option<f64>,
    pub(crate) exact_min: Option<String>,
    pub(crate) exact_max: Option<String>,
}

/// Date column extremes and coverage a comparison reads from a canonical
/// report or flat summary. Older flat summaries without date statistics leave
/// this `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DateColumnStats {
    /// Parsed `max_datetime`, `None` when absent or malformed.
    pub(crate) max_datetime: Option<chrono::NaiveDate>,
    /// True when `max_datetime` was non-empty text that did not parse as
    /// `%Y-%m-%d`.
    pub(crate) malformed: bool,
    /// The slash-date order recorded on `DateTimeStats`, if any.
    pub(crate) slash_date_order: Option<SlashDateOrder>,
    /// Whether the column's date statistics saw every non-null value read.
    pub(crate) statistics_evidence: Evidence,
    /// Carried lag in calendar days (`reference_date - max_datetime`) from
    /// `ProfileReport::date_lag_days`, `None` when absent (0.15.x reports,
    /// flat summaries, or reports without a timeliness clock).
    pub(crate) carried_lag_days: Option<i64>,
}

/// What a comparison reads about one column.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ColumnSide {
    pub(crate) name: String,
    /// The null percentage at its serialized precision, `None` when the
    /// column holds no values.
    pub(crate) null_pct: Option<f64>,
    /// The inferred type, `None` on a flat summary that did not record one
    /// this build knows.
    pub(crate) data_type: Option<DataType>,
    /// `(total_count, null_count)`, `None` on a flat summary that did not
    /// record both. Exact where the rounded percentage is not: 99.999% null
    /// rounds to 100.00 and still holds a value.
    pub(crate) counts: Option<(usize, usize)>,
    /// The type the source declared, `None` when it recorded none.
    pub(crate) native_type: Option<NativeType>,
    pub(crate) fingerprint: Option<String>,
    mixed_slash_order: bool,
    /// Distinct values among the non-null values read, `None` when the side
    /// did not count them or did not record the count.
    pub(crate) unique_count: Option<usize>,
    /// Whether `unique_count` is an estimate, `None` when the side did not
    /// record it. Only `Some(false)` makes the count exact.
    pub(crate) unique_count_is_approximate: Option<bool>,
    /// Numeric statistics (`min`, `max`, `mean`, `std_dev`, plus exact `min`
    /// and `max` strings), `None` when non-numeric, empty/all-null, or not
    /// recorded.
    pub(crate) numeric_stats: Option<NumericColumnStats>,
    /// Date statistics (`max_datetime`, slash-date order, and date-statistics
    /// evidence), `None` when non-date or not recorded (such as an older flat
    /// summary).
    pub(crate) date_stats: Option<DateColumnStats>,
    /// The column's exact recorded quartiles differ. False when they
    /// coincide, are estimates, or were not recorded.
    pub(crate) quartiles_differ: bool,
    /// The longest value of a text column, `None` when the side recorded no
    /// text lengths for it.
    pub(crate) max_text_length: Option<usize>,
    /// The column's `type_homogeneity`, `None` when the side did not record
    /// a classification this build can read.
    pub(crate) forms: Option<TypeHomogeneity>,
}

/// The fewest characters a spaced ISO datetime has when `date_forms` reads it
/// as a date and earlier releases did not: the plain `2026-06-01 12:00:00`
/// (19) was a date in both, and the new forms add a fraction (`.5`) or an
/// offset (`Z`, `+00:00`).
const SPACED_DATETIME_MIN_LENGTH: usize = 20;

/// The fewest characters a value has whose reading `minute_datetimes`
/// changes in a text column: `1/1/2026 1:1` (12), a slash datetime without
/// seconds that the date reader takes as day/month order evidence, which the
/// mixed slash order count of consistency reads in any column (#1451). The
/// forms inference types as dates are longer: `2026-06-01 12:00` (16) (#815).
const MINUTE_DATETIME_MIN_LENGTH: usize = 12;

/// The fewest characters a value has that `single_digit_dates` types as a
/// date and `minute_datetimes` did not: `1/2/2024` (8) (#815). The date
/// reader and the slash order evidence read these values under both, so the
/// change reaches a column only through its type.
const SINGLE_DIGIT_DATE_MIN_LENGTH: usize = 8;

/// A one-digit day, a three-letter month name and a four-digit year
/// need two separators: `1 Jan 2024` has 10 characters (#815).
const MONTH_NAME_DATE_MIN_LENGTH: usize = 10;

/// Which columns two recorded `date_forms` may read differently, an
/// unrecorded one included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DateFormsChange {
    /// The fewest characters of a text value read differently.
    min_text_length: usize,
    /// Whether a value read differently may sit in a numeric or boolean
    /// column too: the slash order evidence is counted whatever the type.
    typed_columns: bool,
}

/// The values one recorded `date_forms` reads differently from the one
/// before it, an unrecorded definition first.
const DATE_FORMS_STEPS: [DateFormsChange; 4] = [
    // Unrecorded to `spaced_iso_datetimes` (#1340).
    DateFormsChange {
        min_text_length: SPACED_DATETIME_MIN_LENGTH,
        typed_columns: false,
    },
    // To `minute_datetimes`.
    DateFormsChange {
        min_text_length: MINUTE_DATETIME_MIN_LENGTH,
        typed_columns: true,
    },
    // To `single_digit_dates`.
    DateFormsChange {
        min_text_length: SINGLE_DIGIT_DATE_MIN_LENGTH,
        typed_columns: false,
    },
    // To `month_name_dates`. Format checks count month-name dates even
    // in numeric and boolean columns that also carry text.
    DateFormsChange {
        min_text_length: MONTH_NAME_DATE_MIN_LENGTH,
        typed_columns: true,
    },
];

fn date_forms_rank(forms: Option<DateForms>) -> usize {
    match forms {
        None => 0,
        Some(DateForms::SpacedIsoDatetimes) => 1,
        Some(DateForms::MinuteDatetimes) => 2,
        Some(DateForms::SingleDigitDates) => 3,
        Some(DateForms::MonthNameDates) => 4,
    }
}

/// What two recorded `date_forms` read differently: every step between them,
/// so a 0.14 baseline against a later report crosses each step since.
pub(crate) fn date_forms_change(a: Option<DateForms>, b: Option<DateForms>) -> DateFormsChange {
    let (a, b) = (date_forms_rank(a), date_forms_rank(b));
    let (low, high) = (a.min(b), a.max(b));
    // Equal definitions read nothing differently; the gate compares them only
    // when they differ, and the first step stands in for that case.
    let steps = if low == high {
        &DATE_FORMS_STEPS[..1]
    } else {
        &DATE_FORMS_STEPS[low..high]
    };
    steps.iter().fold(
        DateFormsChange {
            min_text_length: usize::MAX,
            typed_columns: false,
        },
        |change, step| DateFormsChange {
            min_text_length: change.min_text_length.min(step.min_text_length),
            typed_columns: change.typed_columns || step.typed_columns,
        },
    )
}

impl ColumnSide {
    /// The cause, when a field the report records decides it. Other causes
    /// are not recorded, so they are not guessed from the declared type.
    fn fingerprint_absence(&self) -> &'static str {
        if self.mixed_slash_order {
            "the column has mixed slash-date order (day-first and month-first)"
        } else if self.data_type == Some(DataType::Nested) {
            "the column contains nested values"
        } else {
            "the report did not record why the fingerprint is absent"
        }
    }

    /// The inferred type, when the side read a value for the column that is
    /// not null. The quality gate holds the same condition before it calls a
    /// type a change.
    fn established_type(&self) -> Option<DataType> {
        self.populated()
            .filter(|&populated| populated)
            .and(self.data_type.clone())
    }

    /// At least one value read for the column is not null. `None` when the
    /// counts were not recorded.
    pub(crate) fn populated(&self) -> Option<bool> {
        self.counts.map(|(total, nulls)| nulls < total)
    }

    /// Whether the column may hold a value that two `date_forms` read
    /// differently (#1340, #815). A text column whose longest value is
    /// shorter than any such value holds none; its lengths cover every value
    /// read, and so every value a score reads. A date column records no
    /// lengths. A numeric or boolean column holds one only when the change
    /// reaches typed columns and its forms record a text or date value. An
    /// unrecorded type, length or form may.
    fn may_hold_changed_datetime(&self, change: DateFormsChange) -> bool {
        if self.populated() == Some(false) {
            return false;
        }
        match self.data_type {
            None | Some(DataType::Date) => true,
            Some(DataType::String | DataType::Identifier) => self
                .max_text_length
                .is_none_or(|length| length >= change.min_text_length),
            Some(DataType::Integer | DataType::Float | DataType::Boolean) => {
                change.typed_columns
                    && self
                        .forms
                        .is_none_or(|forms| forms.text > 0 || forms.date > 0)
            }
            Some(DataType::Nested) => false,
        }
    }

    /// Whether `value_facts` may type the column otherwise than the side did
    /// (#788). Through 0.14 the type and `type_homogeneity` came from the
    /// same retained values, so a classified count short of the non-null
    /// count typed the column from a sample. And one zero-padded value made a
    /// column of numbers digit codes, where `value_facts` needs 1% of them: a
    /// text column whose classified values are more than 80% numeric, the
    /// share a numeric type needs, may have been typed text by that rule, and
    /// a text column named for dates that holds numbers may have been scored
    /// as digit codes by it (the consistency exemption of #814). A
    /// nested column is typed by its containers, and an unrecorded type, count
    /// or classification may.
    fn may_type_otherwise(&self) -> bool {
        if self.populated() == Some(false) || self.data_type == Some(DataType::Nested) {
            return false;
        }
        let (Some((total, nulls)), Some(forms), Some(data_type)) =
            (self.counts, self.forms, self.data_type.as_ref())
        else {
            return true;
        };
        let classified = forms.classified_count();
        let numeric_text = *data_type == DataType::String
            && forms.numeric.saturating_mul(5) > classified.saturating_mul(4);
        // A text column named for dates is scored by its largest lexical class
        // when its numbers are digit codes, and against dates otherwise; the
        // share rule can move that choice without retyping the column.
        let date_named_numbers = *data_type == DataType::String
            && forms.numeric > 0
            && is_likely_date_column(&self.name);
        classified < total - nulls || numeric_text || date_named_numbers
    }

    /// Values were read for the column and every one is null. `None` when
    /// the counts were not recorded.
    pub(crate) fn all_null(&self) -> Option<bool> {
        self.counts
            .map(|(total, nulls)| total > 0 && nulls == total)
    }
}

/// Whether the contributions behind a consistency score hold a
/// mixed-separator failure, which is written only when there is one.
/// Unrecorded contributions may.
fn holds_separator_failures<T>(
    contributions: Option<&[T]>,
    component: impl Fn(&T) -> &str,
) -> bool {
    contributions.is_none_or(|entries| {
        entries
            .iter()
            .any(|entry| component(entry) == "mixed_decimal_separators")
    })
}

/// One entry per column name, in order, holding the first profile of a
/// repeated name. Most input paths refuse duplicate names, but a report
/// rebuilt from a document can carry them, and the quality gate reads the
/// first profile too, so the two never disagree about which one a name means.
fn first_of_each_name(columns: impl Iterator<Item = ColumnSide>) -> Vec<ColumnSide> {
    let mut seen = HashSet::new();
    columns
        .filter(|column| seen.insert(column.name.clone()))
        .collect()
}

/// Whether exact quartiles were recorded and differ. Quartiles that differ
/// still differ at the serialized precision or coincide there, and equal ones
/// stay equal, so a document read back never claims a spread it lacks.
fn exact_quartiles_differ(quartiles: Option<&Quartiles>, approximate: Option<bool>) -> bool {
    approximate == Some(false) && quartiles.is_some_and(|quartiles| quartiles.q1 != quartiles.q3)
}

/// Whether a source of this kind may hold a JSON number, which
/// `json_number_reading` decides (#1243): a field of a JSON or JSONL record,
/// or a database's JSON cell (#1168). A format this build does not know, or
/// a stream that records none, may.
fn may_read_json_numbers(source: &DataSource) -> bool {
    match source {
        DataSource::File { format, .. } | DataSource::Bytes { format, .. } => {
            format_may_hold_json_numbers(format)
        }
        DataSource::Stream { format, .. } => {
            format.as_ref().is_none_or(format_may_hold_json_numbers)
        }
        DataSource::Query { .. } => true,
        DataSource::DataFrame { .. } => false,
    }
}

/// Whether a source in this format may hold a JSON number.
fn format_may_hold_json_numbers(format: &FileFormat) -> bool {
    !matches!(
        format,
        FileFormat::Csv | FileFormat::Parquet | FileFormat::Arrow
    )
}

/// A number at its serialized precision; a non-finite one serializes as
/// null, so it is no number at all.
fn at_precision(value: Option<f64>) -> Option<f64> {
    value.filter(|value| value.is_finite()).map(rounded_2)
}

/// A data extreme (`min`, `max`) at its serialized precision, settled so a live
/// report and its saved JSON compare alike near `4e11`.
fn at_value_precision(value: Option<f64>) -> Option<f64> {
    value
        .filter(|value| value.is_finite())
        .map(|value| normalize_zero(settled_rounded_4(value)))
}

/// A moment statistic (`mean`, `std_dev`) at its serialized precision.
fn at_statistic_precision(value: Option<f64>) -> Option<f64> {
    value
        .filter(|value| value.is_finite())
        .map(|value| normalize_zero(rounded_statistic(value)))
}

fn numeric_stats_from_profile(
    stats: &ColumnStats,
    total_count: usize,
    null_count: usize,
) -> Option<NumericColumnStats> {
    if null_count >= total_count {
        return None;
    }
    let ColumnStats::Numeric(stats) = stats else {
        return None;
    };
    let min = at_value_precision(Some(stats.min));
    let max = at_value_precision(Some(stats.max));
    let mean = at_statistic_precision(Some(stats.mean));
    let std_dev = at_statistic_precision(stats.std_dev);
    let exact_min = min.and_then(|_| stats.exact.as_ref().map(|exact| exact.min.clone()));
    let exact_max = max.and_then(|_| stats.exact.as_ref().map(|exact| exact.max.clone()));
    (min.is_some() || max.is_some() || mean.is_some() || std_dev.is_some()).then_some(
        NumericColumnStats {
            min,
            max,
            mean,
            std_dev,
            exact_min,
            exact_max,
        },
    )
}

fn date_stats_from_profile(
    report: &ProfileReport,
    profile: &ColumnProfile,
) -> Option<DateColumnStats> {
    let ColumnStats::DateTime(stats) = &profile.stats else {
        return None;
    };
    let statistics_evidence = date_statistics_evidence(report, profile);
    let carried_lag_days = report
        .date_lag_days
        .as_ref()
        .and_then(|lags| lags.get(&profile.name).copied());
    match newest_date(profile) {
        NewestDate::Date { date, order } => Some(DateColumnStats {
            max_datetime: Some(date),
            malformed: false,
            slash_date_order: order,
            statistics_evidence,
            carried_lag_days,
        }),
        NewestDate::Malformed => Some(DateColumnStats {
            max_datetime: None,
            malformed: true,
            slash_date_order: stats.slash_date_order,
            statistics_evidence,
            carried_lag_days: None,
        }),
        NewestDate::Absent => Some(DateColumnStats {
            max_datetime: None,
            malformed: false,
            slash_date_order: stats.slash_date_order,
            statistics_evidence,
            carried_lag_days: None,
        }),
    }
}

fn column_statistics(
    side_a: Option<&ColumnSide>,
    side_b: Option<&ColumnSide>,
    scan_a: Evidence,
    scan_b: Evidence,
    nulls_comparable: bool,
) -> BTreeMap<ColumnStatistic, StatisticChange> {
    let mut stats = BTreeMap::new();
    let stat_evidence = |stat: ColumnStatistic| Sides {
        a: scan_a.and(statistic_sample_evidence(stat)),
        b: scan_b.and(statistic_sample_evidence(stat)),
    };

    let null_a = side_a
        .and_then(|column| column.counts)
        .map(|(_, nulls)| nulls);
    let null_b = side_b
        .and_then(|column| column.counts)
        .map(|(_, nulls)| nulls);
    if null_a.is_some() || null_b.is_some() {
        stats.insert(
            ColumnStatistic::NullCount,
            StatisticChange::from_counts(
                null_a,
                null_b,
                stat_evidence(ColumnStatistic::NullCount),
                None,
                nulls_comparable,
            ),
        );
    }

    let unique_a = side_a.and_then(|column| column.unique_count);
    let unique_b = side_b.and_then(|column| column.unique_count);
    if unique_a.is_some() || unique_b.is_some() {
        let approximate = Some(Sides {
            a: side_a
                .and_then(|column| column.unique_count.and(column.unique_count_is_approximate)),
            b: side_b
                .and_then(|column| column.unique_count.and(column.unique_count_is_approximate)),
        });
        stats.insert(
            ColumnStatistic::UniqueCount,
            StatisticChange::from_counts(
                unique_a,
                unique_b,
                stat_evidence(ColumnStatistic::UniqueCount),
                approximate,
                nulls_comparable,
            ),
        );
    }

    let num_a = side_a.and_then(|column| column.numeric_stats.as_ref());
    let num_b = side_b.and_then(|column| column.numeric_stats.as_ref());

    let min_a = num_a.and_then(|s| s.min);
    let min_b = num_b.and_then(|s| s.min);
    if min_a.is_some() || min_b.is_some() {
        stats.insert(
            ColumnStatistic::Min,
            StatisticChange::from_extreme(
                min_a,
                min_b,
                num_a.and_then(|s| s.exact_min.clone()),
                num_b.and_then(|s| s.exact_min.clone()),
                stat_evidence(ColumnStatistic::Min),
                nulls_comparable,
            ),
        );
    }

    let max_a = num_a.and_then(|s| s.max);
    let max_b = num_b.and_then(|s| s.max);
    if max_a.is_some() || max_b.is_some() {
        stats.insert(
            ColumnStatistic::Max,
            StatisticChange::from_extreme(
                max_a,
                max_b,
                num_a.and_then(|s| s.exact_max.clone()),
                num_b.and_then(|s| s.exact_max.clone()),
                stat_evidence(ColumnStatistic::Max),
                nulls_comparable,
            ),
        );
    }

    let mean_a = num_a.and_then(|s| s.mean);
    let mean_b = num_b.and_then(|s| s.mean);
    if mean_a.is_some() || mean_b.is_some() {
        stats.insert(
            ColumnStatistic::Mean,
            StatisticChange::from_moment(
                mean_a,
                mean_b,
                stat_evidence(ColumnStatistic::Mean),
                nulls_comparable,
            ),
        );
    }

    let std_a = num_a.and_then(|s| s.std_dev);
    let std_b = num_b.and_then(|s| s.std_dev);
    if std_a.is_some() || std_b.is_some() {
        stats.insert(
            ColumnStatistic::StdDev,
            StatisticChange::from_moment(
                std_a,
                std_b,
                stat_evidence(ColumnStatistic::StdDev),
                nulls_comparable,
            ),
        );
    }

    stats
}

impl ReportSide {
    /// The digest of the source's bytes, `None` when the side recorded none.
    pub(crate) fn content_sha256(&self) -> Option<&str> {
        self.reference
            .source_identity
            .as_ref()?
            .content_sha256
            .as_deref()
    }

    pub(crate) fn fingerprint_absence(&self, column: &ColumnSide) -> &'static str {
        match self.reference.evidence.gap() {
            Some(EvidenceGap::Truncated) => "the read stopped before the source was exhausted",
            Some(EvidenceGap::Sampled) => "the read sampled rows",
            Some(EvidenceGap::RecordsSkipped) => "the read skipped records after errors",
            _ if self.unterminated_quote => "the CSV ended inside an open quote",
            _ if fingerprint_definition(self.metric_semantics.as_ref()).is_none() => {
                "the report did not record the fingerprint definition"
            }
            _ => column.fingerprint_absence(),
        }
    }

    /// Read a profiled or loaded report.
    pub fn from_report(report: &ProfileReport) -> Self {
        let scan = scan_evidence(&report.execution);
        let quality = report.quality.as_ref();
        let scores = quality.map(|assessment| assessment.scores());
        let sampled = quality.map(|assessment| assessment.score_sampled_dimensions());
        let assessed = quality
            .map(|assessment| assessment.metrics.assessed_dimensions())
            .unwrap_or_default();
        let unlisted = quality
            .map(|assessment| assessment.unlisted_components())
            .unwrap_or_default();
        let overall_open = quality.is_some_and(|assessment| {
            overall_left_open(
                assessment.recorded_score_bounds(),
                |dimension| assessment.metrics.dimension_score(dimension).is_none(),
                Some(&assessment.metrics.score_weights),
            )
        });
        // No assessment means no score for evidence to describe; the scan's
        // coverage is all there is to say.
        let sample_evidence = |provenance| match &sampled {
            Some(sampled) => sampled_component_evidence(
                sampled.as_deref(),
                &unlisted,
                &assessed,
                overall_open,
                provenance,
            ),
            None => Evidence::Complete,
        };
        let evidence = |provenance| scan.and(sample_evidence(provenance));
        let dimensions = QualityDimension::all()
            .into_iter()
            .map(|dimension| DimensionSide {
                dimension,
                score: at_precision(
                    scores
                        .as_ref()
                        .and_then(|scores| scores.dimension_scores.get(&dimension.to_string()))
                        .copied()
                        .flatten(),
                ),
                evidence: evidence(Provenance::Dimension(dimension)),
                sample_evidence: sample_evidence(Provenance::Dimension(dimension)),
            })
            .collect();
        Self {
            reference: ReportReference {
                id: Some(report.id.clone()),
                timestamp: Some(report.timestamp.clone()),
                source: report.source_identifier(),
                rows_processed: Some(report.execution.rows_processed),
                evidence: scan,
                generator: report.generator.clone(),
                source_identity: report.source_identity.clone(),
            },
            content_seen: report.content_seen,
            quality_score: at_precision(scores.as_ref().and_then(|scores| scores.overall_score)),
            overall_evidence: evidence(Provenance::Overall),
            overall_sample_evidence: sample_evidence(Provenance::Overall),
            dimensions,
            score_bounds: quality.and_then(QualityAssessment::score_bounds).cloned(),
            columns: first_of_each_name(report.column_profiles.iter().map(|column| {
                let pct = (column.total_count > 0)
                    .then(|| column.null_count as f64 / column.total_count as f64 * 100.0);
                ColumnSide {
                    name: column.name.clone(),
                    null_pct: at_precision(pct),
                    data_type: Some(column.data_type.clone()),
                    counts: Some((column.total_count, column.null_count)),
                    native_type: column.native_type.clone(),
                    fingerprint: column.fingerprint.clone(),
                    mixed_slash_order: matches!(
                        &column.stats,
                        ColumnStats::DateTime(stats)
                            if stats.slash_date_order == Some(SlashDateOrder::Mixed)
                    ),
                    unique_count: column.unique_count,
                    unique_count_is_approximate: column.unique_count_is_approximate,
                    numeric_stats: numeric_stats_from_profile(
                        &column.stats,
                        column.total_count,
                        column.null_count,
                    ),
                    date_stats: date_stats_from_profile(report, column),
                    quartiles_differ: match &column.stats {
                        ColumnStats::Numeric(stats) => {
                            exact_quartiles_differ(stats.quartiles.as_ref(), stats.is_approximate)
                        }
                        _ => false,
                    },
                    max_text_length: match &column.stats {
                        ColumnStats::Text(stats) => Some(stats.max_length),
                        _ => None,
                    },
                    forms: column.type_homogeneity,
                }
            })),
            unterminated_quote: report.execution.unterminated_quote == Some(true),
            metric_semantics: report.metric_semantics.clone(),
            struct_parent_null_columns: report.struct_parent_null_columns.clone(),
            may_have_struct_parent_nulls: match &report.data_source {
                DataSource::DataFrame { .. } => true,
                DataSource::Stream { format, .. } => format
                    .as_ref()
                    .is_none_or(|format| *format == FileFormat::Arrow),
                _ => false,
            },
            // The weights behind the score this build reports: recorded, or
            // the defaults, which did not change from 0.10 (when weights
            // became configurable) to 0.12, and which a document written
            // before 0.10 has its scores recomputed with.
            score_weights: quality.map(|assessment| assessment.metrics.score_weights),
            // Bindings are recorded from 0.10 (schema version 1) on, and an
            // empty list there means no hints were given.
            semantic_hints: (report.schema_version >= 1)
                .then(|| RecordedHints::from_bindings(&report.semantic_hint_bindings)),
            identifier_order: (report.schema_version >= 1)
                .then(|| identifier_order(&report.semantic_hint_bindings)),
            pattern_locale: report
                .analysis_settings
                .as_ref()
                .map(|settings| settings.pattern_locale),
            // Only an assessed dimension is written, so a clock behind no
            // timeliness score is not part of the report a summary reads.
            timeliness_clock: quality
                .and_then(|assessment| assessment.metrics.timeliness.as_ref())
                .filter(|timeliness| timeliness.is_assessed())
                .and_then(|timeliness| timeliness.clock),
            column_selection: report
                .analysis_settings
                .as_ref()
                .map(|settings| settings.columns.clone()),
            metric_packs: report
                .analysis_settings
                .as_ref()
                .and_then(|settings| settings.metric_packs.clone()),
            temporal_pairs: report
                .analysis_settings
                .as_ref()
                .and_then(|settings| settings.temporal_pairs.clone()),
            duplicate_rows_exact_limit: quality
                .and_then(|assessment| assessment.metrics.uniqueness.as_ref())
                .and_then(|uniqueness| uniqueness.duplicate_rows_exact_limit),
            unique_count_exact_limits: report
                .analysis_settings
                .as_ref()
                .map(|settings| settings.unique_count_exact_limits.clone()),
            unique_keys: report
                .analysis_settings
                .as_ref()
                .map(|settings| settings.unique_keys.clone().unwrap_or_default()),
            schema_declared: declares_schema(&report.data_source),
            json_numbers: may_read_json_numbers(&report.data_source),
            separator_failures: quality
                .and_then(|assessment| assessment.metrics.consistency.as_ref())
                .is_some_and(|consistency| {
                    holds_separator_failures(consistency.contributions.as_deref(), |entry| {
                        &entry.component
                    })
                }),
            unlisted_components: unlisted,
        }
    }

    /// Components carrying signal that neither of the side's recorded
    /// coverage lists names. Their coverage, and that of any score weighing
    /// them, is unrecorded. Empty for a flat summary written before 0.14,
    /// which records no exact list.
    pub fn unlisted_components(&self) -> &[String] {
        &self.unlisted_components
    }

    /// [`Self::unlisted_components`] for the `quality` object of a flat
    /// summary alone, for a reader that has no whole summary to read, such
    /// as findings over a loaded one. Fails when the object holds a field of
    /// the wrong type.
    pub fn summary_quality_unlisted_components(quality: &str) -> serde_json::Result<Vec<String>> {
        let quality: SummaryQuality = serde_json::from_str(quality)?;
        Ok(quality.unlisted_components())
    }

    /// The recorded intervals for the side's scores over every scanned row,
    /// or `None` when it recorded none.
    pub(crate) fn score_bounds(&self) -> Option<&ScoreBounds> {
        self.score_bounds.as_ref()
    }

    /// The identifier hint in the order it was given, or `None` when the side
    /// did not record its hints.
    pub(crate) fn identifier_order(&self) -> Option<&[String]> {
        self.identifier_order.as_deref()
    }

    /// Whether a score, the overall one for `None`, covers every value the
    /// scan read. Unlike the score's evidence, a scan that stopped early
    /// leaves it complete.
    pub(crate) fn sample_evidence(&self, dimension: Option<QualityDimension>) -> Evidence {
        match dimension {
            None => self.overall_sample_evidence,
            Some(dimension) => self
                .dimensions
                .iter()
                .find(|side| side.dimension == dimension)
                .map_or(
                    Evidence::Incomplete {
                        reason: EvidenceGap::CoverageUnrecorded,
                    },
                    |side| side.sample_evidence,
                ),
        }
    }

    /// Whether the side's source may hold a JSON number, so that
    /// `json_number_reading` may move its scores.
    pub(crate) fn may_read_json_numbers(&self) -> bool {
        self.json_numbers
    }

    /// The `date_forms` definition the side recorded.
    pub(crate) fn date_forms(&self) -> Option<DateForms> {
        self.metric_semantics
            .as_ref()
            .and_then(|semantics| semantics.date_forms)
    }

    /// The `null_tokens` definition the side recorded.
    pub(crate) fn null_tokens(&self) -> Option<&NullTokenSet> {
        self.metric_semantics
            .as_ref()
            .and_then(|semantics| semantics.null_tokens.as_ref())
    }

    fn records_struct_parent_nulls(&self) -> bool {
        self.metric_semantics
            .as_ref()
            .is_some_and(|semantics| semantics.struct_parent_nulls.is_some())
    }

    /// Whether a column the side scored may hold a value that the two
    /// `date_forms` read differently ([`date_forms_change`]), so that the
    /// definition may move its consistency and timeliness scores (#1340,
    /// #815). Timeliness parses a column named by `temporal_columns` or
    /// `temporal_pairs` whatever its type, so a populated one may, a numeric
    /// one included; a side that recorded no hints may have named any column.
    pub(crate) fn may_hold_changed_datetimes(&self, change: DateFormsChange) -> bool {
        let temporal = self.semantic_hints.as_ref().map(|hints| {
            hints
                .temporal_columns
                .iter()
                .chain(&hints.temporal_pair_columns)
                .collect::<HashSet<_>>()
        });
        self.columns.iter().any(|column| {
            column.may_hold_changed_datetime(change)
                || (column.populated() != Some(false)
                    && temporal
                        .as_ref()
                        .is_none_or(|names| names.contains(&column.name)))
        })
    }

    /// Whether the side may have counted the punctuation of a text value as
    /// mixed decimal separators (#1552). The check now reads fewer values, so
    /// a side that counted no failure then would count none now.
    pub(crate) fn may_count_separators_in_text(&self) -> bool {
        let numbers_only = self
            .metric_semantics
            .as_ref()
            .is_some_and(|semantics| semantics.decimal_separator_values.is_some());
        !numbers_only && self.separator_failures
    }

    /// Whether the legacy side may type a column differently from scan tallies,
    /// so that it may move scores whose checks follow the type.
    pub(crate) fn may_type_columns_otherwise(&self) -> bool {
        let every_value = self
            .metric_semantics
            .as_ref()
            .and_then(|semantics| semantics.value_facts)
            == Some(ValueFacts::ScanTallies);
        !every_value && self.columns.iter().any(ColumnSide::may_type_otherwise)
    }

    /// Whether the legacy side may have used a retained sample for consistency
    /// or precision, affecting the requested dimension or the overall score.
    pub(crate) fn may_sample_consistency_or_precision(
        &self,
        dimension: Option<QualityDimension>,
    ) -> bool {
        let exact = self
            .metric_semantics
            .as_ref()
            .and_then(|semantics| semantics.value_facts)
            == Some(ValueFacts::ScanTallies);
        if exact {
            return false;
        }
        match dimension {
            Some(QualityDimension::Consistency) => !self
                .sample_evidence(Some(QualityDimension::Consistency))
                .is_complete(),
            Some(QualityDimension::Precision) => !self
                .sample_evidence(Some(QualityDimension::Precision))
                .is_complete(),
            None => {
                !self
                    .sample_evidence(Some(QualityDimension::Consistency))
                    .is_complete()
                    || !self
                        .sample_evidence(Some(QualityDimension::Precision))
                        .is_complete()
            }
            Some(_) => false,
        }
    }

    /// Whether the legacy side may have used a retained sample for range or
    /// sign rules, affecting accuracy or the overall score.
    pub(crate) fn may_sample_accuracy_rules(&self, dimension: Option<QualityDimension>) -> bool {
        let exact = self
            .metric_semantics
            .as_ref()
            .and_then(|semantics| semantics.value_facts)
            == Some(ValueFacts::ScanTallies);
        if exact {
            return false;
        }
        let sampled = match dimension {
            Some(QualityDimension::Accuracy) | None => !self
                .sample_evidence(Some(QualityDimension::Accuracy))
                .is_complete(),
            Some(_) => false,
        };
        if !sampled {
            return false;
        }
        let has_positive_hint = self
            .semantic_hints
            .as_ref()
            .is_none_or(|hints| !hints.positive_columns.is_empty());
        has_positive_hint
            || self
                .columns
                .iter()
                .any(|column| dataprof_metrics::is_accuracy_ruled_column(&column.name))
    }

    /// Whether the legacy side may use a different date reader or sample
    /// for timeliness, affecting timeliness or the overall score.
    pub(crate) fn may_move_timeliness(&self, dimension: Option<QualityDimension>) -> bool {
        let exact = self
            .metric_semantics
            .as_ref()
            .and_then(|semantics| semantics.value_facts)
            == Some(ValueFacts::ScanTallies);
        if exact {
            return false;
        }
        if !matches!(dimension, Some(QualityDimension::Timeliness) | None) {
            return false;
        }
        let has_timeliness = self
            .dimensions
            .iter()
            .any(|side| side.dimension == QualityDimension::Timeliness && side.score.is_some());
        let has_temporal_hint = self.semantic_hints.as_ref().is_none_or(|hints| {
            !hints.temporal_columns.is_empty() || !hints.temporal_pair_columns.is_empty()
        });
        has_timeliness
            || has_temporal_hint
            || self
                .columns
                .iter()
                .any(|column| column.data_type == Some(DataType::Date))
    }

    /// Whether the legacy side may use different score intervals or sampled
    /// provenance. Sampled validity can affect its own interval and the shared
    /// error budget for accuracy, timeliness and the overall score.
    pub(crate) fn may_move_score_bounds(&self, dimension: Option<QualityDimension>) -> bool {
        let shrunk = self
            .metric_semantics
            .as_ref()
            .and_then(|semantics| semantics.value_facts)
            == Some(ValueFacts::ScanTallies);
        if shrunk {
            return false;
        }
        if !matches!(
            dimension,
            None | Some(
                QualityDimension::Validity
                    | QualityDimension::Accuracy
                    | QualityDimension::Timeliness
            )
        ) {
            return false;
        }
        !self
            .sample_evidence(Some(QualityDimension::Validity))
            .is_complete()
    }

    /// Which columns the side profiled, or `None` when it did not record it.
    pub(crate) fn column_selection(&self) -> Option<&ColumnSelection> {
        self.column_selection.as_ref()
    }

    /// Whether the side's column set covers its whole source. A source that
    /// declares its columns up front (a CSV header, a Parquet schema, a
    /// DataFrame, a query result) lists them however few rows were read;
    /// otherwise the columns are the keys of the records read, and only a scan
    /// of every record covers the source.
    pub(crate) fn schema_evidence(&self) -> Evidence {
        if self.schema_declared {
            Evidence::Complete
        } else {
            self.reference.evidence
        }
    }

    /// The side's columns, one per name, in its order.
    pub(crate) fn columns(&self) -> &[ColumnSide] {
        &self.columns
    }

    /// Read a flat summary document.
    ///
    /// A field an older release did not write reads as unrecorded: scan
    /// coverage it does not state is `coverage_unrecorded`, never complete.
    /// Fails when the document lacks `source` or `columns`, or holds a
    /// field of the wrong type.
    pub fn from_summary_json(text: &str) -> serde_json::Result<Self> {
        let summary: Summary = serde_json::from_str(text)?;
        let execution = &summary.execution;
        let known_gap = scan_coverage(
            execution.source_exhausted == Some(false) || execution.truncation_reason.is_some(),
            execution.sampling_applied == Some(true),
            execution.error_count.is_some_and(|count| count > 0),
        );
        let recorded = execution.source_exhausted.is_some()
            && execution.sampling_applied.is_some()
            && execution.error_count.is_some();
        // A recorded gap is named; otherwise an unrecorded fact is a gap of
        // its own, because unknown coverage is not full coverage.
        let scan = match known_gap {
            Evidence::Complete if !recorded => Evidence::Incomplete {
                reason: EvidenceGap::CoverageUnrecorded,
            },
            known => known,
        };
        let quality = summary.quality.as_ref();
        // The dimensions the overall score weighs. An overall score always
        // weighs at least one, so an empty list beside a score was not
        // recorded: a missing list reads as empty here, as it does in the
        // Python loader.
        let assessed: Option<Vec<QualityDimension>> = quality.and_then(|quality| {
            let parsed: Vec<QualityDimension> = quality
                .assessed_dimensions
                .iter()
                // A dimension a later release added is dropped here: when it
                // was sampled, its component label is unknown and
                // `sampled_component_evidence` leaves the overall score
                // unrecorded; when it was exact it changes no coverage.
                .filter_map(|name| name.parse().ok())
                .collect();
            (!(parsed.is_empty() && quality.overall_score.is_some())).then_some(parsed)
        });
        let unlisted = quality
            .map(SummaryQuality::unlisted_components)
            .unwrap_or_default();
        let sample_evidence = |provenance| {
            let Some(quality) = quality else {
                return Evidence::Complete;
            };
            let score_sampled: Option<Vec<String>> =
                quality.sampled_dimensions.as_ref().map(|sampled| {
                    sampled
                        .iter()
                        .filter(|label| !quality.diagnostic_sampled_dimensions.contains(label))
                        .cloned()
                        .collect()
                });
            let sampled = score_sampled.as_deref();
            match (provenance, &assessed) {
                // Without the weights, a sampled component may or may not
                // reach the overall score; only "nothing was sampled" settles it.
                (Provenance::Overall, None)
                    if sampled.is_some_and(|s| s.is_empty()) && unlisted.is_empty() =>
                {
                    Evidence::Complete
                }
                (Provenance::Overall, None) => Evidence::Incomplete {
                    reason: EvidenceGap::CoverageUnrecorded,
                },
                (_, assessed) => sampled_component_evidence(
                    sampled,
                    &unlisted,
                    assessed.as_deref().unwrap_or_default(),
                    overall_left_open(
                        quality.score_bounds.as_ref(),
                        |dimension| {
                            quality
                                .dimension_scores
                                .get(&dimension.to_string())
                                .is_none_or(Option::is_none)
                        },
                        quality.score_weights.as_ref(),
                    ),
                    provenance,
                ),
            }
        };
        let evidence = |provenance| scan.and(sample_evidence(provenance));
        let dimensions = QualityDimension::all()
            .into_iter()
            .map(|dimension| DimensionSide {
                dimension,
                score: at_precision(
                    quality
                        .and_then(|quality| quality.dimension_scores.get(&dimension.to_string()))
                        .copied()
                        .flatten(),
                ),
                evidence: evidence(Provenance::Dimension(dimension)),
                sample_evidence: sample_evidence(Provenance::Dimension(dimension)),
            })
            .collect();
        let columns = summary
            .columns
            .into_iter()
            .map(|column| {
                let counts = column.total_count.zip(column.null_count);
                let populated = counts.is_none_or(|(total, nulls)| nulls < total);
                let forms = column.type_homogeneity.as_ref().and_then(summary_forms);
                let date_stats = column
                    .stats
                    .as_ref()
                    .map(|stats| {
                        summary_date_stats(stats, summary.metric_semantics.as_ref(), counts, forms)
                    })
                    .transpose()?
                    .flatten();
                let mixed_slash_order = date_stats
                    .as_ref()
                    .is_some_and(|stats| stats.slash_date_order == Some(SlashDateOrder::Mixed));
                Ok(ColumnSide {
                    name: column.name,
                    null_pct: at_precision(column.null_percentage),
                    // A name this build does not know comes from a later release and
                    // reads as unrecorded, since this build has no type to name it with.
                    data_type: column.data_type.as_deref().and_then(DataType::from_name),
                    counts,
                    native_type: column.native_type,
                    fingerprint: column.fingerprint,
                    mixed_slash_order,
                    unique_count: column.unique_count,
                    unique_count_is_approximate: column.unique_count_is_approximate,
                    numeric_stats: populated
                        .then(|| column.stats.as_ref().and_then(summary_numeric_stats))
                        .flatten(),
                    date_stats,
                    quartiles_differ: column.stats.as_ref().is_some_and(summary_quartiles_differ),
                    max_text_length: column.stats.as_ref().and_then(summary_max_text_length),
                    forms,
                })
            })
            .collect::<serde_json::Result<Vec<_>>>()?;
        Ok(Self {
            reference: ReportReference {
                id: None,
                timestamp: None,
                source: summary.source,
                rows_processed: execution.rows_processed,
                evidence: scan,
                generator: summary.generator,
                source_identity: summary.source_identity,
            },
            content_seen: None,
            quality_score: at_precision(quality.and_then(|quality| quality.overall_score)),
            overall_evidence: evidence(Provenance::Overall),
            overall_sample_evidence: sample_evidence(Provenance::Overall),
            dimensions,
            score_bounds: quality.and_then(|quality| quality.score_bounds.clone()),
            columns: first_of_each_name(columns.into_iter()),
            unterminated_quote: execution.unterminated_quote == Some(true),
            // A 0.12 summary, the first to record `metric_semantics`, omitted
            // only default weights; earlier ones could drop custom weights too.
            score_weights: quality.and_then(|quality| {
                quality.score_weights.or_else(|| {
                    summary
                        .metric_semantics
                        .is_some()
                        .then(QualityScoreWeights::default)
                })
            }),
            semantic_hints: summary
                .schema_version
                .is_some_and(|version| version >= 1)
                .then(|| RecordedHints::from_bindings(&summary.semantic_hint_bindings)),
            identifier_order: summary
                .schema_version
                .is_some_and(|version| version >= 1)
                .then(|| identifier_order(&summary.semantic_hint_bindings)),
            metric_semantics: summary.metric_semantics,
            struct_parent_null_columns: summary.struct_parent_null_columns,
            may_have_struct_parent_nulls: match summary.source_type {
                Some(SummarySourceType::Dataframe | SummarySourceType::Other) | None => true,
                Some(SummarySourceType::Stream) => summary
                    .source_format
                    .as_ref()
                    .is_none_or(|format| *format == FileFormat::Arrow),
                Some(
                    SummarySourceType::File | SummarySourceType::Bytes | SummarySourceType::Query,
                ) => false,
            },
            pattern_locale: summary
                .analysis_settings
                .as_ref()
                .map(|settings| settings.pattern_locale),
            timeliness_clock: quality
                .and_then(|quality| quality.timeliness.as_ref())
                .and_then(|timeliness| timeliness.clock),
            metric_packs: summary
                .analysis_settings
                .as_ref()
                .and_then(|settings| settings.metric_packs.clone()),
            temporal_pairs: summary
                .analysis_settings
                .as_ref()
                .and_then(|settings| settings.temporal_pairs.clone()),
            duplicate_rows_exact_limit: quality
                .and_then(|quality| quality.uniqueness.as_ref())
                .and_then(|uniqueness| uniqueness.duplicate_rows_exact_limit),
            unique_count_exact_limits: summary
                .analysis_settings
                .as_ref()
                .map(|settings| settings.unique_count_exact_limits.clone()),
            unique_keys: summary
                .analysis_settings
                .as_ref()
                .map(|settings| settings.unique_keys.clone().unwrap_or_default()),
            column_selection: summary.analysis_settings.map(|settings| settings.columns),
            // The rule the canonical reader applies, over the kind and the
            // format the summary recorded. A summary written before 0.14 has
            // no format, so only a query, which always declares its columns,
            // counts there (#1028).
            schema_declared: match summary.source_type {
                Some(SummarySourceType::Query) => true,
                // A summary from before 0.15 does not say, and a list of
                // records was a dataframe there too (#1469).
                Some(SummarySourceType::Dataframe) => summary.columns_declared == Some(true),
                Some(SummarySourceType::File | SummarySourceType::Bytes) => summary
                    .source_format
                    .as_ref()
                    .is_some_and(file_format_declares_schema),
                Some(SummarySourceType::Stream) => summary
                    .source_format
                    .as_ref()
                    .is_some_and(stream_format_declares_schema),
                Some(SummarySourceType::Other) | None => false,
            },
            // The kind and format the summary recorded. One written before
            // 0.14 has no format, so only a DataFrame settles it there.
            json_numbers: match summary.source_type {
                Some(SummarySourceType::Dataframe) => false,
                Some(
                    SummarySourceType::File | SummarySourceType::Bytes | SummarySourceType::Stream,
                ) => summary
                    .source_format
                    .as_ref()
                    .is_none_or(format_may_hold_json_numbers),
                Some(SummarySourceType::Query | SummarySourceType::Other) | None => true,
            },
            separator_failures: quality.is_some_and(|quality| match &quality.consistency {
                Some(consistency) => {
                    holds_separator_failures(consistency.contributions.as_deref(), |entry| {
                        &entry.component
                    })
                }
                // A score with no block behind it does not say what it counted.
                None => {
                    let dimension = QualityDimension::Consistency.to_string();
                    matches!(quality.dimension_scores.get(&dimension), Some(Some(_)))
                }
            }),
            unlisted_components: unlisted.clone(),
        })
    }
}

/// The field's absence represents a legacy summary; JSON null is malformed.
/// Include its name because serde_json's default type error omits the key.
fn summary_metric_semantics<'de, D>(deserializer: D) -> Result<Option<MetricSemantics>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::profile_report::present_value(deserializer).map_err(|error| {
        <D::Error as serde::de::Error>::custom(format!("metric_semantics: {error}"))
    })
}

fn summary_schema_version<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::profile_report::present_value(deserializer)
        .map_err(|error| <D::Error as serde::de::Error>::custom(format!("schema_version: {error}")))
}

/// An absent value belongs to a legacy summary; an explicit null does not.
fn summary_analysis_settings<'de, D>(deserializer: D) -> Result<Option<AnalysisSettings>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::profile_report::present_value(deserializer).map_err(|error| {
        <D::Error as serde::de::Error>::custom(format!("analysis_settings: {error}"))
    })
}

/// Only an absent key may use the summary version's legacy weight semantics.
fn summary_score_weights<'de, D>(deserializer: D) -> Result<Option<QualityScoreWeights>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::profile_report::present_value(deserializer).map_err(|error| {
        <D::Error as serde::de::Error>::custom(format!("quality.score_weights: {error}"))
    })
}

/// The fields of a flat summary a comparison reads. Everything else in the
/// document is ignored.
#[derive(serde::Deserialize)]
struct Summary {
    source: String,
    /// Absent from a summary that did not record it, which declares nothing.
    #[serde(default)]
    source_type: Option<SummarySourceType>,
    /// Absent before 0.14, and for a source that records no format. A format
    /// this build does not know reads as `Unknown`, which declares nothing.
    #[serde(default)]
    source_format: Option<FileFormat>,
    /// Absent before 0.15, and for a source that is not a dataframe.
    #[serde(default)]
    columns_declared: Option<bool>,
    execution: SummaryExecution,
    columns: Vec<SummaryColumn>,
    quality: Option<SummaryQuality>,
    #[serde(default, deserialize_with = "summary_metric_semantics")]
    metric_semantics: Option<MetricSemantics>,
    #[serde(default)]
    struct_parent_null_columns: BTreeSet<String>,
    /// Absent before 0.10, whose summaries did not record hints either.
    #[serde(default, deserialize_with = "summary_schema_version")]
    schema_version: Option<u32>,
    #[serde(default)]
    semantic_hint_bindings: Vec<SemanticHintBinding>,
    /// Absent before 0.13. An explicit null is malformed, as in the
    /// canonical reader and Python's `from_dict()`.
    #[serde(default, deserialize_with = "summary_analysis_settings")]
    analysis_settings: Option<AnalysisSettings>,
    /// Absent before 0.14, or when the build recorded none. An explicit null
    /// is malformed, as in the canonical reader.
    #[serde(default, deserialize_with = "summary_generator")]
    generator: Option<ReportGenerator>,
    /// Absent when the caller supplied no version. An explicit null is
    /// malformed, as in the canonical reader.
    #[serde(default, deserialize_with = "summary_source_identity")]
    source_identity: Option<SourceIdentity>,
}

fn summary_generator<'de, D>(deserializer: D) -> Result<Option<ReportGenerator>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::profile_report::present_value(deserializer)
        .map_err(|error| <D::Error as serde::de::Error>::custom(format!("generator: {error}")))
}

fn summary_source_identity<'de, D>(deserializer: D) -> Result<Option<SourceIdentity>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::profile_report::present_value(deserializer).map_err(|error| {
        <D::Error as serde::de::Error>::custom(format!("source_identity: {error}"))
    })
}

/// A flat summary's `source_type`. A kind a later release adds declares
/// nothing this build can rely on.
#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum SummarySourceType {
    File,
    Bytes,
    Stream,
    Dataframe,
    Query,
    #[serde(other)]
    Other,
}

/// Whether a source declares its columns up front: a CSV header, a Parquet
/// footer, a frame or an Arrow stream schema lists every column before the first
/// row. A JSON or JSONL source, like a list of records, has the keys of the records read, and a format this
/// build does not know, or a stream that records none, declares nothing it can
/// rely on.
fn declares_schema(source: &DataSource) -> bool {
    match source {
        DataSource::File { format, .. } | DataSource::Bytes { format, .. } => {
            file_format_declares_schema(format)
        }
        DataSource::Stream {
            format: Some(format),
            ..
        } => stream_format_declares_schema(format),
        // A report from before 0.15 does not say. The library of a list of
        // records was recorded as "python", as a mapping of columns was.
        DataSource::DataFrame {
            columns_declared,
            source_library,
            ..
        } => columns_declared.unwrap_or_else(
            || !matches!(source_library, DataFrameLibrary::Custom(name) if name == "python"),
        ),
        DataSource::Query { .. } => true,
        DataSource::Stream { format: None, .. } => false,
    }
}

/// Whether a file or bytes source in this format lists every column up front.
/// Only the Arrow C stream route records `Arrow`, so a file or bytes source
/// claiming it stays conservative.
fn file_format_declares_schema(format: &FileFormat) -> bool {
    matches!(format, FileFormat::Csv | FileFormat::Parquet)
}

/// Whether a stream in this format lists every column up front.
fn stream_format_declares_schema(format: &FileFormat) -> bool {
    matches!(
        format,
        FileFormat::Csv | FileFormat::Parquet | FileFormat::Arrow
    )
}

#[derive(serde::Deserialize)]
struct SummaryExecution {
    rows_processed: Option<usize>,
    source_exhausted: Option<bool>,
    truncation_reason: Option<String>,
    sampling_applied: Option<bool>,
    error_count: Option<usize>,
    unterminated_quote: Option<bool>,
}

#[derive(serde::Deserialize)]
struct SummaryColumn {
    name: String,
    null_percentage: Option<f64>,
    #[serde(default)]
    data_type: Option<String>,
    #[serde(default)]
    total_count: Option<usize>,
    #[serde(default)]
    null_count: Option<usize>,
    /// Absent before 0.14, and for a column whose source declared no type.
    #[serde(default)]
    native_type: Option<NativeType>,
    #[serde(
        default,
        deserialize_with = "dataprof_core::serde_helpers::deserialize_column_fingerprint"
    )]
    fingerprint: Option<String>,
    #[serde(default)]
    unique_count: Option<usize>,
    /// Absent, or null, where the writer did not record whether
    /// `unique_count` is exact; that reads as unrecorded, never as exact.
    #[serde(default)]
    unique_count_is_approximate: Option<bool>,
    /// Read leniently for numeric statistics ([`summary_numeric_stats`]),
    /// quartiles ([`summary_quartiles_differ`]) and text lengths
    /// ([`summary_max_text_length`]): statistics no comparison reads do not
    /// make a summary unreadable.
    #[serde(default)]
    stats: Option<serde_json::Value>,
    /// Read leniently, through [`summary_forms`]: a classification this build
    /// cannot read does not make a summary unreadable.
    #[serde(default)]
    type_homogeneity: Option<serde_json::Value>,
}

/// A summary column's `type_homogeneity`, `None` when it does not hold the
/// four counts this build reads, or they overflow when summed.
fn summary_forms(forms: &serde_json::Value) -> Option<TypeHomogeneity> {
    let count = |class: &str| {
        forms
            .get(class)?
            .as_u64()
            .and_then(|count| usize::try_from(count).ok())
    };
    let forms = TypeHomogeneity {
        numeric: count("numeric")?,
        date: count("date")?,
        boolean: count("boolean")?,
        text: count("text")?,
    };
    forms
        .numeric
        .checked_add(forms.date)?
        .checked_add(forms.boolean)?
        .checked_add(forms.text)?;
    Some(forms)
}

/// Numeric statistics (`min`, `max`, `mean`, `std_dev`, plus exact `min` and
/// `max` strings) from a flat summary column's `stats`. Returns `None` when
/// the object holds none of those numeric fields.
fn summary_numeric_stats(stats: &serde_json::Value) -> Option<NumericColumnStats> {
    let number = |name: &str| stats.get(name).and_then(serde_json::Value::as_f64);
    let min = at_value_precision(number("min"));
    let max = at_value_precision(number("max"));
    let mean = at_statistic_precision(number("mean"));
    let std_dev = at_statistic_precision(number("std_dev"));
    let exact = stats.get("exact");
    let exact_field = |name: &str| {
        exact
            .and_then(|exact| exact.get(name))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    };
    let exact_min = min.and_then(|_| exact_field("min"));
    let exact_max = max.and_then(|_| exact_field("max"));
    (min.is_some() || max.is_some() || mean.is_some() || std_dev.is_some()).then_some(
        NumericColumnStats {
            min,
            max,
            mean,
            std_dev,
            exact_min,
            exact_max,
        },
    )
}

/// [`exact_quartiles_differ`] over a summary column's `stats`. A shape this
/// build cannot read records no quartiles.
fn summary_quartiles_differ(stats: &serde_json::Value) -> bool {
    let quartile = |name: &str| stats.get("quartiles")?.get(name)?.as_f64();
    stats
        .get("is_approximate")
        .and_then(serde_json::Value::as_bool)
        == Some(false)
        && quartile("q1")
            .zip(quartile("q3"))
            .is_some_and(|(q1, q3)| q1 != q3)
}

/// A summary column's recorded `max_length`, `None` when its `stats` hold no
/// text lengths this build can read.
fn summary_max_text_length(stats: &serde_json::Value) -> Option<usize> {
    stats
        .get("max_length")?
        .as_u64()
        .and_then(|length| usize::try_from(length).ok())
}

fn parse_summary_date_field<T: serde::de::DeserializeOwned>(
    object: &serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> serde_json::Result<Option<T>> {
    let Some(value) = object.get(field) else {
        return Ok(None);
    };
    serde_json::from_value(value.clone())
        .map(Some)
        .map_err(|error| serde::de::Error::custom(format!("stats.{field}: {error}")))
}

/// Date statistics from a flat summary column's `stats` (#1526).
///
/// Absent keys mean an older summary or non-date column (`Ok(None)`). Present
/// keys with an explicit JSON `null` or wrong type fail deserialization.
fn summary_date_stats(
    stats: &serde_json::Value,
    semantics: Option<&MetricSemantics>,
    counts: Option<(usize, usize)>,
    forms: Option<TypeHomogeneity>,
) -> serde_json::Result<Option<DateColumnStats>> {
    let Some(object) = stats.as_object() else {
        return Ok(None);
    };
    let min_datetime: Option<String> = parse_summary_date_field(object, "min_datetime")?;
    let max_datetime: Option<String> = parse_summary_date_field(object, "max_datetime")?;
    let duration_days: Option<f64> = parse_summary_date_field(object, "duration_days")?;
    let year_distribution: Option<BTreeMap<i32, usize>> =
        parse_summary_date_field(object, "year_distribution")?;
    let month_distribution: Option<BTreeMap<u32, usize>> =
        parse_summary_date_field(object, "month_distribution")?;
    let day_of_week_distribution: Option<BTreeMap<String, usize>> =
        parse_summary_date_field(object, "day_of_week_distribution")?;
    let hour_distribution: Option<BTreeMap<u32, usize>> =
        parse_summary_date_field(object, "hour_distribution")?;
    let slash_date_order: Option<SlashDateOrder> =
        parse_summary_date_field(object, "slash_date_order")?;
    let largest_gap: Option<dataprof_core::DateGap> =
        parse_summary_date_field(object, "largest_gap")?;

    let has_any = min_datetime.is_some()
        || max_datetime.is_some()
        || duration_days.is_some()
        || year_distribution.is_some()
        || month_distribution.is_some()
        || day_of_week_distribution.is_some()
        || hour_distribution.is_some()
        || slash_date_order.is_some()
        || largest_gap.is_some();
    if !has_any {
        return Ok(None);
    }

    let (max_datetime, malformed) = match max_datetime.as_deref() {
        Some(text) if !text.is_empty() => {
            match chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d") {
                Ok(date) => (Some(date), false),
                Err(_) => (None, true),
            }
        }
        _ => (None, false),
    };
    Ok(Some(DateColumnStats {
        max_datetime,
        malformed,
        slash_date_order,
        statistics_evidence: date_statistics_evidence_from(semantics, counts, forms),
        // The flat summary does not carry `date_lag_days`.
        carried_lag_days: None,
    }))
}

#[derive(serde::Deserialize)]
struct SummaryQuality {
    overall_score: Option<f64>,
    #[serde(default)]
    dimension_scores: BTreeMap<String, Option<f64>>,
    #[serde(default)]
    assessed_dimensions: Vec<String>,
    /// Absent in a summary written before 0.14, which reads as before: a
    /// component not listed as sampled is exact (#1027).
    #[serde(default)]
    exact_dimensions: Option<Vec<String>>,
    /// Absent in a summary written before dataprof recorded it, which reads
    /// as unrecorded coverage, never as "nothing was sampled".
    sampled_dimensions: Option<Vec<String>>,
    /// Sampled labels whose sampling no score reads (exact accuracy rules
    /// beside sampled outlier fences). Absent when there are none, and in a
    /// summary written before it existed, where every sampled label of a
    /// scored dimension reaches its score.
    #[serde(default)]
    diagnostic_sampled_dimensions: Vec<String>,
    // Which dimensions carry signal, read as the full document reads them:
    // a dimension's block is present, and the uniqueness facts that decide
    // its two components. The values themselves are not read here.
    #[serde(default)]
    completeness: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    consistency: Option<SummaryConsistency>,
    #[serde(default)]
    uniqueness: Option<SummaryUniqueness>,
    #[serde(default)]
    accuracy: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    timeliness: Option<SummaryTimeliness>,
    #[serde(default)]
    validity: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    precision: Option<serde::de::IgnoredAny>,
    /// Written whatever the weights since 0.13; a 0.12 summary omitted only
    /// the defaults, and earlier ones did not record them. Explicit null is
    /// malformed, as in Python's `from_dict()`.
    #[serde(default, deserialize_with = "summary_score_weights")]
    score_weights: Option<QualityScoreWeights>,
    /// Written when a score was computed over a retained sample (0.12+).
    /// Bounds outside 0..=100, reversed, or at an impossible confidence
    /// level are malformed, as in the full document's reader.
    #[serde(default, deserialize_with = "summary_score_bounds")]
    score_bounds: Option<ScoreBounds>,
}

/// The consistency facts a comparison reads.
#[derive(serde::Deserialize)]
struct SummaryConsistency {
    /// Absent in a summary written before 0.15.
    #[serde(default)]
    contributions: Option<Vec<SummaryContribution>>,
}

#[derive(serde::Deserialize)]
struct SummaryContribution {
    component: String,
}

/// Recorded score bounds, refused when they are not valid bounds.
fn summary_score_bounds<'de, D>(deserializer: D) -> Result<Option<ScoreBounds>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let bounds: Option<ScoreBounds> = serde::Deserialize::deserialize(deserializer)?;
    if bounds.as_ref().is_some_and(|bounds| !bounds.is_valid()) {
        return Err(<D::Error as serde::de::Error>::custom(
            "quality.score_bounds: intervals must lie in 0..=100 with lower <= upper, at a \
             confidence level between 0 and 1",
        ));
    }
    Ok(bounds)
}

/// The timeliness facts a comparison reads: the clock its score used.
#[derive(serde::Deserialize)]
struct SummaryTimeliness {
    /// Absent before 0.14. Explicit null is malformed.
    #[serde(default, deserialize_with = "summary_timeliness_clock")]
    clock: Option<TimelinessClock>,
}

/// Only an absent key means the summary did not record its clock.
fn summary_timeliness_clock<'de, D>(deserializer: D) -> Result<Option<TimelinessClock>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::profile_report::present_value(deserializer).map_err(|error| {
        <D::Error as serde::de::Error>::custom(format!("quality.timeliness.clock: {error}"))
    })
}

/// The uniqueness facts that decide which of its components carry signal,
/// typed as [`UniquenessMetrics`] types them.
#[derive(serde::Deserialize)]
struct SummaryUniqueness {
    #[serde(default)]
    rows_checked: usize,
    #[serde(default)]
    key_column: Option<String>,
    #[serde(default)]
    key_values_checked: Option<usize>,
    #[serde(default)]
    duplicate_rows_exact_limit: Option<usize>,
}

impl SummaryQuality {
    /// The full document's rule, once the summary records both lists: a
    /// component carrying signal that neither names is unrecorded. A summary
    /// written before 0.14 has no exact list, so nothing is unlisted and "not
    /// sampled" still reads as exact there (#1027).
    fn unlisted_components(&self) -> Vec<String> {
        match (&self.exact_dimensions, &self.sampled_dimensions) {
            (Some(exact), Some(sampled)) => {
                self.signal_metrics().unlisted_components(exact, sampled)
            }
            _ => Vec::new(),
        }
    }

    /// Metrics holding only what [`QualityMetrics::signal_components`] reads:
    /// which dimensions are present and the uniqueness facts. The values are
    /// defaults and must not be read for anything else.
    fn signal_metrics(&self) -> QualityMetrics {
        QualityMetrics {
            completeness: self
                .completeness
                .as_ref()
                .map(|_| CompletenessMetrics::default()),
            consistency: self
                .consistency
                .as_ref()
                .map(|_| ConsistencyMetrics::default()),
            uniqueness: self
                .uniqueness
                .as_ref()
                .map(|uniqueness| UniquenessMetrics {
                    rows_checked: uniqueness.rows_checked,
                    key_column: uniqueness.key_column.clone(),
                    key_values_checked: uniqueness.key_values_checked,
                    key_uniqueness: (uniqueness.key_column.is_some()
                        && uniqueness.key_values_checked != Some(0))
                    .then_some(0.0),
                    ..UniquenessMetrics::default()
                }),
            accuracy: self.accuracy.as_ref().map(|_| AccuracyMetrics::default()),
            timeliness: self
                .timeliness
                .as_ref()
                .map(|_| TimelinessMetrics::default()),
            validity: self.validity.as_ref().map(|_| ValidityMetrics::default()),
            precision: self.precision.as_ref().map(|_| PrecisionMetrics::default()),
            ..QualityMetrics::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_forms_change_covers_every_step_between_two_definitions() {
        // A baseline crosses each definition written since its own, in either
        // order of the two sides (#815).
        let change = |a, b| {
            let forward = date_forms_change(a, b);
            assert_eq!(forward, date_forms_change(b, a), "{a:?} {b:?}");
            (forward.min_text_length, forward.typed_columns)
        };
        let spaced = Some(DateForms::SpacedIsoDatetimes);
        let minute = Some(DateForms::MinuteDatetimes);
        let single = Some(DateForms::SingleDigitDates);
        assert_eq!(change(None, spaced), (20, false));
        assert_eq!(change(spaced, minute), (12, true));
        assert_eq!(change(minute, single), (8, false));
        assert_eq!(change(spaced, single), (8, true));
        assert_eq!(change(None, single), (8, true));
        assert_eq!(change(None, minute), (12, true));
        let named = Some(DateForms::MonthNameDates);
        assert_eq!(change(single, named), (10, true));
        assert_eq!(change(minute, named), (8, true));
        assert_eq!(change(spaced, named), (8, true));
        assert_eq!(change(None, named), (8, true));
    }

    fn complete() -> Sides<Evidence> {
        Sides {
            a: Evidence::Complete,
            b: Evidence::Complete,
        }
    }

    #[test]
    fn a_zero_baseline_has_an_absolute_change_and_no_relative_one() {
        let change = ScoreChange::new(Some(0.0), Some(50.0), complete());
        assert_eq!(change.abs, Some(50.0));
        assert_eq!(change.rel_pct, None);
    }

    #[test]
    fn a_change_is_rounded_to_the_serialized_precision() {
        // 80.1 - 80.0 is 0.0999... in binary; the contract states 0.1. The
        // relative change divides that same unrounded difference, as the
        // Python implementation that shipped did: 0.1249..., so 0.12.
        let change = ScoreChange::new(Some(80.0), Some(80.1), complete());
        assert_eq!(change.abs, Some(0.1));
        assert_eq!(change.rel_pct, Some(0.12));
    }

    #[test]
    fn a_missing_side_leaves_both_changes_absent() {
        for (a, b) in [(None, Some(1.0)), (Some(1.0), None), (None, None)] {
            let change = ScoreChange::new(a, b, complete());
            assert_eq!((change.abs, change.rel_pct), (None, None));
        }
    }

    #[test]
    fn a_non_finite_input_is_no_number() {
        assert_eq!(at_precision(Some(f64::NAN)), None);
        assert_eq!(at_precision(Some(f64::INFINITY)), None);
        assert_eq!(at_precision(Some(12.345)), Some(12.35));
    }

    #[test]
    fn statistic_change_rejects_malformed_exact_strings_without_defaulting() {
        let change = StatisticChange::from_extreme(
            Some(10.0),
            Some(20.0),
            Some("not-a-decimal".into()),
            Some("20".into()),
            complete(),
            true,
        );
        assert_eq!(change.delta, None);
        assert_eq!(change.rel_pct, None);
    }

    #[test]
    fn statistic_change_computes_negative_and_zero_rel_pct() {
        let neg_up =
            StatisticChange::from_extreme(Some(-10.0), Some(-5.0), None, None, complete(), true);
        assert_eq!(neg_up.delta, Some(StatisticValue::Float(5.0)));
        assert_eq!(neg_up.rel_pct, Some(50.0));

        let neg_down =
            StatisticChange::from_extreme(Some(-10.0), Some(-20.0), None, None, complete(), true);
        assert_eq!(neg_down.delta, Some(StatisticValue::Float(-10.0)));
        assert_eq!(neg_down.rel_pct, Some(-100.0));

        let from_zero =
            StatisticChange::from_extreme(Some(0.0), Some(15.0), None, None, complete(), true);
        assert_eq!(from_zero.delta, Some(StatisticValue::Float(15.0)));
        assert_eq!(from_zero.rel_pct, None);
    }

    #[test]
    fn exact_diff_handles_i128_alignment_overflow_and_wide_decimals() {
        let a = "17014118346046923173168730371588411";
        let b = "17014118346046923173168730371588410.5727";
        assert_eq!(exact_diff(a, b), Some(-0.4273));
        assert_eq!(exact_diff(b, a), Some(0.4273));
        assert_eq!(exact_diff(a, a), Some(0.0));

        // Opposite signs whose difference exceeds i128::MAX.
        let pos = "170141183460469231731687303715884105727";
        let neg = "-170141183460469231731687303715884105727";
        let wide_diff = exact_diff(neg, pos).unwrap();
        assert!((wide_diff - 3.402_823_669_209_385e38).abs() < 1e24);

        // Decimals wider than 38 digits still subtract without losing small deltas.
        let w1 = "100000000000000000000000000000000000000000000.0001";
        let w2 = "100000000000000000000000000000000000000000000.0002";
        assert_eq!(exact_diff(w1, w2), Some(0.0001));
        assert_eq!(exact_diff(w2, w1), Some(-0.0001));

        // Huge exponent separation remains bounded and finite.
        assert_eq!(exact_diff("1e-1000", "1000"), Some(1000.0));
        assert_eq!(exact_diff("1e400", "2e400"), None);
    }

    #[test]
    fn exact_extreme_uses_exact_baseline_for_rel_pct_and_wide_delta() {
        let dec128 = StatisticChange::from_extreme(
            Some(0.0001),
            Some(0.0001),
            Some("0.00006".into()),
            Some("0.00012".into()),
            complete(),
            true,
        );
        assert_eq!(dec128.delta, Some(StatisticValue::Float(0.0001)));
        assert_eq!(dec128.rel_pct, Some(100.0));

        // Rounded baseline is 0.0, but exact baseline is non-zero.
        let below_4_decimals = StatisticChange::from_extreme(
            Some(0.0),
            Some(0.0),
            Some("0.00001".into()),
            Some("0.00002".into()),
            complete(),
            true,
        );
        assert_eq!(below_4_decimals.delta, Some(StatisticValue::Float(0.0)));
        assert_eq!(below_4_decimals.rel_pct, Some(100.0));

        // Exact zero baseline leaves rel_pct absent.
        let exact_zero = StatisticChange::from_extreme(
            Some(0.0),
            Some(0.0),
            Some("0.00000".into()),
            Some("0.00002".into()),
            complete(),
            true,
        );
        assert_eq!(exact_zero.rel_pct, None);

        // Decimal256 extrema past i128 alignment keep exact delta.
        let dec256 = StatisticChange::from_extreme(
            Some(1.7014118346046924e34),
            Some(1.7014118346046924e34),
            Some("17014118346046923173168730371588411".into()),
            Some("17014118346046923173168730371588410.5727".into()),
            complete(),
            true,
        );
        assert_eq!(dec256.delta, Some(StatisticValue::Float(-0.4273)));
        assert_eq!(dec256.rel_pct, Some(0.0));
    }

    fn frame(library: DataFrameLibrary, columns_declared: Option<bool>) -> DataSource {
        DataSource::DataFrame {
            name: "df".into(),
            source_library: library,
            row_count: 1,
            column_count: 1,
            memory_bytes: None,
            columns_declared,
        }
    }

    #[test]
    fn a_frame_declares_its_columns_as_it_recorded() {
        let python = || DataFrameLibrary::Custom("python".into());
        assert!(declares_schema(&frame(python(), Some(true))));
        assert!(!declares_schema(&frame(python(), Some(false))));
        assert!(!declares_schema(&frame(
            DataFrameLibrary::Pandas,
            Some(false)
        )));
        // Reports from before 0.15: only "python" may be a list of records.
        assert!(declares_schema(&frame(DataFrameLibrary::Pandas, None)));
        assert!(!declares_schema(&frame(python(), None)));
    }

    #[test]
    fn a_frame_summary_declares_its_columns_only_when_it_says_so() {
        for (recorded, declared) in [(Some(true), true), (Some(false), false), (None, false)] {
            let mut summary = serde_json::json!({
                "source": "df",
                "source_type": "dataframe",
                "execution": {},
                "columns": [],
                "quality": null,
            });
            if let Some(recorded) = recorded {
                summary["columns_declared"] = recorded.into();
            }
            let side = ReportSide::from_summary_json(&summary.to_string()).unwrap();
            assert_eq!(side.schema_declared, declared, "{recorded:?}");
        }
    }

    #[test]
    fn column_side_preserves_date_stats_malformed_and_summary_absence() {
        use crate::ReportAssembler;
        use dataprof_core::{DateStatistics, DateTimeStats, ExecutionMetadata};

        let make_col = |name: &str, total: usize, nulls: usize, stats: ColumnStats| ColumnProfile {
            name: name.into(),
            data_type: DataType::Date,
            null_count: nulls,
            total_count: total,
            unique_count: None,
            unique_count_is_approximate: None,
            fingerprint: None,
            unique_count_lower_bound: None,
            invalid_count: None,
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            pattern_values_checked: None,
            native_type: None,
            stats,
            patterns: None,
        };

        let mut dt = DateTimeStats::empty();
        dt.max_datetime = "2026-06-15".into();
        dt.slash_date_order = Some(SlashDateOrder::DayFirst);
        let valid_col = make_col("d", 10, 0, ColumnStats::DateTime(dt));

        let mut malformed_dt = DateTimeStats::empty();
        malformed_dt.max_datetime = "not-a-date".into();
        let malformed_col = make_col("bad", 1, 0, ColumnStats::DateTime(malformed_dt));

        let empty_col = make_col("empty", 2, 2, ColumnStats::DateTime(DateTimeStats::empty()));

        let report = ReportAssembler::new(
            DataSource::File {
                path: "test.csv".into(),
                format: FileFormat::Csv,
                size_bytes: 0,
                modified_at: None,
                parquet_metadata: None,
                csv_metadata: None,
            },
            ExecutionMetadata::new(10, 3, 1),
        )
        .columns(vec![valid_col, malformed_col, empty_col])
        .build();

        let reloaded: ProfileReport =
            serde_json::from_str(&serde_json::to_string(&report).unwrap()).unwrap();
        let side = ReportSide::from_report(&reloaded);
        let cols: BTreeMap<_, _> = side
            .columns()
            .iter()
            .map(|c| (c.name.as_str(), c))
            .collect();

        assert_eq!(
            cols["d"].date_stats,
            Some(DateColumnStats {
                max_datetime: Some(chrono::NaiveDate::from_ymd_opt(2026, 6, 15).unwrap()),
                malformed: false,
                slash_date_order: Some(SlashDateOrder::DayFirst),
                statistics_evidence: Evidence::Complete,
                carried_lag_days: None,
            })
        );
        assert_eq!(
            cols["bad"].date_stats,
            Some(DateColumnStats {
                max_datetime: None,
                malformed: true,
                slash_date_order: None,
                statistics_evidence: Evidence::Complete,
                carried_lag_days: None,
            })
        );
        assert_eq!(
            cols["empty"].date_stats,
            Some(DateColumnStats {
                max_datetime: None,
                malformed: false,
                slash_date_order: None,
                statistics_evidence: Evidence::Complete,
                carried_lag_days: None,
            })
        );

        // Pre-date_statistics report with sampled classification reports QualitySampled.
        let mut legacy = reloaded.clone();
        if let Some(semantics) = legacy.metric_semantics.as_mut() {
            assert_eq!(semantics.date_statistics, Some(DateStatistics::EveryValue));
            semantics.date_statistics = None;
            semantics.value_facts = None;
        }
        legacy.column_profiles[0].total_count = 20_000;
        legacy.column_profiles[0].type_homogeneity = Some(TypeHomogeneity {
            date: 10_000,
            ..TypeHomogeneity::default()
        });
        let legacy_side = ReportSide::from_report(&legacy);
        assert_eq!(
            legacy_side.columns()[0]
                .date_stats
                .as_ref()
                .unwrap()
                .statistics_evidence,
            Evidence::Incomplete {
                reason: EvidenceGap::QualitySampled,
            }
        );

        // Current flat summary preserves valid, malformed, and empty date_stats alike.
        let summary_json = report.summary_json().unwrap();
        let summary_side = ReportSide::from_summary_json(&summary_json).unwrap();
        let summary_cols: BTreeMap<_, _> = summary_side
            .columns()
            .iter()
            .map(|c| (c.name.as_str(), c))
            .collect();
        assert_eq!(summary_cols["d"].date_stats, cols["d"].date_stats);
        assert_eq!(summary_cols["bad"].date_stats, cols["bad"].date_stats);
        assert_eq!(summary_cols["empty"].date_stats, cols["empty"].date_stats);

        // An older flat summary without `stats` leaves date_stats as None.
        let mut legacy_summary: serde_json::Value = serde_json::from_str(&summary_json).unwrap();
        for column in legacy_summary["columns"].as_array_mut().unwrap() {
            column.as_object_mut().unwrap().remove("stats");
        }
        let legacy_summary_side =
            ReportSide::from_summary_json(&legacy_summary.to_string()).unwrap();
        assert!(
            legacy_summary_side
                .columns()
                .iter()
                .all(|c| c.date_stats.is_none())
        );
    }
}
