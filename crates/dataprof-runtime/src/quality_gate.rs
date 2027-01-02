//! Declarative quality gates over a [`ProfileReport`].
//!
//! A pipeline that wants to stop on a bad extract has to turn a report into a
//! decision. Doing that by hand means re-deciding, at every call site, what an
//! absent metric means, whether a sampled scan can answer a question about the
//! whole source, and which number belongs in the log line. This module makes
//! that decision data: a [`QualityPolicy`] states the requirements and
//! [`QualityPolicy::evaluate`] returns a [`GateResult`] describing what was
//! checked and what happened.
//!
//! Evaluation never exits the process, prints, or mutates the report.
//!
//! # Verdicts and evidence
//!
//! The verdict is three-valued, because a decision and the evidence behind it
//! are separate facts. A requirement about the full source cannot be *passed*
//! by a truncated or sampled scan: nothing was observed that rules the failure
//! out. It can still be *failed* by one, when the scan witnessed a violation
//! that more scanning cannot retract. So:
//!
//! - [`Verdict::Fail`] — at least one requirement was conclusively violated.
//! - [`Verdict::Inconclusive`] — nothing was violated, and at least one
//!   requirement could not be evaluated (a metric was not analyzed, a column
//!   was not profiled, the evidence does not reach as far as the requirement).
//! - [`Verdict::Pass`] — every applicable requirement was evaluated and met.
//!
//! `Fail` wins over `Inconclusive`: a witnessed violation is a decision.
//!
//! [`PolicyScope::Observed`] limits requirements to the population measured.
//! Under either scope, an estimated count leaves a count check unevaluated.
//!
//! # Baseline-relative rules
//!
//! When the caller explicitly expects a missing baseline,
//! [`QualityPolicy::evaluate_first_run`] records change rules as
//! [`CheckStatus::NotApplicable`] and decides the verdict from absolute rules.
//!
//! [`QualityPolicy::evaluate_against`] also reads a saved baseline, through the
//! [`ReportDelta`] between it and the report, and evaluates rules about change:
//! how far the overall score or a dimension score may drop, and how far a
//! column's null percentage may rise, in points, how far a column's null
//! count may rise, in nulls (#1346), how far a column's distinct count may
//! fall, in percent of the baseline's (#1026), how far a numeric column's mean
//! may move either way, in percent of the baseline's (#1703), and how far
//! the row count may fall or grow, in percent of the baseline's (#1291). A
//! relative count limit is compared on exact counts using the shortest
//! decimal form of the threshold. The reported percentage change is rounded
//! to two decimals. A change is decided only when both sides measured the same
//! thing the same way. Otherwise the rule is left unevaluated, naming what differs:
//!
//! - for the validity score, and for the overall score when validity is
//!   assessed on one side only, pattern detection run on one side only
//!   ([`NotEvaluated::SettingChanged`] on `metric_packs`): validity scores
//!   the detected patterns. This names the cause ahead of the reasons below
//!   that name its effect, and needs both sides to record their packs;
//! - a value the baseline does not carry ([`NotEvaluated::NotInBaseline`]);
//! - for a distinct count, an estimate on either side, or a count either
//!   side did not record as exact ([`NotEvaluated::ApproximateCount`]);
//! - for a mean, a baseline mean of zero, which no percentage measures a
//!   change from ([`NotEvaluated::ZeroBaseline`]);
//! - for a score, a different column set
//!   ([`NotEvaluated::SchemaChanged`]). A score has the columns as its
//!   subject, so a column that appeared or vanished changes what is
//!   measured, not how good it is. A
//!   column's own rules stay decisive, and a new column has no baseline rule
//!   until a policy names it. The row count rules are decided on any column
//!   set, since rows are counted the same way whatever the columns are;
//! - for the overall score, a different set of assessed dimensions
//!   ([`NotEvaluated::DimensionsChanged`]), since it averages those;
//! - a measurement definition the rule depends on that the two sides do not
//!   both record identically ([`NotEvaluated::DefinitionNotComparable`]);
//! - a setting that moves the score on unchanged data, such as the score
//!   weights or a semantic hint, that differs or that either side did not
//!   record ([`NotEvaluated::SettingChanged`],
//!   [`NotEvaluated::SettingUnrecorded`]). The declared temporal pairs are
//!   compared as pairs when both sides record them (0.14+), and otherwise
//!   agree only when neither side declared any. The timeliness clock is such
//!   a setting too: two
//!   reports measured against different reference dates are comparable only
//!   when the policy declares a rolling clock
//!   ([`QualityPolicy::timeliness_clock`]);
//! - under [`PolicyScope::FullSource`], evidence on either side that does not
//!   cover the whole source. The row count rules are the exception: a scan
//!   that stopped early read a lower bound of its source's rows, so it still
//!   settles the outcome that more rows could not reverse, as
//!   [`QualityPolicy::min_rows`] does (see
//!   [`QualityPolicy::max_row_count_drop`]). A score drop rule reads a score
//!   computed over a retained sample of a fully read source as its recorded
//!   whole-source interval, as the minimum score rules do, and decides when
//!   the change those intervals allow lies wholly on one side of the
//!   allowance (see [`QualityPolicy::max_quality_score_drop`]).
//!
//! A schema change from the baseline is reported as a [`Diagnostic`] in the
//! result's `baseline.diagnostics`, whatever the policy states: a column added,
//! removed, retyped while holding values on both sides, or holding only nulls
//! where the baseline had values. A diagnostic is a warning, never a fourth
//! verdict, and does not move the verdict.
//!
//! [`QualityPolicy::forbid_value_changes`] checks named columns against their
//! baseline fingerprints. It detects accidental value changes, including
//! changes in multiplicity or null counts. A producer can craft rows to
//! evade this check. Missing or incomparable fingerprints leave it unevaluated.
//!
//! [`QualityPolicy::max_unchanged_days`] is the opposite rule, over the whole
//! content: it fails a source expected to refresh that has not.
//!
//! Rules about the column set decide on whether a column is there.
//! [`QualityPolicy::require_columns`] names columns the report must have;
//! [`QualityPolicy::exact_columns`] states the exact set of columns the source
//! must have without a baseline (failing on missing and extra columns, order
//! ignored); [`QualityPolicy::forbid_removed_columns`] requires every baseline
//! column, and [`QualityPolicy::forbid_added_columns`] allows no column the
//! baseline lacked. A missing column fails such a rule only when the side
//! without it shows its source lacks it: that side recorded its column
//! selection, the selection included the column, and its column set covers the
//! whole source.
//! A source that declares its columns up front (a CSV header, a Parquet
//! schema, a DataFrame, a query result) covers it however few rows were read;
//! for JSON, JSONL and a list of records the columns are the keys of the records read,
//! so only a scan of every record does. Otherwise the rule is unevaluated:
//! [`NotEvaluated::SettingChanged`] or [`NotEvaluated::SettingUnrecorded`] on
//! the setting `columns`, [`NotEvaluated::ColumnNotProfiled`] for a required
//! column the run did not select, or [`NotEvaluated::EvidenceIncomplete`].
//!
//! A rule over every column still leaves one check, naming no column, when it
//! has no column to look at (#1473). A null rule on a report without columns is
//! [`NotEvaluated::NotAssessed`], or [`NotEvaluated::EvidenceIncomplete`] when
//! the scan left part of the source out; a change rule on two reports that
//! share no column is one of those or [`NotEvaluated::NotInBaseline`]. A
//! baseline without columns leaves `forbid_removed_columns`
//! [`NotEvaluated::NotInBaseline`]. A report whose source has no columns meets
//! `forbid_added_columns`, since none was added.
//!
//! # Unique columns
//!
//! [`QualityPolicy::unique_columns`] fails a column whose non-null values
//! repeat, such as a reused business key (#904). It reads the column's exact
//! distinct count against its non-null values, so a repeat the scan witnessed
//! fails whatever the scan missed, and none passes under
//! [`PolicyScope::FullSource`] only on a scan that covered the source. An
//! estimated distinct count settles neither direction
//! ([`NotEvaluated::ApproximateCount`]).
//! [`QualityPolicy::unique_keys`] evaluates ordered column groups from
//! `composite_keys`. A repeat that survives every possible slash-date reading
//! fails even with an incomplete scan or a bounded count. Passing requires an exact count, and under
//! [`PolicyScope::FullSource`] a scan that covered the source.
//!
//! # Freshness
//!
//! [`QualityPolicy::max_date_age`] fails a column whose newest date lies too
//! many days before the timeliness reference date the report recorded
//! (#1290): a feed that stopped moving keeps passing every rule above, since
//! the same rows keep their counts, nulls and scores. A newest date read on
//! part of a source can only be overtaken by a newer one, so a fresh date
//! passes on any scan of a column whose source declared a date type. A
//! column typed from text passes only on a scan that read every row, since
//! rows left unread could type it as text (#1333). A stale one fails only
//! when the values behind it cover the column, which a report computing its
//! date statistics over every value read does on a complete scan (#1297).
//! Slash dates are the exception:
//! their day and month order is decided from the values read, so a fresh one
//! read on part of a column passes only once that order cannot change.
//!
//! [`QualityPolicy::max_date_gap`] fails a column whose dates hold a hole
//! inside their range (#1300): a daily file that lost a period from its
//! middle keeps its newest date and most of its rows. The values that were
//! not read can fill a hole the read ones show, or open one at the edge of
//! the range, so under [`PolicyScope::FullSource`] the rule decides only on a
//! scan that covered the column.
//!
//! # Value bounds
//!
//! [`QualityPolicy::min_value`] and [`QualityPolicy::max_value`] bound a
//! numeric column's reported minimum and maximum (#908). Bounds are inclusive.
//! A value read outside the bound fails under either scope and on any
//! evidence: unread rows cannot undo a value already witnessed. A value within
//! the bound passes on a complete scan or under [`PolicyScope::Observed`] only
//! when `invalid_count` is `Some(0)`: if non-null values failed to parse as
//! numbers and were excluded from the numeric statistics (or the report did
//! not record `invalid_count`), a bound within the parsed extremes is
//! [`NotEvaluated::NotAssessed`] under either scope (#1514). Otherwise it is
//! [`NotEvaluated::EvidenceIncomplete`] under [`PolicyScope::FullSource`]
//! when the scan left rows out. Integer and decimal columns carrying exact
//! order statistics compare their exact string against the bound without
//! rounding through `f64`; float columns compare at the 4-decimal precision
//! the report serializes (`round_4`), so live and saved-and-loaded reports
//! agree. Dates are out of scope here (`max_date_age` and `max_date_gap` cover
//! date columns).
//!
//! # Invalid values
//!
//! [`QualityPolicy::max_invalid_percentage`] bounds the share (0..=100%) of a
//! column's non-null values that did not parse as its type, read from
//! `invalid_count` (#1514). A column whose `invalid_count` is `None` (not
//! analyzed: statistics skipped, or a non-numeric/non-date column) is
//! [`NotEvaluated::NotAssessed`], never a pass; `Some(0)` over non-null values
//! passes. Like [`QualityPolicy::max_null_percentage`], the share is compared
//! at 2-decimal precision and under [`PolicyScope::FullSource`] requires a
//! complete scan. [`QualityPolicy::max_invalid_count`] bounds the exact count
//! instead, so `max_invalid_count(column, 0)` states "every value parsed" at
//! any row count. Unlike a null count, an invalid-value count depends on the
//! type inferred from the rows read, and more rows can change that type, so
//! under [`PolicyScope::FullSource`] an incomplete scan leaves both rules
//! [`NotEvaluated::EvidenceIncomplete`]. A recorded count above the column's
//! non-null values is inconsistent and [`NotEvaluated::NotAssessed`].
//!
//! # Column types
//!
//! [`QualityPolicy::column_type`] checks a named column's reported [`DataType`]
//! against a declared contract (#1025), needing no baseline. A declared
//! [`DataType::String`] also accepts [`DataType::Identifier`],
//! the type every non-nested column named in `identifier_columns` gets
//! whatever its values (an `int64` column included); a declared
//! [`DataType::Identifier`] requires [`DataType::Identifier`] exactly. An
//! absent column is [`NotEvaluated::ColumnNotProfiled`], and a column with no
//! non-null values (all null or zero rows) is [`NotEvaluated::NotAssessed`]
//! because it establishes no type.
//!
//! Under [`PolicyScope::FullSource`], a column whose source declared a fixed
//! non-text type ([`NativeType::declares_fixed_type`]) decides on any scan
//! because unread rows cannot change its type. A column inferred from text
//! decides only when every row was read (and, on reports written before 0.15,
//! classified without sampling), and is [`NotEvaluated::EvidenceIncomplete`]
//! otherwise, for both match and mismatch. Under [`PolicyScope::Observed`], the
//! rule decides on what was read.
//!
//! # Forbidden findings
//!
//! [`QualityPolicy::forbid_findings`] turns a findings code into a rule: the
//! report must hold no finding with it (#1066). The findings are derived as
//! [`ProfileReport::findings`] derives them, and a failed check carries them,
//! column and evidence included. How far a partial scan answers the rule
//! under [`PolicyScope::FullSource`] depends on what the finding is about:
//!
//! - how the source was read (`partial_scan`, `delimiter_ambiguous`,
//!   `header_not_split`, `nested_records`): decided whatever the scan covered,
//!   except `nested_records` on a JSON document left unread under a zero cap;
//! - something rows witness (`duplicate_rows`, `key_duplicates`, `ragged_rows`,
//!   `records_skipped`, `unterminated_quote`): a finding fails, and no finding
//!   passes only a scan that covered the source, as with `max_duplicate_rows`;
//! - a date witness (`future_dates`, `temporal_order_violations`): a finding
//!   fails a partial scan if it holds under every possible slash-date reading;
//! - a share of a column's values (`null_heavy`, `all_null`,
//!   `constant_column`, `mixed_types`, `locale_numbers`, `sensitive_pattern`):
//!   decided only on a scan that covered the source, as with the score rules.
//!   `sensitive_pattern` reads patterns, counted over every value read
//!   (#1444); where a column's `pattern_values_checked` falls short of its
//!   non-null values it stays `quality_sampled` (#1399).
//!   `mixed_types` and `locale_numbers` read lexical forms
//!   counted over every value read (#788), except on a report written before
//!   0.15, which classified the same retained sample.
//!
//! A findings rule that could not look at all of the report and found nothing
//! leaves the check [`NotEvaluated::FindingNotEvaluated`], carrying the
//! rule's own reasons.
//!
//! # Example
//!
//! ```no_run
//! use dataprof_runtime::{ProfileReport, QualityPolicy, Verdict};
//!
//! fn gate(report: &ProfileReport) -> Result<bool, Box<dyn std::error::Error>> {
//!     let result = QualityPolicy::new()
//!         .min_quality_score(90.0)
//!         .max_null_count("customer_id", 0)
//!         .max_null_percentage_any(20.0)
//!         .require_quality()
//!         .evaluate(report)?;
//!
//!     if result.verdict != Verdict::Pass {
//!         for violation in result.violations() {
//!             eprintln!("{}: {}", violation.code, violation.message);
//!         }
//!     }
//!     Ok(result.passed())
//! }
//! ```

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;

use dataprof_core::serde_helpers::rounded_2;
use dataprof_core::{
    ColumnProfile, ColumnStats, DataType, DateStatistics, ExecutionMetadata, MetricPack,
    NativeType, QualityDimension, SemanticHintKind, SlashDateOrder, ValueFacts,
};
use dataprof_metrics::{
    ContributionRuleValue, QualityAssessment, QualityContribution, ScoreBounds, ScoreInterval,
    TimelinessClock, TimelinessClockMode,
};
use serde::Serialize;

use crate::findings::{
    Finding, FindingCode, FindingPolicy, FindingsInput, FindingsResult, NotEvaluatedReason,
    UnevaluatedRule, retained_sample_left_values_out,
};
use crate::profile_report::{
    ColumnSelection, MetricSemantics, ProfileReport, QualityAnalysisStatus, ReportGenerator,
    SourceIdentity, schema_document,
};
use crate::report_delta::{
    ColumnSide, ConfigurationComparison, RecordedHints, ReportDelta, ReportPair, ReportSide,
    SchemaChange, ScoreChange, Sides, date_forms_change, fingerprint_definition, rel_pct_of,
};

pub use groups::GroupPolicy;
use groups::{GroupBaseline, groups_unavailable_message};

/// Version of the serialized [`GateResult`] document.
///
/// Independent of the package version and of `REPORT_SCHEMA_VERSION`. It
/// changes when a change to the document is not additive; new check codes,
/// reasons and optional fields keep it. A document without the field was
/// written before 0.15.
pub const GATE_RESULT_SCHEMA_VERSION: u32 = 1;

/// Scores and percentages in a report live on a 0..=100 scale, and so do the
/// thresholds compared against them.
const PERCENTAGE_MAX: f64 = 100.0;

/// A policy that cannot be evaluated as written.
///
/// Raised before any requirement is checked: an unsatisfiable threshold is a
/// configuration mistake, and reporting it as a failed gate would blame the
/// data for it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PolicyError {
    /// A threshold on the 0..=100 percentage scale fell outside it, or was not
    /// a finite number. Quality scores and null percentages are percentages,
    /// not 0..1 ratios. A row count growth threshold has no upper end, so for
    /// [`CheckCode::MaxRowCountGrowth`] only a negative or non-finite value
    /// is out of range. For [`CheckCode::MinValue`] and [`CheckCode::MaxValue`],
    /// any finite number is valid and only a non-finite bound is rejected.
    #[non_exhaustive]
    ThresholdOutOfRange {
        /// The requirement that carried it.
        code: CheckCode,
        /// The column or dimension the requirement names, when it names one.
        subject: Option<String>,
        /// The value as supplied.
        value: f64,
    },
    /// `min_value` exceeds `max_value` on the same column, so no value can
    /// satisfy both bounds.
    #[non_exhaustive]
    InvalidValueBounds {
        /// The column whose bounds conflict.
        column: String,
        /// The minimum bound.
        min: f64,
        /// The maximum bound.
        max: f64,
    },
    /// A whole-number value bound whose shortest decimal form is another
    /// integer, such as `2^60` (`1152921504606846976`), which prints as
    /// `1152921504606847000`. The gate compares exact extremes against the
    /// shortest form, so this bound would be read as a different number.
    #[non_exhaustive]
    AmbiguousValueBound {
        /// [`CheckCode::MinValue`] or [`CheckCode::MaxValue`].
        code: CheckCode,
        /// The column the bound is on.
        column: String,
        /// The bound as supplied.
        value: f64,
    },
    /// A key group is empty or names a column more than once.
    InvalidUniqueKey(Vec<String>),
    /// `exact_columns` listed no columns.
    EmptyExactColumns,
    /// A rule about the whole table stands inside [`QualityPolicy::groups`],
    /// where a group has nothing for it to read.
    #[non_exhaustive]
    NotAGroupRule {
        /// The policy key of the rule.
        rule: &'static str,
    },
    /// The same group key appears in both `exclude` and `overrides` (#1698).
    #[non_exhaustive]
    GroupKeyConflict {
        /// The group key as written.
        key: String,
    },
    /// Two entries in `groups.overrides` name the same group key (#1698).
    #[non_exhaustive]
    DuplicateGroupOverride {
        /// The group key as written.
        key: String,
    },
    /// An entry in `groups.overrides` states no rules (#1698).
    #[non_exhaustive]
    EmptyGroupOverride {
        /// The group key as written.
        key: String,
    },
    /// `groups.exclude` was set without any shared group rules or
    /// `forbid_removed` to exclude from (#1698).
    ExcludeWithoutGroupRules,
    /// The policy states no requirement at all. An empty policy passes every
    /// report, which is never what a gate is for.
    NoRequirements,
    /// The policy states a rule about change, and was evaluated without a
    /// baseline to measure the change from. Use
    /// [`QualityPolicy::evaluate_against`].
    BaselineRequired,
}

impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ThresholdOutOfRange {
                code,
                subject,
                value,
            } => {
                write!(f, "{code} threshold ")?;
                if let Some(subject) = subject {
                    write!(f, "for `{subject}` ")?;
                }
                if matches!(
                    *code,
                    CheckCode::MaxRowCountGrowth | CheckCode::MaxMeanChange
                ) {
                    write!(f, "must be a percentage of at least 0, got {value}")
                } else if matches!(*code, CheckCode::MinValue | CheckCode::MaxValue) {
                    write!(f, "must be a finite number, got {value}")
                } else {
                    write!(
                        f,
                        "must be a percentage between 0 and {PERCENTAGE_MAX}, got {value}"
                    )
                }
            }
            Self::InvalidValueBounds { column, min, max } => {
                write!(
                    f,
                    "value bounds for `{column}` cannot be satisfied: min_value ({min}) exceeds max_value ({max})"
                )
            }
            Self::AmbiguousValueBound {
                code,
                column,
                value,
            } => {
                write!(
                    f,
                    "{code} threshold for `{column}` is the integer {exact}, which the gate \
                     compares as its shortest decimal form {value}; {FEWER_DIGITS}",
                    exact = *value as i128
                )
            }
            Self::InvalidUniqueKey(columns) => {
                write!(
                    f,
                    "unique key {columns:?} must be nonempty with distinct columns"
                )
            }
            Self::EmptyExactColumns => {
                write!(f, "exact_columns must list at least one column name")
            }
            Self::NotAGroupRule { rule } => write!(
                f,
                "{rule} is about the whole table and cannot be applied to each group; state it \
                 outside groups"
            ),
            Self::GroupKeyConflict { key } => write!(
                f,
                "groups: {key} cannot appear in both groups.exclude and groups.overrides"
            ),
            Self::DuplicateGroupOverride { key } => {
                write!(f, "groups.overrides lists {key} more than once")
            }
            Self::EmptyGroupOverride { key } => {
                write!(f, "groups.overrides for {key} must state at least one rule")
            }
            Self::ExcludeWithoutGroupRules => write!(
                f,
                "groups.exclude has no group rules or forbid_removed to exclude from"
            ),
            Self::NoRequirements => write!(
                f,
                "policy states no requirement; a gate must check something"
            ),
            Self::BaselineRequired => write!(
                f,
                "policy states a rule about change, which needs a baseline report to compare \
                 against"
            ),
        }
    }
}

impl std::error::Error for PolicyError {}

/// How a rule about change reads the timeliness clocks of the two reports
/// (#1024).
///
/// The timeliness score counts dates later than a reference date and dates
/// older than a maximum age before it, so the same data scores differently
/// against another date. Every report records its clock, and the policy
/// states which difference between two clocks still measures the same thing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TimelinessClockRule {
    /// Both reports must record the same reference date, time zone and
    /// maximum age. The default, and what a pipeline that passes a fixed
    /// `reference_date` to every run wants.
    #[default]
    Fixed,
    /// Each report measures against its own run date: when both read a
    /// rolling clock, in the same time zone and with the same maximum age,
    /// their reference dates may differ and the scores are compared as
    /// measured. A fixed clock on either side still needs the same date on
    /// both.
    Rolling,
}

impl fmt::Display for TimelinessClockRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fixed => write!(f, "fixed"),
            Self::Rolling => write!(f, "rolling"),
        }
    }
}

impl std::str::FromStr for TimelinessClockRule {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "fixed" => Ok(Self::Fixed),
            "rolling" => Ok(Self::Rolling),
            _ => Err(format!(
                "Unknown timeliness clock: {s}. Valid clocks: fixed, rolling"
            )),
        }
    }
}

/// What the requirements in a policy are statements about.
///
/// A profiler reads what it is given. Whether that supports a claim about the
/// whole source depends on what is being claimed, so the policy says which
/// question it asks rather than letting the evaluator guess.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PolicyScope {
    /// The entire source. A requirement is evaluated only when the evidence
    /// covers it, or when the observed data already witnesses a violation that
    /// further scanning cannot retract.
    #[default]
    FullSource,
    /// The population measured by the metric, such as the scanned rows, the
    /// retained quality sample, or the profiled columns. An estimated count
    /// leaves a count check unevaluated under either scope.
    Observed,
}

impl fmt::Display for PolicyScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FullSource => write!(f, "full_source"),
            Self::Observed => write!(f, "observed"),
        }
    }
}

impl std::str::FromStr for PolicyScope {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "full_source" => Ok(Self::FullSource),
            "observed" => Ok(Self::Observed),
            _ => Err(format!(
                "Unknown policy scope: {s}. Valid scopes: full_source, observed"
            )),
        }
    }
}

/// Why the data behind a number falls short of the whole source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EvidenceGap {
    /// Profiling stopped before the source was exhausted.
    Truncated,
    /// Rows were sampled rather than all read.
    Sampled,
    /// Records were skipped because they could not be turned into rows.
    RecordsSkipped,
    /// Every row was scanned, but this metric was computed from a retained
    /// sample of them.
    QualitySampled,
    /// The report does not record how its numbers were obtained: which quality
    /// components were sampled, or, in a flat summary from an older release,
    /// whether the scan read the whole source. Only reachable for a report
    /// read back from a document written before dataprof recorded it; a
    /// profiling run always records it. Unknown coverage is not full
    /// coverage, so a full-source requirement is left unevaluated.
    CoverageUnrecorded,
}

impl fmt::Display for EvidenceGap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => write!(f, "truncated"),
            Self::Sampled => write!(f, "sampled"),
            Self::RecordsSkipped => write!(f, "records_skipped"),
            Self::QualitySampled => write!(f, "quality_sampled"),
            Self::CoverageUnrecorded => write!(f, "coverage_unrecorded"),
        }
    }
}

/// Whether the data behind a number covers the whole source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "coverage", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Evidence {
    /// Every row of the source is behind the number.
    Complete,
    /// Some of the source is not, for this reason.
    #[non_exhaustive]
    Incomplete {
        /// The gap between what was read and the whole source.
        reason: EvidenceGap,
    },
}

impl Evidence {
    /// True when the whole source is behind the number.
    pub fn is_complete(self) -> bool {
        matches!(self, Self::Complete)
    }

    /// The gap, when there is one.
    pub fn gap(self) -> Option<EvidenceGap> {
        match self {
            Self::Complete => None,
            Self::Incomplete { reason } => Some(reason),
        }
    }

    /// The weaker of two evidence statements: a number is only as complete as
    /// the least complete input behind it. The left-hand gap wins a tie, so
    /// the scan's gap is named ahead of the quality sample's.
    pub(crate) fn and(self, other: Self) -> Self {
        match self {
            Self::Complete => other,
            incomplete => incomplete,
        }
    }
}

/// Stable identifier for the requirement a check came from.
///
/// Part of the serialized contract: a CI system matches on these, so they do
/// not change when the prose does.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CheckCode {
    /// The scan must have read at least the threshold's number of rows.
    MinRows,
    /// The overall quality score must be at least the threshold.
    MinQualityScore,
    /// One ISO 25012 dimension score must be at least the threshold.
    MinDimensionScore,
    /// A column's null percentage must be at most the threshold.
    MaxNullPercentage,
    /// A column's null count must be at most the threshold.
    MaxNullCount,
    /// A column's invalid-value percentage (of non-null values) must be at
    /// most the threshold.
    MaxInvalidPercentage,
    /// A column's invalid-value count (non-null values that did not parse as
    /// its type) must be at most the threshold.
    MaxInvalidCount,
    /// The duplicate-row count must be at most the threshold.
    MaxDuplicateRows,
    /// No non-null value of a column may occur more than once.
    UniqueColumn,
    /// No key tuple with a non-null cell may occur more than once.
    UniqueKey,
    /// A column's newest date may lie at most the threshold's number of days
    /// before the timeliness reference date.
    MaxDateAge,
    /// The largest gap between a column's consecutive distinct days may be
    /// at most the threshold's number of days.
    MaxDateGap,
    /// A numeric column's minimum value must be at least the threshold.
    MinValue,
    /// A numeric column's maximum value must be at most the threshold.
    MaxValue,
    /// A column's inferred type must match the declared type.
    ColumnType,
    /// Every non-null value of a column must belong to the allowed set (#1067).
    AllowedValues,
    /// A metric must have been analyzed at all.
    RequireMetric,
    /// The overall quality score may drop at most the threshold's number of
    /// points below the baseline's.
    MaxQualityScoreDrop,
    /// One dimension score may drop at most the threshold's number of points
    /// below the baseline's.
    MaxDimensionScoreDrop,
    /// The row count may fall at most the threshold's percentage of the
    /// baseline's.
    MaxRowCountDrop,
    /// The row count may grow at most the threshold's percentage of the
    /// baseline's.
    MaxRowCountGrowth,
    /// A column's null percentage may rise at most the threshold's number of
    /// points above the baseline's.
    MaxNullPercentageIncrease,
    /// A column's null count may rise at most the threshold's number of nulls
    /// above the baseline's.
    MaxNullCountIncrease,
    /// The canonical values of a named column must match the baseline.
    ForbidValueChanges,
    /// No non-null value absent from the baseline may appear in a named column (#1067).
    ForbidNewValues,
    /// A date column's newest date must not move earlier than the baseline's.
    ForbidDateRegression,
    /// No new text date format may appear in a named column (0.17+).
    ForbidDateFormatChanges,
    /// A date column's lag behind the timeliness reference date may exceed the
    /// baseline's carried lag by at most the threshold's number of days.
    MaxDateLagIncrease,
    /// The source's content may stay the same for at most the threshold's
    /// number of days since it was first seen.
    MaxUnchangedDays,
    /// A column's distinct count may fall at most the threshold's percentage
    /// of the baseline's, unless its distinct share of non-null values held.
    MaxDistinctDrop,
    /// A numeric column's mean may move, either way, at most the threshold's
    /// percentage of the baseline's mean.
    MaxMeanChange,
    /// A named column must be profiled.
    RequireColumn,
    /// The source's column set must match the declared columns exactly (#1675).
    ExactColumns,
    /// A column the baseline profiled must still be profiled.
    ForbidRemovedColumn,
    /// A column the report profiled must be one the baseline profiled.
    ForbidAddedColumn,
    /// The report must hold no finding with the named code.
    ForbidFinding,
    /// Every group must be listed, so that the rules applied to each group
    /// were applied to all of them (#1154).
    GroupsListed,
    /// A named group must be in the source (#1154).
    RequireGroup,
    /// A group the baseline listed must still be in the source (#1154).
    ForbidRemovedGroup,
    /// A group named in `exclude` was left out of the per-group rules (#1698).
    ExcludeGroup,
    /// A group named in `overrides` had no rows, conflicted with another entry,
    /// or could not be checked (#1698).
    OverrideGroup,
}

impl fmt::Display for CheckCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MinRows => write!(f, "min_rows"),
            Self::MinQualityScore => write!(f, "min_quality_score"),
            Self::MinDimensionScore => write!(f, "min_dimension_score"),
            Self::MaxNullPercentage => write!(f, "max_null_percentage"),
            Self::MaxNullCount => write!(f, "max_null_count"),
            Self::MaxInvalidPercentage => write!(f, "max_invalid_percentage"),
            Self::MaxInvalidCount => write!(f, "max_invalid_count"),
            Self::MaxDuplicateRows => write!(f, "max_duplicate_rows"),
            Self::UniqueColumn => write!(f, "unique_column"),
            Self::UniqueKey => write!(f, "unique_key"),
            Self::MaxDateAge => write!(f, "max_date_age"),
            Self::MaxDateGap => write!(f, "max_date_gap"),
            Self::MinValue => write!(f, "min_value"),
            Self::MaxValue => write!(f, "max_value"),
            Self::ColumnType => write!(f, "column_type"),
            Self::AllowedValues => write!(f, "allowed_values"),
            Self::RequireMetric => write!(f, "require_metric"),
            Self::MaxQualityScoreDrop => write!(f, "max_quality_score_drop"),
            Self::MaxDimensionScoreDrop => write!(f, "max_dimension_score_drop"),
            Self::MaxRowCountDrop => write!(f, "max_row_count_drop"),
            Self::MaxRowCountGrowth => write!(f, "max_row_count_growth"),
            Self::MaxNullPercentageIncrease => write!(f, "max_null_percentage_increase"),
            Self::MaxNullCountIncrease => write!(f, "max_null_count_increase"),
            Self::ForbidValueChanges => write!(f, "forbid_value_changes"),
            Self::ForbidNewValues => write!(f, "forbid_new_values"),
            Self::ForbidDateRegression => write!(f, "forbid_date_regression"),
            Self::ForbidDateFormatChanges => write!(f, "forbid_date_format_changes"),
            Self::MaxDateLagIncrease => write!(f, "max_date_lag_increase"),
            Self::MaxUnchangedDays => write!(f, "max_unchanged_days"),
            Self::MaxDistinctDrop => write!(f, "max_distinct_drop"),
            Self::MaxMeanChange => write!(f, "max_mean_change"),
            Self::RequireColumn => write!(f, "require_column"),
            Self::ExactColumns => write!(f, "exact_columns"),
            Self::ForbidRemovedColumn => write!(f, "forbid_removed_column"),
            Self::ForbidAddedColumn => write!(f, "forbid_added_column"),
            Self::ForbidFinding => write!(f, "forbid_finding"),
            Self::GroupsListed => write!(f, "groups_listed"),
            Self::RequireGroup => write!(f, "require_group"),
            Self::ForbidRemovedGroup => write!(f, "forbid_removed_group"),
            Self::ExcludeGroup => write!(f, "exclude_group"),
            Self::OverrideGroup => write!(f, "override_group"),
        }
    }
}

/// A number a check read, or a threshold it compared against.
///
/// Percentages follow the report's 2dp serialization convention; counts are
/// whole numbers and are not widened into rounded floats.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[serde(untagged)]
#[non_exhaustive]
pub enum MetricValue {
    /// A count of rows or values.
    Count(usize),
    /// A 0..=100 percentage or score, or a change in one, in points.
    Percentage(#[serde(serialize_with = "serialize_percentage")] f64),
    /// A number of whole days. An age is negative when the date lies after
    /// the reference date.
    Days(i64),
    /// A change in a count of rows or values, this report's minus the
    /// baseline's: negative when the count fell.
    CountChange(i64),
    /// A numeric data value or value bound. Float observations are rounded to
    /// 4 decimal places (`rounded_4`) before wrapping here; bounds and exact
    /// extremes keep their finite `f64` representation.
    Value(f64),
    /// A lowercase [`DataType`] name, as [`DataType::name`] spells it (for
    /// example `"integer"`).
    Type(#[schemars(schema_with = "data_type_name_schema")] &'static str),
    /// A calendar date (`YYYY-MM-DD`), such as a column's newest date.
    Date(#[schemars(schema_with = "date_value_schema")] chrono::NaiveDate),
}

/// A percentage that rounds to zero is zero, without the sign of a small fall.
fn unsigned_zero(percentage: f64) -> f64 {
    if rounded_2(percentage) == 0.0 {
        0.0
    } else {
        percentage
    }
}

fn serialize_percentage<S: serde::Serializer>(
    percentage: &f64,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    dataprof_core::serde_helpers::round_2(&unsigned_zero(*percentage), serializer)
}

impl fmt::Display for MetricValue {
    /// For logs and messages, not for the serialized contract: percentages
    /// print at the report's 2dp convention, counts as whole numbers.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Count(count) => write!(f, "{count}"),
            Self::Percentage(value) => write!(f, "{:.2}", unsigned_zero(*value)),
            Self::Days(days) => write!(f, "{days}"),
            Self::CountChange(change) => write!(f, "{change}"),
            Self::Value(value) => write!(f, "{value}"),
            Self::Type(name) => write!(f, "{name}"),
            Self::Date(date) => write!(f, "{date}"),
        }
    }
}

/// The constraint a check applied.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "comparison", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Expectation {
    /// The observed value must be at least `value`.
    #[non_exhaustive]
    AtLeast {
        /// The threshold.
        value: MetricValue,
    },
    /// The observed value must be at most `value`.
    #[non_exhaustive]
    AtMost {
        /// The threshold.
        value: MetricValue,
    },
    /// The observed column type must be `value`, or one that refines it:
    /// a declared `string` accepts `identifier`.
    #[non_exhaustive]
    IsType {
        /// The declared type.
        value: MetricValue,
    },
    /// The metric must have been analyzed. No number is compared.
    Analyzed,
    /// The change from the baseline, `observed` minus the baseline's value,
    /// must be at least `value` points, or days for a date. A permitted drop
    /// is a negative value.
    #[non_exhaustive]
    ChangeAtLeast {
        /// The threshold, in points, or in days for `forbid_date_regression`.
        value: MetricValue,
    },
    /// The change from the baseline must be at most `value` points, nulls, or
    /// days.
    #[non_exhaustive]
    ChangeAtMost {
        /// The threshold, in points, in nulls for `max_null_count_increase`,
        /// or in days for `max_date_lag_increase`.
        value: MetricValue,
    },
    /// The change from the baseline as a percentage of the baseline's value,
    /// `(observed - baseline) / baseline * 100`, must be at least `value`. A
    /// permitted drop is a negative value.
    #[non_exhaustive]
    RelativeChangeAtLeast {
        /// The threshold, in percent of the baseline's value.
        value: MetricValue,
    },
    /// The change from the baseline as a percentage of the baseline's value
    /// must be at most `value`.
    #[non_exhaustive]
    RelativeChangeAtMost {
        /// The threshold, in percent of the baseline's value.
        value: MetricValue,
    },
    /// The change from the baseline as a percentage of the baseline's
    /// magnitude, `(observed - baseline) / |baseline| * 100`, must lie between
    /// `-value` and `value`.
    #[non_exhaustive]
    RelativeChangeWithin {
        /// The threshold, in percent of the baseline's magnitude.
        value: MetricValue,
    },
    /// The column must be profiled. No number is compared.
    Present,
    /// The column must not be in the source (outside `exact_columns`, #1675).
    Absent,
    /// The column must be one the baseline profiled. No number is compared.
    InBaseline,
    /// The column's fingerprint must equal the baseline's.
    Unchanged,
    /// Every non-null value of the column must belong to the allowed set of
    /// `value` distinct canonical values (#1067).
    #[non_exhaustive]
    InAllowedSet {
        /// Number of distinct canonical values in the allowed set.
        value: MetricValue,
    },
}

impl fmt::Display for Expectation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AtLeast { value } => write!(f, "at least {value}"),
            Self::AtMost { value } => write!(f, "at most {value}"),
            Self::IsType { value } => write!(f, "of type {value}"),
            Self::Analyzed => write!(f, "analyzed"),
            Self::ChangeAtLeast { value } => write!(f, "a change of at least {value}"),
            Self::ChangeAtMost { value } => write!(f, "a change of at most {value}"),
            Self::RelativeChangeAtLeast { value } => {
                write!(f, "a relative change of at least {value}%")
            }
            Self::RelativeChangeAtMost { value } => {
                write!(f, "a relative change of at most {value}%")
            }
            Self::RelativeChangeWithin { value } => {
                write!(f, "a relative change of at most {value}% either way")
            }
            Self::Present => write!(f, "present"),
            Self::Absent => write!(f, "absent"),
            Self::InBaseline => write!(f, "in the baseline"),
            Self::Unchanged => write!(f, "unchanged from the baseline"),
            Self::InAllowedSet { value } => write!(f, "in the allowed set of {value} values"),
        }
    }
}

/// Why a requirement was not evaluated.
///
/// Absence is never read as zero and never as a pass. Each variant names a
/// different thing a caller may want to fix: a run that did not ask for the
/// metric, a dimension with nothing to measure, a column that was not
/// profiled, or a scan that does not reach as far as the requirement does.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "reason", rename_all = "snake_case")]
#[non_exhaustive]
pub enum NotEvaluated {
    /// The report carries no quality assessment, for this recorded reason.
    #[non_exhaustive]
    QualityUnavailable {
        /// The report's `quality_status` state, verbatim.
        quality_status: String,
    },
    /// Quality was computed, but this dimension had nothing to assess — no
    /// numeric values, no dates, no confidently detected pattern — or it was
    /// withheld because the run profiled a subset of columns.
    NotAssessed,
    /// The report holds no profile for the named column, and its column
    /// selection does not show the source lacks it: the run's `columns=`
    /// selection left it out, or the report predates the record of its
    /// selection. On a check with no column, the run profiled a `columns=`
    /// selection, which may have left source columns out.
    ColumnNotProfiled,
    /// The requirement asks about the full source, the evidence does not reach
    /// that far, and nothing observed settles it regardless.
    #[non_exhaustive]
    EvidenceIncomplete {
        /// The gap between the evidence and the requirement's scope.
        gap: EvidenceGap,
    },
    /// The baseline carries no value to measure a change from: it did not
    /// assess the metric, did not profile the column, or read no values for
    /// it.
    NotInBaseline,
    /// The requirement needs an exact count. A duplicate-row or distinct
    /// count spilled into a sketch, a key count reached its tracking limit,
    /// or a report did not record whether its distinct count is exact.
    ApproximateCount,
    /// The baseline's value is zero at the precision reports are written at,
    /// and this report's is not, so the change has no size in percent.
    ZeroBaseline,
    /// Columns of a key group hold slash dates that read in either order and
    /// settle on opposite orders, so the group was not counted under both.
    SlashOrderConflict,
    /// The two reports profiled different column sets, and the requirement
    /// is about a dataset-level score, whose subject is the column set. The
    /// result's `baseline.schema` names the columns that differ.
    SchemaChanged,
    /// The overall score averages a different set of assessed dimensions on
    /// each side, because a dimension was requested, or had something to
    /// assess, on one side only.
    DimensionsChanged,
    /// A measurement definition the requirement depends on is not recorded
    /// identically on both sides: one side predates the record, or the two
    /// differ. Either way the same data may measure differently.
    #[non_exhaustive]
    DefinitionNotComparable {
        /// The `metric_semantics` key.
        definition: String,
    },
    /// At least one side has no fingerprint for the column.
    #[non_exhaustive]
    FingerprintUnavailable {
        /// Why the baseline has no fingerprint, when it has none.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String")]
        baseline_cause: Option<&'static str>,
        /// Why the current report has no fingerprint, when it has none.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String")]
        current_cause: Option<&'static str>,
    },
    /// The report lists no groups for a rule about groups to read (#1154).
    #[non_exhaustive]
    GroupsUnavailable {
        /// `not_requested`, or the report's `groups.state`: `exceeded` or
        /// `withheld`.
        state: String,
    },
    /// Two `overrides`, or an override and an `exclude`, name the same group
    /// under this report's key reading, so neither was applied (#1698).
    GroupKeyConflict,
    /// A setting that moves the score on unchanged data differs between the
    /// two reports.
    #[non_exhaustive]
    SettingChanged {
        /// The configuration field that differs.
        setting: String,
    },
    /// A setting that moves the score on unchanged data is not recorded on
    /// at least one side, so it cannot be shown to be the same.
    #[non_exhaustive]
    SettingUnrecorded {
        /// The configuration field that is unrecorded.
        setting: String,
    },
    /// The findings rule a `forbid_finding` check reads could not look at
    /// all of the report, and found nothing where it did look.
    #[non_exhaustive]
    FindingNotEvaluated {
        /// The rule's entries in [`FindingsResult::not_evaluated`], each with
        /// its own reason and the columns it covers.
        rules: Vec<UnevaluatedRule>,
    },
}

/// What happened to one requirement.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
#[non_exhaustive]
pub enum CheckStatus {
    /// Evaluated and met.
    Passed,
    /// Evaluated and violated.
    Failed,
    /// Not evaluated, for this reason.
    NotEvaluated(NotEvaluated),
    /// A change rule with nothing to compare with: an explicitly allowed first
    /// run without a baseline, or a group that is new since the baseline.
    NotApplicable,
}

const NO_BASELINE: &str = "no baseline was used for this run";

/// Subject and repeat evidence of a [`CheckCode::UniqueKey`] check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct UniqueKeyEvidence {
    /// Columns in the order used to profile and display the key.
    pub columns: Vec<String>,
    /// Evidence of a witnessed repeat, present on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "KeyRepeats")]
    pub repeats: Option<KeyRepeats>,
}

/// Counts and examples of repeated keys observed by a failed check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct KeyRepeats {
    /// Number of distinct tuples observed at least twice.
    pub distinct_repeated_keys: usize,
    /// Up to five repeated tuples, with null cells preserved. Empty when
    /// `samples_withheld` is set.
    pub sample_repeated_keys: Vec<Vec<Option<String>>>,
    /// The column and sensitive pattern the samples were withheld for. Absent
    /// otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "crate::KeySamplesWithheld")]
    pub samples_withheld: Option<crate::KeySamplesWithheld>,
    /// Whether the counts are exact over the scanned rows. Otherwise the
    /// counts are lower bounds. The check's scan evidence describes coverage.
    pub is_exact: bool,
}

/// Evidence of values outside an allowed set or new since the baseline (#1067).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct UnexpectedValuesEvidence {
    /// Up to five unexpected values with their row counts, ordered by count
    /// descending then value. Absent when the cap was exceeded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub samples: Vec<dataprof_core::ValueCountItem>,
    /// Total distinct unexpected values seen when the value-counts map was
    /// complete. Absent when the cap was exceeded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distinct_unexpected: Option<usize>,
    /// Total rows holding an unexpected value when the value-counts map was
    /// complete. Absent when the cap was exceeded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unexpected_rows: Option<usize>,
    /// Number of distinct canonical values in the allowed set or baseline.
    pub allowed_count: usize,
    /// Value-counts cap configured on the column, when recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// One requirement and what the report said about it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct Check {
    /// Which requirement this is.
    pub code: CheckCode,
    /// The column it concerns, when it concerns one.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String")]
    pub column: Option<String>,
    /// The baseline column name read when it differed from `column` (after
    /// trimming header whitespace). Absent when names matched exactly or when
    /// no baseline column was paired.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String")]
    pub baseline_column: Option<String>,
    /// The group it concerns, as the key values the report's `groups` list
    /// (`null` for the group of rows with a null key). Absent on a check about
    /// the whole table (#1154).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Vec<Option<String>>")]
    pub group: Option<Vec<Option<String>>>,
    /// The quality dimension it concerns, when it concerns one.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "QualityDimension")]
    pub dimension: Option<QualityDimension>,
    /// The findings code a `forbid_finding` check concerns. Absent on every
    /// other rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "FindingCode")]
    pub finding: Option<FindingCode>,
    /// The constraint applied.
    pub expected: Expectation,
    /// The numeric value read from the report, when the check reports one.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "MetricValue")]
    pub observed: Option<MetricValue>,
    /// What the requirement is a statement about.
    pub scope: PolicyScope,
    /// Whether the data behind `observed` covers the whole source.
    pub evidence: Evidence,
    /// Where the whole-source value lies, when `observed` came from a retained
    /// sample and the report bounds it. A full-source requirement is decided
    /// on this interval rather than on `observed`: it passes when the whole
    /// interval meets the requirement, fails when none of it does, and is
    /// otherwise not evaluated.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "CheckBounds")]
    pub bounds: Option<CheckBounds>,
    /// The baseline's side of a rule about change. Absent on every other
    /// rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "BaselineReading")]
    pub baseline: Option<BaselineReading>,
    /// The findings a `forbid_finding` check found, each with its column and
    /// evidence, in the order [`FindingsResult::findings`] lists them. Empty,
    /// and not serialized, when there are none and on every other rule.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<Finding>,
    /// The key group this check concerns, with repeat evidence on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "UniqueKeyEvidence")]
    pub key: Option<UniqueKeyEvidence>,
    /// Unexpected-value evidence for a failed `allowed_values` or
    /// `forbid_new_values` check (#1067), or format names and counts for
    /// `forbid_date_format_changes` (0.17+).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "UnexpectedValuesEvidence")]
    pub unexpected_values: Option<UnexpectedValuesEvidence>,
    /// Observed values outside this particular failed bound.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "usize")]
    pub violation_count: Option<usize>,
    /// Passed, failed, not evaluated, or not applicable.
    #[serde(flatten)]
    pub status: CheckStatus,
    /// A fixed sentence naming the outcome.
    ///
    /// Measured values and thresholds belong in `observed` and `expected`,
    /// so the prose need not format or round them.
    pub message: String,
}

impl Check {
    /// True when the check was evaluated and violated.
    pub fn is_violation(&self) -> bool {
        matches!(self.status, CheckStatus::Failed)
    }

    /// Why the check was not evaluated, if it was not.
    pub fn not_evaluated(&self) -> Option<&NotEvaluated> {
        match &self.status {
            CheckStatus::NotEvaluated(reason) => Some(reason),
            _ => None,
        }
    }

    fn explain_rounded_failure(&mut self, shown_satisfies: bool) {
        if self.is_violation() && shown_satisfies {
            self.message
                .push_str(". The displayed change is rounded to two decimals");
        }
    }
}

/// What the baseline said about the metric a rule about change reads.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct BaselineReading {
    /// The baseline's value, or `None` when it carries none. For
    /// `max_unchanged_days`, the date the baseline's content was first seen.
    pub observed: Option<MetricValue>,
    /// Whether the data behind the baseline's value covers its whole source.
    pub evidence: Evidence,
    /// The check's `observed` minus the baseline's, at the report's
    /// serialized precision: in points, or, for a rule on a relative change
    /// such as `max_distinct_drop`, `max_mean_change` and the row count rules,
    /// in percent of the baseline's value, or, for `max_null_count_increase`,
    /// in nulls, or, for `forbid_date_regression` and
    /// `max_date_lag_increase`, in days. `None` for `max_unchanged_days`, for
    /// a relative change from zero, and when either side has no value or the
    /// struct parent-null change makes the values incomparable.
    pub change: Option<MetricValue>,
    /// Where the baseline's whole-source score lies, when its score came
    /// from a retained sample and the baseline bounds it, and a full-source
    /// score drop rule was decided on it. Absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "CheckBounds")]
    pub bounds: Option<CheckBounds>,
}

/// The two reports a baseline-relative evaluation compared, and how their
/// column sets differ.
#[derive(Debug, Clone, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct BaselineComparison {
    /// `a` is the baseline and `b` the report evaluated, as in a
    /// [`ReportDelta`] between them, with whether one build wrote both.
    pub reports: ReportPair,
    /// Columns added, removed and shared.
    pub schema: SchemaChange,
    /// The schema changes from the baseline, whatever the policy states. A
    /// diagnostic never moves the verdict. Empty when nothing changed.
    pub diagnostics: Vec<Diagnostic>,
    /// The clock rule the timeliness and overall score rules read.
    pub timeliness_clock: TimelinessClockRule,
}

/// Stable identifier for a kind of schema change.
///
/// Part of the serialized contract, like [`CheckCode`].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DiagnosticCode {
    /// The report profiled a column the baseline did not. Without a reason,
    /// the baseline profiled every column it selected that its source had,
    /// and this was not among them.
    ColumnAdded,
    /// The baseline profiled a column the report did not. Without a reason,
    /// the report's selection included it, so it was not in what the report
    /// read. With one, the report's column selection left it out or was not
    /// recorded.
    ColumnRemoved,
    /// The column holds values on both sides and its inferred type differs.
    /// A column whose values are all null on a side establishes no type there.
    ColumnTypeChanged,
    /// The column held values in the baseline, and every value read for it
    /// in the report is null.
    ColumnAllNull,
}

impl fmt::Display for DiagnosticCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ColumnAdded => write!(f, "column_added"),
            Self::ColumnRemoved => write!(f, "column_removed"),
            Self::ColumnTypeChanged => write!(f, "column_type_changed"),
            Self::ColumnAllNull => write!(f, "column_all_null"),
        }
    }
}

/// A schema change between the baseline and the report.
///
/// A warning, not a fourth verdict: it is reported whatever the policy
/// states, and no rule decides on it. A requirement that would fail on it is
/// a policy entry of its own.
#[derive(Debug, Clone, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[schemars(transform = require_known_setting_difference)]
#[non_exhaustive]
pub struct Diagnostic {
    /// What changed.
    pub code: DiagnosticCode,
    /// The column it changed in.
    pub column: String,
    /// The inferred type on each side, `a` being the baseline. Present on
    /// [`DiagnosticCode::ColumnTypeChanged`] only.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_data_types"
    )]
    #[schemars(schema_with = "data_type_sides_schema")]
    pub data_type: Option<Sides<DataType>>,
    /// A recorded setting that can produce the change on unchanged data,
    /// when one can. Serialized flat, as a check's reason is.
    #[serde(flatten)]
    pub setting: Option<SettingDifference>,
    /// A fixed sentence naming the change, free of numbers and names, like a
    /// check's message.
    pub message: String,
}

/// How a setting that can produce a diagnostic's change compares across the
/// two reports. A diagnostic carrying one may not reflect a change in the
/// data.
///
/// Two settings are read: `columns`, the column selection, on an added or
/// removed column, and `identifier_columns` on a type change to or from
/// `identifier`, the one type a setting assigns. An input path that types the
/// same data differently is not recorded, so it cannot be named here (#906).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "reason", rename_all = "snake_case")]
#[non_exhaustive]
pub enum SettingDifference {
    /// The setting differs between the two reports for this column.
    #[non_exhaustive]
    SettingChanged {
        /// The configuration field that differs.
        setting: String,
    },
    /// At least one side did not record the setting, so it cannot be shown
    /// to be the same.
    #[non_exhaustive]
    SettingUnrecorded {
        /// The configuration field that is unrecorded.
        setting: String,
    },
}

/// The [`DataType`] names a gate result writes.
fn data_type_name_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "string",
        "enum": DataType::ALL.each_ref().map(DataType::name),
    })
}

/// A calendar date (`YYYY-MM-DD`) as `chrono::NaiveDate` serializes it.
/// Carrying `pattern` alongside `format: "date"` ensures Draft 2020-12
/// validators without format-assertion still reject arbitrary strings such as
/// unknown data type names.
fn date_value_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "string",
        "pattern": "^[+-]?[0-9]{4,}-[0-9]{2}-[0-9]{2}$",
    })
}

/// A [`Diagnostic::data_type`] as [`serialize_data_types`] writes it.
fn data_type_sides_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    let name = data_type_name_schema(generator);
    schemars::json_schema!({
        "type": "object",
        "properties": { "a": name, "b": name },
        "required": ["a", "b"],
    })
}

/// The schema of a flattened `Option` accepts anything on its `None` side, so
/// a malformed reason would match there. Limit that side to no reason at all.
fn require_known_setting_difference(schema: &mut schemars::Schema) {
    let absent = schema
        .get_mut("anyOf")
        .and_then(serde_json::Value::as_array_mut)
        .and_then(|sides| {
            sides
                .iter_mut()
                .find(|side| side.as_object().is_some_and(serde_json::Map::is_empty))
        })
        .expect("a flattened Option has an unconstrained None side");
    *absent = serde_json::json!({ "not": { "required": ["reason"] } });
}

fn gate_schema_version_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "integer",
        "const": GATE_RESULT_SCHEMA_VERSION,
    })
}

/// JSON Schema 2020-12 for a serialized [`GateResult`].
///
/// Used by the repository's schema generator and drift tests. The committed
/// document under `docs/schema/` is the public contract.
#[doc(hidden)]
pub fn gate_result_schema_document() -> serde_json::Value {
    schema_document::<GateResult>(&format!("gate-result.v{GATE_RESULT_SCHEMA_VERSION}"))
}

fn serialize_data_types<S: serde::Serializer>(
    types: &Option<Sides<DataType>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    types
        .as_ref()
        .map(|types| Sides {
            a: types.a.name(),
            b: types.b.name(),
        })
        .serialize(serializer)
}

/// The interval a sampled score was decided on.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct CheckBounds {
    /// Lowest value the whole-source score can take.
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2")]
    pub lower: f64,
    /// Highest value the whole-source score can take.
    #[serde(serialize_with = "dataprof_core::serde_helpers::round_2")]
    pub upper: f64,
    /// Probability that every interval in the report holds at once.
    pub confidence_level: f64,
}

/// The overall outcome of a policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Verdict {
    /// Every applicable requirement was evaluated and met.
    Pass,
    /// At least one requirement was conclusively violated.
    Fail,
    /// Nothing was violated, and at least one requirement could not be
    /// evaluated. Not a pass: the gate has no answer, not a positive one.
    Inconclusive,
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pass => write!(f, "pass"),
            Self::Fail => write!(f, "fail"),
            Self::Inconclusive => write!(f, "inconclusive"),
        }
    }
}

/// The structured result of evaluating a [`QualityPolicy`].
#[derive(Debug, Clone, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct GateResult {
    /// Version of the serialized result document, [`GATE_RESULT_SCHEMA_VERSION`].
    #[schemars(schema_with = "gate_schema_version_schema")]
    pub schema_version: u32,
    /// The overall outcome.
    pub verdict: Verdict,
    /// The scope every requirement was evaluated under.
    pub scope: PolicyScope,
    /// Whether the scan itself covered the whole source. A single check's
    /// evidence can be weaker still, when its metric came from a retained
    /// sample of the scanned rows.
    pub evidence: Evidence,
    /// Every requirement, in evaluation order.
    pub checks: Vec<Check>,
    /// The reports compared, when the policy was evaluated against a
    /// baseline. Absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "BaselineComparison")]
    pub baseline: Option<BaselineComparison>,
    /// This run explicitly allowed a missing baseline and used none.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[schemars(extend("const" = true))]
    pub baseline_missing: bool,
    /// The build that wrote the report evaluated, which decided the metrics
    /// the verdict reads. `None` (serialized as `null`) when the report did
    /// not record one. The build evaluating the policy can be another.
    pub generator: Option<ReportGenerator>,
    /// The caller's version of the source the report describes, `None`
    /// (serialized as `null`) when none was recorded.
    pub source_identity: Option<SourceIdentity>,
}

impl GateResult {
    /// True only for [`Verdict::Pass`].
    ///
    /// An inconclusive result is not a pass: reading it as one is the mistake
    /// this API exists to prevent. Callers that need to tell "violated" from
    /// "could not tell" should match on [`GateResult::verdict`].
    pub fn passed(&self) -> bool {
        self.verdict == Verdict::Pass
    }

    /// The checks that were evaluated and violated.
    pub fn violations(&self) -> impl Iterator<Item = &Check> {
        self.checks.iter().filter(|check| check.is_violation())
    }

    /// The checks that could not be evaluated.
    pub fn unevaluated(&self) -> impl Iterator<Item = &Check> {
        self.checks
            .iter()
            .filter(|check| check.not_evaluated().is_some())
    }
}

/// A metric a policy requires to have been analyzed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequiredMetric {
    /// The quality assessment as a whole.
    Quality,
    /// One ISO 25012 dimension.
    Dimension(QualityDimension),
}

/// What a report must satisfy.
///
/// Build one with the chainable setters, then [`evaluate`](Self::evaluate) it
/// against a report. Requirements are evaluated in a fixed order that does not
/// depend on the order they were added, so two callers stating the same policy
/// get the same document out.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct QualityPolicy {
    min_rows: Option<usize>,
    min_quality_score: Option<f64>,
    min_dimension_scores: BTreeMap<String, (QualityDimension, f64)>,
    max_null_percentage: BTreeMap<String, f64>,
    max_null_percentage_any: Option<f64>,
    max_null_count: BTreeMap<String, usize>,
    max_null_count_any: Option<usize>,
    max_invalid_percentage: BTreeMap<String, f64>,
    max_invalid_count: BTreeMap<String, usize>,
    max_duplicate_rows: Option<usize>,
    unique_columns: BTreeSet<String>,
    unique_keys: BTreeSet<Vec<String>>,
    max_date_age: BTreeMap<String, u32>,
    max_date_gap: BTreeMap<String, u32>,
    min_value: BTreeMap<String, f64>,
    max_value: BTreeMap<String, f64>,
    column_types: BTreeMap<String, DataType>,
    allowed_values: BTreeMap<String, AllowedValues>,
    require_metrics: Vec<RequiredMetric>,
    max_quality_score_drop: Option<f64>,
    max_dimension_score_drops: BTreeMap<String, (QualityDimension, f64)>,
    max_null_percentage_increase: BTreeMap<String, f64>,
    max_null_percentage_increase_any: Option<f64>,
    max_null_count_increase: BTreeMap<String, usize>,
    max_null_count_increase_any: Option<usize>,
    forbid_value_changes: BTreeSet<String>,
    forbid_new_values: BTreeSet<String>,
    forbid_date_regression: BTreeSet<String>,
    forbid_date_format_changes: BTreeSet<String>,
    max_date_lag_increase: BTreeMap<String, u32>,
    max_unchanged_days: Option<u32>,
    max_distinct_drop: BTreeMap<String, f64>,
    max_distinct_drop_any: Option<f64>,
    max_mean_change: BTreeMap<String, f64>,
    max_row_count_drop: Option<f64>,
    max_row_count_growth: Option<f64>,
    require_columns: BTreeSet<String>,
    exact_columns: Option<BTreeSet<String>>,
    forbid_removed_columns: bool,
    forbid_added_columns: bool,
    forbid_findings: BTreeSet<FindingCode>,
    groups: Option<Box<GroupPolicy>>,
    timeliness_clock: TimelinessClockRule,
    scope: PolicyScope,
}

impl QualityPolicy {
    /// An empty policy. It states no requirement, so evaluating it as-is is a
    /// [`PolicyError::NoRequirements`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Require the scan to have read at least `min` rows, so an empty or
    /// truncated extract fails instead of passing every other check.
    pub fn min_rows(mut self, min: usize) -> Self {
        self.min_rows = Some(min);
        self
    }

    /// Require the overall quality score to be at least `min` (0..=100).
    pub fn min_quality_score(mut self, min: f64) -> Self {
        self.min_quality_score = Some(min);
        self
    }

    /// Require one dimension's score to be at least `min` (0..=100).
    pub fn min_dimension_score(mut self, dimension: QualityDimension, min: f64) -> Self {
        self.min_dimension_scores
            .insert(dimension.to_string(), (dimension, min));
        self
    }

    /// Require the named column's null percentage to be at most `max`
    /// (0..=100). Takes precedence over
    /// [`max_null_percentage_any`](Self::max_null_percentage_any) for that
    /// column.
    pub fn max_null_percentage(mut self, column: impl Into<String>, max: f64) -> Self {
        self.max_null_percentage.insert(column.into(), max);
        self
    }

    /// Require every other profiled column's null percentage to be at most
    /// `max` (0..=100).
    pub fn max_null_percentage_any(mut self, max: f64) -> Self {
        self.max_null_percentage_any = Some(max);
        self
    }

    /// Require the named column to hold at most `max` nulls, decided on the
    /// exact count. `max_null_count(column, 0)` states "no nulls" at any row
    /// count, where a zero null percentage is decided at the two decimals it
    /// is shown at. Takes precedence over
    /// [`max_null_count_any`](Self::max_null_count_any) for that column.
    pub fn max_null_count(mut self, column: impl Into<String>, max: usize) -> Self {
        self.max_null_count.insert(column.into(), max);
        self
    }

    /// Require every other profiled column to hold at most `max` nulls.
    pub fn max_null_count_any(mut self, max: usize) -> Self {
        self.max_null_count_any = Some(max);
        self
    }

    /// Require the named column's invalid-value percentage (share of non-null
    /// values that did not parse as the column's type, read from
    /// `invalid_count`) to be at most `max` (0..=100) (#1514).
    ///
    /// A column whose `invalid_count` is `None` (not analyzed, such as when
    /// statistics were skipped or on string, identifier, boolean, and nested
    /// columns) or that holds no non-null values is
    /// [`NotEvaluated::NotAssessed`], never a pass. `Some(0)` over at least
    /// one non-null value passes. Like
    /// [`max_null_percentage`](Self::max_null_percentage), the percentage and
    /// `max` are compared at the two decimals shown in the result, and under
    /// [`PolicyScope::FullSource`] an incomplete scan is
    /// [`NotEvaluated::EvidenceIncomplete`].
    pub fn max_invalid_percentage(mut self, column: impl Into<String>, max: f64) -> Self {
        self.max_invalid_percentage.insert(column.into(), max);
        self
    }

    /// Require the named column to hold at most `max` non-null values that
    /// did not parse as its type, decided on the exact `invalid_count`
    /// (#1514). `max_invalid_count(column, 0)` states "every value parsed" at
    /// any row count, where a zero
    /// [`max_invalid_percentage`](Self::max_invalid_percentage) is decided at
    /// the two decimals it is shown at.
    ///
    /// A column whose `invalid_count` is `None`, or larger than its non-null
    /// values, is [`NotEvaluated::NotAssessed`], never a pass. The count
    /// depends on the type inferred from the rows read, so under
    /// [`PolicyScope::FullSource`] an incomplete scan is
    /// [`NotEvaluated::EvidenceIncomplete`] whatever it counted.
    pub fn max_invalid_count(mut self, column: impl Into<String>, max: usize) -> Self {
        self.max_invalid_count.insert(column.into(), max);
        self
    }

    /// Require the report to count at most `max` duplicate rows.
    /// An estimated count is [`NotEvaluated::ApproximateCount`] under either
    /// scope. Profile again with `duplicate_rows_exact_limit` set to at least
    /// the number of rows checked to obtain an exact count.
    pub fn max_duplicate_rows(mut self, max: usize) -> Self {
        self.max_duplicate_rows = Some(max);
        self
    }

    /// Require no non-null value of each named column to occur more than
    /// once, as a business key must not repeat (#904). Whole-row duplicates
    /// miss a reused key whenever another column differs, and always when a
    /// loader adds a row id.
    ///
    /// The rule reads the column's distinct count: its non-null values minus
    /// its distinct values are the values that repeat, and the check observes
    /// that number against an allowance of zero. Nulls are not values, so they
    /// never repeat; [`max_null_count`](Self::max_null_count) rules them out.
    /// A repeat the scan witnessed stays one however much was not read, so it
    /// fails under any scope, and none passes under
    /// [`PolicyScope::FullSource`] only when the scan covered the source, as
    /// with [`max_duplicate_rows`](Self::max_duplicate_rows). A distinct count
    /// that is an estimate (past one million distinct values, or sooner under
    /// memory pressure) or not recorded as exact witnesses nothing, so the
    /// check is [`NotEvaluated::ApproximateCount`] under either scope. A column
    /// with no distinct count (a nested column) is [`NotEvaluated::NotAssessed`].
    ///
    /// This is a requirement on the columns named, independent of the
    /// `identifier_columns` profiling option, which picks the key the
    /// uniqueness score and the `key_duplicates` finding read. Declaring one
    /// does not imply the other.
    pub fn unique_columns<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.unique_columns
            .extend(columns.into_iter().map(Into::into));
        self
    }

    /// Require uniqueness of each ordered group of columns. A group of one
    /// uses the same tuple count as a wider group. All-null tuples are skipped.
    ///
    /// Request [`unique_key_groups`](Self::unique_key_groups) as `unique_keys`
    /// when profiling. A missing summary leaves the check unevaluated. Any
    /// witnessed repeat fails. Passing requires exact counts, and under
    /// [`PolicyScope::FullSource`] a complete scan, as for
    /// [`unique_columns`](Self::unique_columns).
    pub fn unique_keys<I, G, S>(mut self, groups: I) -> Self
    where
        I: IntoIterator<Item = G>,
        G: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.unique_keys.extend(
            groups
                .into_iter()
                .map(|group| group.into_iter().map(Into::into).collect()),
        );
        self
    }

    /// Ordered groups the profiler must count for this policy.
    pub fn unique_key_groups(&self) -> impl ExactSizeIterator<Item = &[String]> {
        self.unique_keys.iter().map(Vec::as_slice)
    }

    /// The single columns named in `unique_columns` for the whole table.
    /// Rules inside `groups` keep the smaller limit each group has.
    pub fn unique_column_names(&self) -> impl Iterator<Item = &str> {
        self.unique_columns.iter().map(String::as_str)
    }

    /// Require the named column's newest date to lie at most `days` days
    /// before the timeliness reference date (#1290), so a feed that stopped
    /// moving fails while every other rule still passes it.
    ///
    /// The newest date is the column's `max_datetime`, a calendar date, and
    /// the reference date is the one the report's timeliness clock recorded
    /// (`reference_date`, or the run's date on a rolling clock), so the age is
    /// counted in calendar days and a saved report evaluated later decides
    /// the same. A date after the reference date is fresh. A newest date only
    /// gets newer as more values are read, so under [`PolicyScope::FullSource`]
    /// a fresh date passes whatever the scan missed, provided the column
    /// stays a date: on a truncated or sampled scan that holds only for a
    /// date type the source declared ([`NativeType::declares_date`]), since
    /// the rows not read may hold text that types an inferred column as text
    /// (#1333). A stale one fails only when the values behind it cover the
    /// column: every row read, and
    /// the date statistics computed over every value read. A report that
    /// records `metric_semantics.date_statistics` computed them so (#1297);
    /// for an older one the retained sample they came from must hold every
    /// non-null value. The exception is a column of slash dates whose
    /// day and month order the unread values could still change
    /// (`assumed_day_first` or `month_first`): there a fresh date read on
    /// part of the column is [`NotEvaluated::EvidenceIncomplete`] too. A column with no newest date (not typed as a
    /// date, all null, or statistics not computed) is
    /// [`NotEvaluated::NotAssessed`], and a report without a recorded clock is
    /// [`NotEvaluated::SettingUnrecorded`] on `timeliness_clock`.
    pub fn max_date_age(mut self, column: impl Into<String>, days: u32) -> Self {
        self.max_date_age.insert(column.into(), days);
        self
    }

    /// Require the largest gap between the named column's consecutive
    /// distinct days to be at most `days` (#1300), so a daily file that lost
    /// a period from the middle of its range fails while its newest date,
    /// schema and most of its rows stay normal. `1` allows no missing day.
    ///
    /// The gap is the column's `largest_gap`, counted in whole calendar days
    /// over every value the profiler read. Under [`PolicyScope::FullSource`]
    /// the rule decides only when those values cover the column: the values
    /// that were not read can fill a hole the read ones show, or open a new
    /// one at either edge of the range, so a partial scan is
    /// [`NotEvaluated::EvidenceIncomplete`] whichever way the read values
    /// point. A column with no gap recorded (not typed as a date, all null, a
    /// report from before 0.14, or dates spanning more than
    /// [`DATE_GAP_YEAR_LIMIT`](dataprof_core::DATE_GAP_YEAR_LIMIT) distinct
    /// years) is [`NotEvaluated::NotAssessed`].
    pub fn max_date_gap(mut self, column: impl Into<String>, days: u32) -> Self {
        self.max_date_gap.insert(column.into(), days);
        self
    }

    /// Require the named numeric column's minimum value to be at least `min`
    /// (inclusive) (#908).
    ///
    /// A value witnessed below `min` fails under either scope and on any
    /// evidence: unread rows cannot undo a value that was already read, and
    /// excluded invalid values cannot make a witnessed violation pass. A
    /// minimum at or above `min` passes on a complete scan or under
    /// [`PolicyScope::Observed`] only when `invalid_count` is `Some(0)`: if
    /// non-null values failed to parse and were excluded from the numeric
    /// statistics (or `invalid_count` was not recorded), the check is
    /// [`NotEvaluated::NotAssessed`] under either scope (#1514). Otherwise it
    /// is [`NotEvaluated::EvidenceIncomplete`] under
    /// [`PolicyScope::FullSource`] when the scan left rows out.
    ///
    /// Integer and decimal columns carrying exact statistics (`stats.exact`)
    /// compare their exact minimum string against `min` without rounding
    /// through `f64`. Float columns compare at the 4-decimal precision the
    /// report serializes (`round_4`), so a live report and one loaded back
    /// from JSON agree (for example, `-0.00001` serializes as `0.0` and passes
    /// `min_value(col, 0.0)`).
    ///
    /// Non-numeric columns (text, date, boolean, nested) and columns with no
    /// numeric statistics (all null, zero rows, statistics skipped) are
    /// [`NotEvaluated::NotAssessed`]; dates are out of scope here (use
    /// [`max_date_age`](Self::max_date_age) or
    /// [`max_date_gap`](Self::max_date_gap)). Exact extremes are compared
    /// with the bound's shortest decimal form (`0.1` matches a decimal
    /// `0.10`). A non-finite bound, a whole-number bound whose shortest form
    /// is another integer (`2^60` prints as `1152921504606847000`), or a
    /// `min_value` greater than [`max_value`](Self::max_value) on the same
    /// column, is rejected by [`validate`](Self::validate).
    pub fn min_value(mut self, column: impl Into<String>, min: f64) -> Self {
        self.min_value.insert(column.into(), min);
        self
    }

    /// Require the named numeric column's maximum value to be at most `max`
    /// (inclusive) (#908).
    ///
    /// The upper-bound counterpart to [`min_value`](Self::min_value): a value
    /// witnessed above `max` fails on any evidence, while a maximum at or
    /// below `max` needs `invalid_count == Some(0)` under either scope (#1514)
    /// and a complete scan under [`PolicyScope::FullSource`].
    /// Integer and decimal columns compare `stats.exact.max` exactly; float
    /// columns compare at the 4-decimal precision the report serializes
    /// (`round_4`). Dates are out of scope here.
    pub fn max_value(mut self, column: impl Into<String>, max: f64) -> Self {
        self.max_value.insert(column.into(), max);
        self
    }

    /// Require the named column's reported [`DataType`] to match `expected`
    /// (#1025), needing no baseline.
    ///
    /// A declared [`DataType::String`] also accepts
    /// [`DataType::Identifier`] (the type of every non-nested column named in
    /// `identifier_columns`, whatever its values);
    /// a declared [`DataType::Identifier`] requires [`DataType::Identifier`]
    /// exactly. An absent column is [`NotEvaluated::ColumnNotProfiled`], and a
    /// column with no non-null values (all null or zero rows) is
    /// [`NotEvaluated::NotAssessed`] because it establishes no type.
    ///
    /// Under [`PolicyScope::FullSource`], a column whose source declared a
    /// fixed non-text type ([`NativeType::declares_fixed_type`]) decides on
    /// any scan; a text-inferred column decides only when every row was read
    /// and classified without sampling, and is
    /// [`NotEvaluated::EvidenceIncomplete`] otherwise. Under
    /// [`PolicyScope::Observed`], the rule decides on what was read. When the
    /// check fails on a column with `invalid_count > 0`, its message names the
    /// count of non-null values that did not parse (#1514).
    pub fn column_type(mut self, column: impl Into<String>, expected: DataType) -> Self {
        self.column_types.insert(column.into(), expected);
        self
    }

    /// Require the report to carry a quality assessment at all.
    ///
    /// Without this, a report with no assessment leaves quality requirements
    /// unevaluated and the verdict inconclusive. With it, the absence is
    /// itself a violation — which is what a pipeline wants when quality is
    /// supposed to be configured on.
    pub fn require_quality(mut self) -> Self {
        self.require_metrics.push(RequiredMetric::Quality);
        self
    }

    /// Require a specific dimension to have been assessed.
    pub fn require_dimension(mut self, dimension: QualityDimension) -> Self {
        self.require_metrics
            .push(RequiredMetric::Dimension(dimension));
        self
    }

    /// Allow the overall quality score to drop at most `points` (0..=100)
    /// below the baseline's. Needs [`evaluate_against`](Self::evaluate_against).
    ///
    /// Under [`PolicyScope::FullSource`], a score computed over a retained
    /// sample on either side is read as its recorded whole-source interval,
    /// and the drop is decided when every change those intervals allow lies
    /// on one side of `points` (#1035). Each side's intervals hold together
    /// with that side's `confidence_level`; when both sides are sampled, the
    /// two hold together with probability at least the sum of the two levels
    /// minus one.
    pub fn max_quality_score_drop(mut self, points: f64) -> Self {
        self.max_quality_score_drop = Some(points);
        self
    }

    /// Allow one dimension's score to drop at most `points` (0..=100) below
    /// the baseline's. Needs [`evaluate_against`](Self::evaluate_against).
    /// A sampled score is decided on its interval, as in
    /// [`max_quality_score_drop`](Self::max_quality_score_drop).
    pub fn max_dimension_score_drop(mut self, dimension: QualityDimension, points: f64) -> Self {
        self.max_dimension_score_drops
            .insert(dimension.to_string(), (dimension, points));
        self
    }

    /// Allow the named column's null percentage to rise at most `points`
    /// (0..=100) above the baseline's. Takes precedence over
    /// [`max_null_percentage_increase_any`](Self::max_null_percentage_increase_any)
    /// for that column. Needs [`evaluate_against`](Self::evaluate_against).
    pub fn max_null_percentage_increase(mut self, column: impl Into<String>, points: f64) -> Self {
        self.max_null_percentage_increase
            .insert(column.into(), points);
        self
    }

    /// Allow every other column both reports profiled to have its null
    /// percentage rise at most `points` (0..=100) above the baseline's. A
    /// column only the evaluated report has is not covered: it has no
    /// baseline, and gets a rule only when the policy names it. Needs
    /// [`evaluate_against`](Self::evaluate_against).
    pub fn max_null_percentage_increase_any(mut self, points: f64) -> Self {
        self.max_null_percentage_increase_any = Some(points);
        self
    }

    /// Allow the named column's null count to rise at most `nulls` above the
    /// baseline's (#1346). Decided on the exact `null_count` of both sides,
    /// so one new null fails an allowance of 0 at any row count, where the
    /// percentage rule rounds it away from about 30,000 rows. Takes
    /// precedence over
    /// [`max_null_count_increase_any`](Self::max_null_count_increase_any)
    /// for that column. Needs [`evaluate_against`](Self::evaluate_against).
    pub fn max_null_count_increase(mut self, column: impl Into<String>, nulls: usize) -> Self {
        self.max_null_count_increase.insert(column.into(), nulls);
        self
    }

    /// [`max_null_count_increase`](Self::max_null_count_increase) for every
    /// other column both reports profiled. A column only the evaluated report
    /// has is not covered. Needs [`evaluate_against`](Self::evaluate_against).
    pub fn max_null_count_increase_any(mut self, nulls: usize) -> Self {
        self.max_null_count_increase_any = Some(nulls);
        self
    }

    /// Allow the named column's distinct count to fall at most `percent`
    /// (0..=100) of the baseline's (#1026). Fewer rows alone do not make a
    /// collapse, so the check fails only when the column's distinct share of
    /// non-null values fell by more than `percent` of the baseline's share as
    /// well. Both comparisons use exact counts and the shortest decimal form
    /// of `percent`. An estimate on either side leaves it
    /// [`NotEvaluated::ApproximateCount`] under either scope. Takes precedence
    /// over [`max_distinct_drop_any`](Self::max_distinct_drop_any) for that column.
    /// Needs [`evaluate_against`](Self::evaluate_against).
    pub fn max_distinct_drop(mut self, column: impl Into<String>, percent: f64) -> Self {
        self.max_distinct_drop.insert(column.into(), percent);
        self
    }

    /// [`max_distinct_drop`](Self::max_distinct_drop) for every other column
    /// both reports profiled. A column only the evaluated report has is not
    /// covered. Needs [`evaluate_against`](Self::evaluate_against).
    pub fn max_distinct_drop_any(mut self, percent: f64) -> Self {
        self.max_distinct_drop_any = Some(percent);
        self
    }

    /// Allow the named numeric column's mean to move, up or down, by at most
    /// `percent` (0 or more) of the baseline's mean (#1703), so values that
    /// all shrank or grew fail where nulls, rows and distinct values held.
    /// Suits a source whose values keep their level, such as one that grows
    /// slowly or is replaced by a like period. There is no form for every
    /// column: an identifier's or a counter's mean moves on healthy data.
    ///
    /// The two means are compared at the precision a report is written at
    /// (4 decimals, 12 significant digits), as exact decimals, so a saved
    /// baseline decides as the live one did. A baseline mean of zero has no
    /// percentage: a mean still zero passes, and any other is
    /// [`NotEvaluated::ZeroBaseline`]. A mean near zero is compared as it is,
    /// so a small move can be a large percentage. A mean that left out values
    /// that are not finite numbers, on either side, is
    /// [`NotEvaluated::NotAssessed`]. Needs
    /// [`evaluate_against`](Self::evaluate_against).
    pub fn max_mean_change(mut self, column: impl Into<String>, percent: f64) -> Self {
        self.max_mean_change.insert(column.into(), percent);
        self
    }

    /// Allow the row count to fall at most `percent` (0..=100) of the
    /// baseline's `rows_processed` (#1291), so a truncated extract that keeps
    /// its header and its shares fails. Compares the exact row counts against
    /// the shortest decimal form of `percent`. Needs
    /// [`evaluate_against`](Self::evaluate_against).
    ///
    /// A scan that stopped early read a lower bound of its source's rows. So
    /// under [`PolicyScope::FullSource`], an incomplete scan of this report
    /// still decides a pass and an incomplete baseline still decides a
    /// failure, and the other outcome is unevaluated: the rows a scan did not
    /// read could make up the difference. With both scans incomplete the rule
    /// is unevaluated. An allowance of 100% passes whatever the scans missed,
    /// since a count cannot fall by more. A different column set does not
    /// stop it (#1459): a file wiped to a blank line or republished under a
    /// new header is decided, and the result's `baseline.schema` names the
    /// columns that differ.
    pub fn max_row_count_drop(mut self, percent: f64) -> Self {
        self.max_row_count_drop = Some(percent);
        self
    }

    /// Allow the row count to grow at most `percent` (0 or more) of the
    /// baseline's `rows_processed` (#1291), so a join that fans out or a file
    /// published twice fails. Compares the exact row counts against the
    /// shortest decimal form of `percent`. The mirror of
    /// [`max_row_count_drop`](Self::max_row_count_drop): an incomplete scan
    /// of this report still decides a failure, and an incomplete baseline a
    /// pass. Needs [`evaluate_against`](Self::evaluate_against).
    pub fn max_row_count_growth(mut self, percent: f64) -> Self {
        self.max_row_count_growth = Some(percent);
        self
    }

    /// Require each named column to be profiled. A column missing from the
    /// report fails only when the report shows its source lacks it: the run's
    /// column selection included the column, and the column set covers the
    /// whole source (see the [module docs](self)).
    pub fn require_columns<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.require_columns
            .extend(columns.into_iter().map(Into::into));
        self
    }

    /// Require the source's column set to match `columns` exactly (order
    /// ignored; needs no baseline, #1675).
    ///
    /// Produces one check per declared column (`expected`: `present`, in name
    /// order) and one failing check per extra column present in the report
    /// (`expected`: `absent`, in name order). An extra column already observed
    /// fails even on a partial scan or a column selection. Under
    /// [`PolicyScope::FullSource`], a report whose profiled columns may not be
    /// all of its source's (a `columns=` selection, an unrecorded selection,
    /// or an incomplete scan of a source that does not declare its columns up
    /// front) also gets one unnamed check left unevaluated, so it never passes
    /// unseen. Passing an empty list is refused by [`validate`](Self::validate).
    pub fn exact_columns<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.exact_columns = Some(columns.into_iter().map(Into::into).collect());
        self
    }

    /// Require every column the baseline profiled to be profiled still. The
    /// rule is about the columns the baseline recorded: a column its source
    /// held but it did not profile (a projection, or a key past a partial
    /// read) is not one it can require. Needs
    /// [`evaluate_against`](Self::evaluate_against).
    pub fn forbid_removed_columns(mut self) -> Self {
        self.forbid_removed_columns = true;
        self
    }

    /// Require the canonical values of each named column to match its
    /// baseline fingerprint. Names are literal. Requires a baseline.
    pub fn forbid_value_changes<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.forbid_value_changes
            .extend(columns.into_iter().map(Into::into));
        self
    }

    /// Require every non-null value of `column` to belong to `values` (#1067).
    ///
    /// Allowed values pass through the same canonical encoding `value_counts`
    /// uses (`"1"`, `"1.0"`, `"1e0"` collapse to `"1"`, `"01"` stays distinct,
    /// and text preserves case and surrounding spaces). A slash date is read in
    /// the day/month order the profiled column's slash dates were read in.
    pub fn allowed_values<I, S>(mut self, column: impl Into<String>, values: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut allowed = AllowedValues::default();
        for value in values {
            allowed.insert_text(value.as_ref());
        }
        self.allowed_values.insert(column.into(), allowed);
        self
    }

    pub(crate) fn allowed_values_canonical(
        mut self,
        column: String,
        values: AllowedValues,
    ) -> Self {
        self.allowed_values.insert(column, values);
        self
    }

    /// Forbid any non-null value absent from the baseline for each named column (#1067).
    /// Requires a baseline with a complete full-scan `value_counts` map.
    pub fn forbid_new_values<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.forbid_new_values
            .extend(columns.into_iter().map(Into::into));
        self
    }

    /// Bounds to count separately when evaluating the rules for each group.
    pub fn group_value_bounds_requirements(&self) -> BTreeMap<String, dataprof_core::ValueBounds> {
        self.groups
            .as_deref()
            .map(GroupPolicy::value_bounds_requirements)
            .unwrap_or_default()
    }

    /// Bounds to count for the table.
    pub fn value_bounds_requirements(&self) -> BTreeMap<String, dataprof_core::ValueBounds> {
        let mut bounds: BTreeMap<String, dataprof_core::ValueBounds> = BTreeMap::new();
        for (name, &min) in &self.min_value {
            bounds.entry(name.clone()).or_default().0 = Some(min);
        }
        for (name, &max) in &self.max_value {
            bounds.entry(name.clone()).or_default().1 = Some(max);
        }
        bounds
    }

    /// Columns that require `value_counts` for this policy, mapped to the
    /// minimum cap each column needs (`64` by default, raised to the allowed
    /// set size up to `1,024`).
    pub fn value_counts_requirements(&self) -> BTreeMap<String, usize> {
        let mut limits = BTreeMap::new();
        for (column, allowed) in &self.allowed_values {
            let needed = allowed.len().clamp(
                dataprof_core::DEFAULT_VALUE_COUNTS_LIMIT,
                dataprof_core::MAX_VALUE_COUNTS_LIMIT,
            );
            limits.insert(column.clone(), needed);
        }
        for column in &self.forbid_new_values {
            limits
                .entry(column.clone())
                .or_insert(dataprof_core::DEFAULT_VALUE_COUNTS_LIMIT);
        }
        if let Some(groups) = &self.groups {
            for (column, needed) in groups.value_counts_requirements() {
                let limit = limits.entry(column).or_insert(needed);
                *limit = needed.max(*limit);
            }
        }
        limits
    }

    /// Fail when any named date column's newest date (`max_datetime`) moves
    /// earlier than the baseline's (#1523). Needs
    /// [`evaluate_against`](Self::evaluate_against).
    ///
    /// Equal and later dates pass; an earlier date fails with the negative
    /// change in calendar days. Reading more rows can only push a column's
    /// newest date later once its date type and slash-date order are settled,
    /// so under [`PolicyScope::FullSource`] a pass requires complete baseline
    /// evidence plus a settled current column, and a failure requires complete
    /// current evidence plus a settled baseline column. Pair with a lag-aware
    /// [`max_date_age`](Self::max_date_age) ceiling to catch both frozen feeds
    /// and backward rollbacks inside the lag window.
    pub fn forbid_date_regression<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.forbid_date_regression
            .extend(columns.into_iter().map(Into::into));
        self
    }

    /// Fail on even one date written in a format absent from the baseline (0.17+).
    /// Padding is immaterial. Slash order must be demonstrated by the values: if
    /// the baseline proves none, either order alone passes.
    pub fn forbid_date_format_changes<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.forbid_date_format_changes
            .extend(columns.into_iter().map(Into::into));
        self
    }

    /// Fail when a named date column's lag behind the timeliness reference date
    /// (`reference_date - max_datetime`) exceeds the baseline's carried lag by
    /// more than `max_days` calendar days (#1533). Needs
    /// [`evaluate_against`](Self::evaluate_against).
    ///
    /// A source with a stable publication lag passes without hand-tuning a
    /// fixed [`max_date_age`](Self::max_date_age). When promoted through
    /// [`ProfileReport::for_promotion`], a column whose newest date did not
    /// advance carries its baseline lag forward so a stalled feed fails once
    /// its cumulative staleness exceeds `max_days`. A baseline written before
    /// 0.16 without `date_lag_days` leaves the check
    /// [`NotEvaluated::NotInBaseline`].
    pub fn max_date_lag_increase(mut self, column: impl Into<String>, max_days: u32) -> Self {
        self.max_date_lag_increase.insert(column.into(), max_days);
        self
    }

    /// Fail when the source's content has stayed the same for more than
    /// `max_days` calendar days (#1546), as a published file does when the job
    /// that refreshes it stops. It needs no date column. Needs
    /// [`evaluate_against`](Self::evaluate_against).
    ///
    /// The content is the same when both reports record the same
    /// `content_sha256`, or the same row count, columns and whole-row
    /// fingerprint, whatever the row order. The days run from
    /// [`ContentSeen::first`](crate::ContentSeen::first), which
    /// [`ProfileReport::for_promotion`] carries while the content stays the
    /// same, to the date of the report checked.
    ///
    /// Content that cannot be compared, such as a partial read or a nested
    /// column behind different bytes, leaves the check unevaluated rather than
    /// passed. So does unchanged content against a baseline written before
    /// 0.16, which is [`NotEvaluated::NotInBaseline`]. Both hold under either
    /// [`PolicyScope`].
    pub fn max_unchanged_days(mut self, max_days: u32) -> Self {
        self.max_unchanged_days = Some(max_days);
        self
    }

    /// Require every column the report profiled to be one the baseline
    /// profiled: a closed schema. Under [`PolicyScope::FullSource`], a report
    /// whose profiled columns may not be all of its source's also gets one
    /// check with no column, left unevaluated: a column selection that left
    /// columns out, one that was not recorded, or a column set covering part
    /// of the source. Needs [`evaluate_against`](Self::evaluate_against).
    pub fn forbid_added_columns(mut self) -> Self {
        self.forbid_added_columns = true;
        self
    }

    /// Fail when the report holds a finding with one of these codes (#1066),
    /// derived with the default [`FindingPolicy`] thresholds, as
    /// [`ProfileReport::findings`] derives them. One check per code, in code
    /// order. See the [module docs](self) for when a partial scan decides
    /// one.
    pub fn forbid_findings<I>(mut self, codes: I) -> Self
    where
        I: IntoIterator<Item = FindingCode>,
    {
        self.forbid_findings.extend(codes);
        self
    }

    /// Declare how the timeliness clocks of the baseline and the report may
    /// differ, for the rules about change that read the timeliness score: the
    /// overall score drop, when both sides assessed timeliness, and the
    /// timeliness score drop. Defaults to [`TimelinessClockRule::Fixed`]. A
    /// difference the rule does not allow, or a clock either side did not
    /// record, leaves those rules unevaluated on the setting
    /// `timeliness_clock`.
    pub fn timeliness_clock(mut self, rule: TimelinessClockRule) -> Self {
        self.timeliness_clock = rule;
        self
    }

    /// Set what the requirements are statements about. Defaults to
    /// [`PolicyScope::FullSource`].
    pub fn scope(mut self, scope: PolicyScope) -> Self {
        self.scope = scope;
        self
    }

    /// Check that the policy is evaluable, without needing a report.
    ///
    /// Callers that read a policy out of configuration should do this at
    /// startup rather than discovering a bad threshold on the first dataset.
    pub fn validate(&self) -> Result<(), PolicyError> {
        for columns in &self.unique_keys {
            if columns.is_empty() || columns.iter().collect::<BTreeSet<_>>().len() != columns.len()
            {
                return Err(PolicyError::InvalidUniqueKey(columns.clone()));
            }
        }
        if let Some(columns) = &self.exact_columns
            && columns.is_empty()
        {
            return Err(PolicyError::EmptyExactColumns);
        }
        if let Some(min) = self.min_quality_score {
            check_percentage(CheckCode::MinQualityScore, None, min)?;
        }
        for (dimension, min) in self.min_dimension_scores.values() {
            check_percentage(
                CheckCode::MinDimensionScore,
                Some(dimension.to_string()),
                *min,
            )?;
        }
        for (column, max) in &self.max_null_percentage {
            check_percentage(CheckCode::MaxNullPercentage, Some(column.clone()), *max)?;
        }
        if let Some(max) = self.max_null_percentage_any {
            check_percentage(CheckCode::MaxNullPercentage, None, max)?;
        }
        for (column, max) in &self.max_invalid_percentage {
            check_percentage(CheckCode::MaxInvalidPercentage, Some(column.clone()), *max)?;
        }
        if let Some(points) = self.max_quality_score_drop {
            check_percentage(CheckCode::MaxQualityScoreDrop, None, points)?;
        }
        for (dimension, points) in self.max_dimension_score_drops.values() {
            check_percentage(
                CheckCode::MaxDimensionScoreDrop,
                Some(dimension.to_string()),
                *points,
            )?;
        }
        for (column, points) in &self.max_null_percentage_increase {
            check_percentage(
                CheckCode::MaxNullPercentageIncrease,
                Some(column.clone()),
                *points,
            )?;
        }
        if let Some(points) = self.max_null_percentage_increase_any {
            check_percentage(CheckCode::MaxNullPercentageIncrease, None, points)?;
        }
        for (column, percent) in &self.max_distinct_drop {
            check_percentage(CheckCode::MaxDistinctDrop, Some(column.clone()), *percent)?;
        }
        if let Some(percent) = self.max_distinct_drop_any {
            check_percentage(CheckCode::MaxDistinctDrop, None, percent)?;
        }
        for (column, percent) in &self.max_mean_change {
            if !(percent.is_finite() && *percent >= 0.0) {
                return Err(PolicyError::ThresholdOutOfRange {
                    code: CheckCode::MaxMeanChange,
                    subject: Some(column.clone()),
                    value: *percent,
                });
            }
        }
        if let Some(percent) = self.max_row_count_drop {
            check_percentage(CheckCode::MaxRowCountDrop, None, percent)?;
        }
        if let Some(percent) = self.max_row_count_growth
            && !(percent.is_finite() && percent >= 0.0)
        {
            return Err(PolicyError::ThresholdOutOfRange {
                code: CheckCode::MaxRowCountGrowth,
                subject: None,
                value: percent,
            });
        }
        for (column, min) in &self.min_value {
            if !min.is_finite() {
                return Err(PolicyError::ThresholdOutOfRange {
                    code: CheckCode::MinValue,
                    subject: Some(column.clone()),
                    value: *min,
                });
            }
        }
        for (column, max) in &self.max_value {
            if !max.is_finite() {
                return Err(PolicyError::ThresholdOutOfRange {
                    code: CheckCode::MaxValue,
                    subject: Some(column.clone()),
                    value: *max,
                });
            }
        }
        for (code, bounds) in [
            (CheckCode::MinValue, &self.min_value),
            (CheckCode::MaxValue, &self.max_value),
        ] {
            for (column, &value) in bounds {
                if !bound_reads_as_itself(value) {
                    return Err(PolicyError::AmbiguousValueBound {
                        code,
                        column: column.clone(),
                        value,
                    });
                }
            }
        }
        for (column, &min) in &self.min_value {
            if let Some(&max) = self.max_value.get(column)
                && min > max
            {
                return Err(PolicyError::InvalidValueBounds {
                    column: column.clone(),
                    min,
                    max,
                });
            }
        }
        if let Some(groups) = &self.groups {
            groups.validate()?;
        }
        if self.is_empty() {
            return Err(PolicyError::NoRequirements);
        }
        Ok(())
    }

    /// Merge a group override's rules on top of these shared group rules (#1698).
    ///
    /// The exhaustive initializer makes each new rule choose a merge strategy.
    pub(super) fn merge_override(&self, overrides: &Self) -> Self {
        fn merge_map<V: Clone>(
            base: &BTreeMap<String, V>,
            over: &BTreeMap<String, V>,
        ) -> BTreeMap<String, V> {
            let mut merged = base.clone();
            for (column, limit) in over {
                merged.insert(column.clone(), limit.clone());
            }
            merged
        }
        fn merge_set<T: Clone + Ord>(base: &BTreeSet<T>, over: &BTreeSet<T>) -> BTreeSet<T> {
            base.union(over).cloned().collect()
        }

        Self {
            min_rows: overrides.min_rows.or(self.min_rows),
            min_quality_score: overrides.min_quality_score.or(self.min_quality_score),
            min_dimension_scores: merge_map(
                &self.min_dimension_scores,
                &overrides.min_dimension_scores,
            ),
            max_null_percentage: merge_map(
                &self.max_null_percentage,
                &overrides.max_null_percentage,
            ),
            max_null_percentage_any: overrides
                .max_null_percentage_any
                .or(self.max_null_percentage_any),
            max_null_count: merge_map(&self.max_null_count, &overrides.max_null_count),
            max_null_count_any: overrides.max_null_count_any.or(self.max_null_count_any),
            max_invalid_percentage: merge_map(
                &self.max_invalid_percentage,
                &overrides.max_invalid_percentage,
            ),
            max_invalid_count: merge_map(&self.max_invalid_count, &overrides.max_invalid_count),
            max_duplicate_rows: overrides.max_duplicate_rows.or(self.max_duplicate_rows),
            unique_columns: merge_set(&self.unique_columns, &overrides.unique_columns),
            unique_keys: merge_set(&self.unique_keys, &overrides.unique_keys),
            max_date_age: merge_map(&self.max_date_age, &overrides.max_date_age),
            max_date_gap: merge_map(&self.max_date_gap, &overrides.max_date_gap),
            min_value: merge_map(&self.min_value, &overrides.min_value),
            max_value: merge_map(&self.max_value, &overrides.max_value),
            column_types: merge_map(&self.column_types, &overrides.column_types),
            allowed_values: merge_map(&self.allowed_values, &overrides.allowed_values),
            require_metrics: self
                .require_metrics
                .iter()
                .chain(&overrides.require_metrics)
                .copied()
                .collect(),
            max_quality_score_drop: overrides
                .max_quality_score_drop
                .or(self.max_quality_score_drop),
            max_dimension_score_drops: merge_map(
                &self.max_dimension_score_drops,
                &overrides.max_dimension_score_drops,
            ),
            max_null_percentage_increase: merge_map(
                &self.max_null_percentage_increase,
                &overrides.max_null_percentage_increase,
            ),
            max_null_percentage_increase_any: overrides
                .max_null_percentage_increase_any
                .or(self.max_null_percentage_increase_any),
            max_null_count_increase: merge_map(
                &self.max_null_count_increase,
                &overrides.max_null_count_increase,
            ),
            max_null_count_increase_any: overrides
                .max_null_count_increase_any
                .or(self.max_null_count_increase_any),
            forbid_value_changes: merge_set(
                &self.forbid_value_changes,
                &overrides.forbid_value_changes,
            ),
            forbid_new_values: merge_set(&self.forbid_new_values, &overrides.forbid_new_values),
            forbid_date_regression: merge_set(
                &self.forbid_date_regression,
                &overrides.forbid_date_regression,
            ),
            forbid_date_format_changes: merge_set(
                &self.forbid_date_format_changes,
                &overrides.forbid_date_format_changes,
            ),
            max_date_lag_increase: merge_map(
                &self.max_date_lag_increase,
                &overrides.max_date_lag_increase,
            ),
            max_unchanged_days: overrides.max_unchanged_days.or(self.max_unchanged_days),
            max_distinct_drop: merge_map(&self.max_distinct_drop, &overrides.max_distinct_drop),
            max_distinct_drop_any: overrides
                .max_distinct_drop_any
                .or(self.max_distinct_drop_any),
            max_mean_change: merge_map(&self.max_mean_change, &overrides.max_mean_change),
            max_row_count_drop: overrides.max_row_count_drop.or(self.max_row_count_drop),
            max_row_count_growth: overrides.max_row_count_growth.or(self.max_row_count_growth),
            require_columns: merge_set(&self.require_columns, &overrides.require_columns),
            exact_columns: overrides
                .exact_columns
                .clone()
                .or_else(|| self.exact_columns.clone()),
            forbid_removed_columns: self.forbid_removed_columns || overrides.forbid_removed_columns,
            forbid_added_columns: self.forbid_added_columns || overrides.forbid_added_columns,
            forbid_findings: merge_set(&self.forbid_findings, &overrides.forbid_findings),
            groups: overrides.groups.clone().or_else(|| self.groups.clone()),
            timeliness_clock: self.timeliness_clock,
            scope: self.scope,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.min_rows.is_none()
            && self.min_quality_score.is_none()
            && self.min_dimension_scores.is_empty()
            && self.max_null_percentage.is_empty()
            && self.max_null_percentage_any.is_none()
            && self.max_null_count.is_empty()
            && self.max_null_count_any.is_none()
            && self.max_invalid_percentage.is_empty()
            && self.max_invalid_count.is_empty()
            && self.max_duplicate_rows.is_none()
            && self.unique_columns.is_empty()
            && self.unique_keys.is_empty()
            && self.max_date_age.is_empty()
            && self.max_date_gap.is_empty()
            && self.min_value.is_empty()
            && self.max_value.is_empty()
            && self.column_types.is_empty()
            && self.allowed_values.is_empty()
            && self.require_metrics.is_empty()
            && self.require_columns.is_empty()
            && self.exact_columns.is_none()
            && self.forbid_findings.is_empty()
            && self.groups.as_ref().is_none_or(|groups| groups.is_empty())
            && !self.has_change_rules()
    }

    /// Whether the policy states a rule about change from a baseline.
    pub(crate) fn has_change_rules(&self) -> bool {
        self.max_quality_score_drop.is_some()
            || !self.max_dimension_score_drops.is_empty()
            || !self.max_null_percentage_increase.is_empty()
            || self.max_null_percentage_increase_any.is_some()
            || !self.max_null_count_increase.is_empty()
            || self.max_null_count_increase_any.is_some()
            || !self.forbid_value_changes.is_empty()
            || !self.forbid_new_values.is_empty()
            || !self.forbid_date_regression.is_empty()
            || !self.forbid_date_format_changes.is_empty()
            || !self.max_date_lag_increase.is_empty()
            || self.max_unchanged_days.is_some()
            || !self.max_distinct_drop.is_empty()
            || self.max_distinct_drop_any.is_some()
            || !self.max_mean_change.is_empty()
            || self.max_row_count_drop.is_some()
            || self.max_row_count_growth.is_some()
            || self.forbid_removed_columns
            || self.forbid_added_columns
            || self
                .groups
                .as_ref()
                .is_some_and(|groups| groups.has_change_rules())
    }

    /// Evaluate the policy against a report.
    ///
    /// Returns the structured outcome. The report is not modified, nothing is
    /// printed, and the process is not exited: what to do about a failing gate
    /// is the caller's decision. A policy with a rule about change is a
    /// [`PolicyError::BaselineRequired`] here; use
    /// [`evaluate_against`](Self::evaluate_against).
    pub fn evaluate(&self, report: &ProfileReport) -> Result<GateResult, PolicyError> {
        self.validate()?;
        if self.has_change_rules() {
            return Err(PolicyError::BaselineRequired);
        }
        Ok(self.evaluate_without_baseline(report, false))
    }

    /// Evaluate the policy when the caller explicitly expects no baseline.
    /// Change rules are recorded as not applicable. The absolute rules
    /// alone decide the verdict, which passes if there are none.
    pub fn evaluate_first_run(&self, report: &ProfileReport) -> Result<GateResult, PolicyError> {
        self.validate()?;
        Ok(self.evaluate_without_baseline(report, true))
    }

    fn evaluate_without_baseline(
        &self,
        report: &ProfileReport,
        baseline_missing: bool,
    ) -> GateResult {
        let evidence = scan_evidence(&report.execution);
        let mut checks = self.absolute_checks(report);
        if baseline_missing {
            self.record_undecided_changes(
                &mut checks,
                evidence,
                &CheckStatus::NotApplicable,
                NO_BASELINE,
            );
        }
        checks.extend(self.group_checks(
            report,
            if baseline_missing {
                GroupBaseline::Missing
            } else {
                GroupBaseline::NotAsked
            },
        ));
        GateResult {
            schema_version: GATE_RESULT_SCHEMA_VERSION,
            verdict: verdict_of(&checks),
            scope: self.scope,
            evidence,
            checks,
            baseline: None,
            baseline_missing,
            generator: report.generator.clone(),
            source_identity: report.source_identity.clone(),
        }
    }

    /// Record each rule about change once with `status`, for a run or a group
    /// that has no baseline to compare with.
    fn record_undecided_changes(
        &self,
        checks: &mut Vec<Check>,
        evidence: Evidence,
        status: &CheckStatus,
        message: &str,
    ) {
        let mut record = |code, column: Option<&str>, dimension, expected| {
            checks.push(Check {
                code,
                column: column.map(str::to_owned),
                baseline_column: None,
                group: None,
                dimension,
                finding: None,
                findings: Vec::new(),
                key: None,
                unexpected_values: None,
                violation_count: None,
                expected,
                observed: None,
                scope: self.scope,
                evidence,
                bounds: None,
                baseline: None,
                status: status.clone(),
                message: message.to_string(),
            });
        };
        if let Some(points) = self.max_quality_score_drop {
            record(
                CheckCode::MaxQualityScoreDrop,
                None,
                None,
                score_drop_expectation(points),
            );
        }
        for dimension in QualityDimension::all() {
            if let Some((_, points)) = self.max_dimension_score_drops.get(&dimension.to_string()) {
                record(
                    CheckCode::MaxDimensionScoreDrop,
                    None,
                    Some(dimension),
                    score_drop_expectation(*points),
                );
            }
        }
        for (rule, percent) in [
            (RowCountRule::Drop, self.max_row_count_drop),
            (RowCountRule::Growth, self.max_row_count_growth),
        ] {
            if let Some(percent) = percent {
                let (code, expected) = rule.requirement(percent);
                record(code, None, None, expected);
            }
        }
        // Wildcards and schema rules need a baseline to enumerate subjects.
        // Record each of those rules once, without inventing a column.
        for (column, points) in &self.max_null_percentage_increase {
            record(
                CheckCode::MaxNullPercentageIncrease,
                Some(column),
                None,
                Expectation::ChangeAtMost {
                    value: MetricValue::Percentage(*points),
                },
            );
        }
        if let Some(points) = self.max_null_percentage_increase_any {
            record(
                CheckCode::MaxNullPercentageIncrease,
                None,
                None,
                Expectation::ChangeAtMost {
                    value: MetricValue::Percentage(points),
                },
            );
        }
        for (column, nulls) in &self.max_null_count_increase {
            record(
                CheckCode::MaxNullCountIncrease,
                Some(column),
                None,
                Expectation::ChangeAtMost {
                    value: MetricValue::Count(*nulls),
                },
            );
        }
        if let Some(nulls) = self.max_null_count_increase_any {
            record(
                CheckCode::MaxNullCountIncrease,
                None,
                None,
                Expectation::ChangeAtMost {
                    value: MetricValue::Count(nulls),
                },
            );
        }
        for column in &self.forbid_value_changes {
            record(
                CheckCode::ForbidValueChanges,
                Some(column),
                None,
                Expectation::Unchanged,
            );
        }
        for column in &self.forbid_new_values {
            record(
                CheckCode::ForbidNewValues,
                Some(column),
                None,
                Expectation::InBaseline,
            );
        }
        for column in &self.forbid_date_regression {
            record(
                CheckCode::ForbidDateRegression,
                Some(column),
                None,
                date_regression_expectation(),
            );
        }
        for column in &self.forbid_date_format_changes {
            record(
                CheckCode::ForbidDateFormatChanges,
                Some(column),
                None,
                Expectation::InBaseline,
            );
        }
        for (column, days) in &self.max_date_lag_increase {
            record(
                CheckCode::MaxDateLagIncrease,
                Some(column),
                None,
                date_lag_increase_expectation(*days),
            );
        }
        if let Some(days) = self.max_unchanged_days {
            record(
                CheckCode::MaxUnchangedDays,
                None,
                None,
                unchanged_days_expectation(days),
            );
        }
        for (column, percent) in &self.max_distinct_drop {
            record(
                CheckCode::MaxDistinctDrop,
                Some(column),
                None,
                distinct_drop_expectation(*percent),
            );
        }
        if let Some(percent) = self.max_distinct_drop_any {
            record(
                CheckCode::MaxDistinctDrop,
                None,
                None,
                distinct_drop_expectation(percent),
            );
        }
        for (column, percent) in &self.max_mean_change {
            record(
                CheckCode::MaxMeanChange,
                Some(column),
                None,
                mean_change_expectation(*percent),
            );
        }
        if self.forbid_removed_columns {
            record(
                CheckCode::ForbidRemovedColumn,
                None,
                None,
                Expectation::Present,
            );
        }
        if self.forbid_added_columns {
            record(
                CheckCode::ForbidAddedColumn,
                None,
                None,
                Expectation::InBaseline,
            );
        }
    }

    /// Evaluate the policy against a report and a baseline it is compared
    /// with.
    ///
    /// Every requirement is evaluated as [`evaluate`](Self::evaluate) does,
    /// then each rule about change, in a fixed order: the overall score, the
    /// dimensions in [`QualityDimension::all`] order, the row count drop and
    /// then growth, then for the null percentage increase, the null count
    /// increase and then the distinct drop rules the named columns in name
    /// order and every other shared column in the baseline's order.
    /// The baseline may come from a flat summary, which leaves what it did
    /// not record unrecorded. See the [module docs](self) for when a change
    /// is decided.
    pub fn evaluate_against(
        &self,
        report: &ProfileReport,
        baseline: &ReportSide,
    ) -> Result<GateResult, PolicyError> {
        self.validate()?;
        let current = ReportSide::from_report(report);
        let delta = ReportDelta::between_sides(baseline, &current);
        let mut checks = self.absolute_checks(report);
        checks.extend(self.change_checks(report, baseline, &current, &delta));
        checks.extend(self.group_checks(report, GroupBaseline::Side(baseline)));
        let diagnostics = schema_diagnostics(baseline, &current, &delta);
        Ok(GateResult {
            schema_version: GATE_RESULT_SCHEMA_VERSION,
            verdict: verdict_of(&checks),
            scope: self.scope,
            evidence: scan_evidence(&report.execution),
            checks,
            baseline: Some(BaselineComparison {
                reports: delta.reports,
                schema: delta.schema,
                diagnostics,
                timeliness_clock: self.timeliness_clock,
            }),
            baseline_missing: false,
            generator: report.generator.clone(),
            source_identity: report.source_identity.clone(),
        })
    }

    /// The rules about change alone, in evaluation order.
    fn change_checks(
        &self,
        report: &ProfileReport,
        baseline: &ReportSide,
        current: &ReportSide,
        delta: &ReportDelta,
    ) -> Vec<Check> {
        let identifiers = Sides {
            a: baseline.identifier_order(),
            b: current.identifier_order(),
        };
        let sides = Sides {
            a: baseline,
            b: current,
        };
        let mut checks = Vec::new();
        if let Some(points) = self.max_quality_score_drop {
            checks.push(self.score_drop_check(report, delta, &sides, &identifiers, None, points));
        }
        for dimension in QualityDimension::all() {
            if let Some((_, points)) = self.max_dimension_score_drops.get(&dimension.to_string()) {
                checks.push(self.score_drop_check(
                    report,
                    delta,
                    &sides,
                    &identifiers,
                    Some(dimension),
                    *points,
                ));
            }
        }
        if let Some(percent) = self.max_row_count_drop {
            checks.push(self.row_count_change_check(delta, RowCountRule::Drop, percent));
        }
        if let Some(percent) = self.max_row_count_growth {
            checks.push(self.row_count_change_check(delta, RowCountRule::Growth, percent));
        }
        checks.extend(self.null_increase_checks(delta, baseline, current));
        checks.extend(self.null_count_increase_checks(delta, baseline, current));
        checks.extend(self.fingerprint_checks(delta, &sides));
        checks.extend(self.forbid_new_values_checks(delta, &sides));
        checks.extend(self.date_regression_checks(delta, &sides));
        checks.extend(self.forbid_date_format_changes_checks(delta, &sides));
        checks.extend(self.date_lag_increase_checks(report, delta, &sides));
        if let Some(days) = self.max_unchanged_days {
            checks.push(self.unchanged_days_check(delta, &sides, days));
        }
        checks.extend(self.distinct_drop_checks(delta, baseline, current));
        checks.extend(self.mean_change_checks(delta, &sides));
        // Collected once, so a rule over every column does not rescan the
        // other side's columns for each one.
        let (baseline_names, current_names) = (column_names(baseline), column_names(current));
        if self.forbid_removed_columns {
            if baseline.columns().is_empty() {
                checks.push(self.unnamed_column_check(
                    CheckCode::ForbidRemovedColumn,
                    Expectation::Present,
                    baseline,
                    current,
                    CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline),
                    "the baseline has no columns, so there is none to look for",
                ));
            }
            for column in baseline.columns() {
                checks.push(self.forbid_removed_check(
                    baseline,
                    current,
                    &current_names,
                    &column.name,
                ));
            }
        }
        if self.forbid_added_columns {
            for column in current.columns() {
                checks.push(self.forbid_added_check(
                    baseline,
                    current,
                    &baseline_names,
                    &column.name,
                ));
            }
            // The per-column checks cover the columns the report found. When
            // those do not enumerate the source, a column the baseline lacked
            // may be among the ones it did not profile, which no per-column
            // check can name.
            if self.scope == PolicyScope::FullSource
                && let Some(reason) = unenumerated_columns(current)
            {
                checks.push(self.unprofiled_columns_check(baseline, current, reason));
            } else if current.columns().is_empty() {
                checks.push(self.unnamed_column_check(
                    CheckCode::ForbidAddedColumn,
                    Expectation::InBaseline,
                    baseline,
                    current,
                    CheckStatus::Passed,
                    "the report has no columns, so none was added",
                ));
            }
        }
        checks
    }

    fn fingerprint_checks(&self, delta: &ReportDelta, sides: &Sides<&ReportSide>) -> Vec<Check> {
        if self.forbid_value_changes.is_empty() {
            return Vec::new();
        }
        let baseline = columns_by_name(sides.a);
        let current = columns_by_name(sides.b);
        self.forbid_value_changes
            .iter()
            .map(|column| {
                let name = column.as_str();
                let mut check = Check {
                    code: CheckCode::ForbidValueChanges,
                    column: Some(column.clone()),
                    baseline_column: None,
                    group: None,
                    dimension: None,
                    finding: None,
                    findings: Vec::new(),
                    key: None,
                    unexpected_values: None,
                    violation_count: None,
                    expected: Expectation::Unchanged,
                    observed: None,
                    scope: self.scope,
                    evidence: delta.reports.b.evidence,
                    bounds: None,
                    baseline: Some(BaselineReading {
                        observed: None,
                        evidence: delta.reports.a.evidence,
                        change: None,
                        bounds: None,
                    }),
                    status: CheckStatus::Passed,
                    message: String::new(),
                };
                let subject = "this column's fingerprint";
                let Some(b) = current.get(name).copied() else {
                    return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
                };
                let (a, baseline_name) =
                    match find_baseline_column(sides.a, &baseline, sides.b, name) {
                        BaselineColumnMatch::Exact(col) => (col, name),
                        BaselineColumnMatch::Trimmed {
                            column: col,
                            name: matched,
                        } => {
                            check.baseline_column = Some(matched.to_string());
                            (col, matched)
                        }
                        BaselineColumnMatch::Ambiguous(candidates) => {
                            return ambiguous_baseline_check(check, candidates);
                        }
                        BaselineColumnMatch::Missing => {
                            return not_evaluated_change(
                                check,
                                NotEvaluated::NotInBaseline,
                                subject,
                            );
                        }
                    };
                if let Some(changed) =
                    pair_fingerprint_changed(delta, sides, baseline_name, name, a, b)
                {
                    if changed {
                        check.status = CheckStatus::Failed;
                        check.message =
                            "this column's fingerprint differs from the baseline".into();
                    } else {
                        check.message = "this column's fingerprint matches the baseline".into();
                    }
                    return check;
                }
                let reason = fingerprint_gap(delta, sides, baseline_name, name, a, b);
                not_evaluated_change(check, reason, subject)
            })
            .collect()
    }

    fn forbid_date_format_changes_checks(
        &self,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
    ) -> Vec<Check> {
        if self.forbid_date_format_changes.is_empty() {
            return Vec::new();
        }
        let baseline = columns_by_name(sides.a);
        let current = columns_by_name(sides.b);
        self.forbid_date_format_changes
            .iter()
            .map(|column| {
                let name = column.as_str();
                let mut check = Check {
                    code: CheckCode::ForbidDateFormatChanges,
                    column: Some(column.clone()),
                    baseline_column: None,
                    group: None,
                    dimension: None,
                    finding: None,
                    findings: Vec::new(),
                    key: None,
                    unexpected_values: None,
                    violation_count: None,
                    expected: Expectation::InBaseline,
                    observed: None,
                    scope: self.scope,
                    evidence: delta.reports.b.evidence,
                    bounds: None,
                    baseline: Some(BaselineReading {
                        observed: None,
                        evidence: delta.reports.a.evidence,
                        change: None,
                        bounds: None,
                    }),
                    status: CheckStatus::Passed,
                    message: String::new(),
                };
                let subject = "this column's date formats";
                let Some(b) = current.get(name).copied() else {
                    return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
                };
                let (a, baseline_name) =
                    match find_baseline_column(sides.a, &baseline, sides.b, name) {
                        BaselineColumnMatch::Exact(col) => (col, name),
                        BaselineColumnMatch::Trimmed {
                            column: col,
                            name: matched,
                        } => {
                            check.baseline_column = Some(matched.to_string());
                            (col, matched)
                        }
                        BaselineColumnMatch::Ambiguous(candidates) => {
                            return ambiguous_baseline_check(check, candidates);
                        }
                        BaselineColumnMatch::Missing => {
                            return not_evaluated_change(
                                check,
                                NotEvaluated::NotInBaseline,
                                subject,
                            );
                        }
                    };
                if !sides
                    .a
                    .struct_parent_nulls_comparable(baseline_name, sides.b, name)
                {
                    return not_evaluated_change(check, struct_parent_nulls_gap(), subject);
                }
                if !delta.paired_column_null_tokens_comparable(baseline_name, name) {
                    return not_evaluated_change(check, null_tokens_gap(), subject);
                }

                // Before the baseline's formats: native dates have none to
                // compare, whether or not the baseline recorded any.
                if [a, b].iter().any(|side| {
                    side.has_native_dates
                        || side
                            .native_type
                            .as_ref()
                            .is_some_and(NativeType::declares_date)
                }) {
                    check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                    check.message = "native dates have no text format to compare".into();
                    return check;
                }
                let Some(old) = &a.date_formats else {
                    check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
                    check.message =
                        "the baseline did not record date formats. Promote a new baseline".into();
                    return check;
                };
                if old.is_empty() {
                    return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
                }
                let Some(new) = b
                    .date_formats
                    .as_ref()
                    .filter(|formats| !formats.is_empty() && b.data_type == Some(DataType::Date))
                else {
                    check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                    check.message =
                        "this column has no recorded formats or is no longer typed as a date"
                            .into();
                    return check;
                };
                if sides.a.date_forms().is_none() || sides.a.date_forms() != sides.b.date_forms() {
                    return not_evaluated_change(
                        check,
                        NotEvaluated::DefinitionNotComparable {
                            definition: "date_forms".into(),
                        },
                        subject,
                    );
                }
                compare_date_formats(check, old, new, delta.reports.a.evidence)
            })
            .collect()
    }

    fn forbid_new_values_checks(
        &self,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
    ) -> Vec<Check> {
        if self.forbid_new_values.is_empty() {
            return Vec::new();
        }
        let baseline = columns_by_name(sides.a);
        let current = columns_by_name(sides.b);
        self.forbid_new_values
            .iter()
            .map(|column| {
                let name = column.as_str();
                let mut check = Check {
                    code: CheckCode::ForbidNewValues,
                    column: Some(column.clone()),
                    baseline_column: None,
                    group: None,
                    dimension: None,
                    finding: None,
                    findings: Vec::new(),
                    key: None,
                    unexpected_values: None,
                    violation_count: None,
                    expected: Expectation::InBaseline,
                    observed: None,
                    scope: self.scope,
                    evidence: delta.reports.b.evidence,
                    bounds: None,
                    baseline: Some(BaselineReading {
                        observed: None,
                        evidence: delta.reports.a.evidence,
                        change: None,
                        bounds: None,
                    }),
                    status: CheckStatus::Passed,
                    message: String::new(),
                };
                let subject = "this column's value counts";
                let Some(b) = current.get(name).copied() else {
                    return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
                };
                let (a, baseline_name) =
                    match find_baseline_column(sides.a, &baseline, sides.b, name) {
                        BaselineColumnMatch::Exact(col) => (col, name),
                        BaselineColumnMatch::Trimmed {
                            column: col,
                            name: matched,
                        } => {
                            check.baseline_column = Some(matched.to_string());
                            (col, matched)
                        }
                        BaselineColumnMatch::Ambiguous(candidates) => {
                            return ambiguous_baseline_check(check, candidates);
                        }
                        BaselineColumnMatch::Missing => {
                            return not_evaluated_change(
                                check,
                                NotEvaluated::NotInBaseline,
                                subject,
                            );
                        }
                    };
                if !sides
                    .a
                    .struct_parent_nulls_comparable(baseline_name, sides.b, name)
                {
                    return not_evaluated_change(check, struct_parent_nulls_gap(), subject);
                }
                if !delta.paired_column_null_tokens_comparable(baseline_name, name) {
                    return not_evaluated_change(check, null_tokens_gap(), subject);
                }
                let Some(base_counts) = a.value_counts.as_ref() else {
                    check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
                    check.message = "the baseline has no value counts for this column. Profile \
                                     the baseline with this column in value_counts."
                        .to_string();
                    return check;
                };
                let (base_values, base_order) = match base_counts {
                    dataprof_core::ColumnValueCounts::Complete {
                        values,
                        slash_date_order,
                        ..
                    } => (values, *slash_date_order),
                    dataprof_core::ColumnValueCounts::Exceeded { limit, .. } => {
                        check.status = CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount);
                        check.message = format!(
                            "the baseline's value counts exceeded the cap of {limit}. Profile \
                             the baseline again with a higher value_counts cap for this column."
                        );
                        return check;
                    }
                    dataprof_core::ColumnValueCounts::Withheld { reason, .. } => {
                        check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
                        check.message = format!(
                            "the baseline's value counts for this column were withheld \
                             (sensitive pattern: {reason})"
                        );
                        return check;
                    }
                    _ => {
                        check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
                        check.message =
                            "the baseline's value counts are in an unrecognized state".to_string();
                        return check;
                    }
                };
                if let (PolicyScope::FullSource, Some(gap)) =
                    (self.scope, delta.reports.a.evidence.gap())
                {
                    check.status =
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                    check.message = "the baseline did not read the full source, so unread \
                                     baseline rows may have contained values seen here"
                        .to_string();
                    return check;
                }
                let allowed: BTreeSet<&str> =
                    base_values.iter().map(|item| item.value.as_str()).collect();
                let allowed_count = allowed.len();
                if let Some(baseline_reading) = check.baseline.as_mut() {
                    baseline_reading.observed = Some(MetricValue::Count(allowed_count));
                }
                let Some(curr_counts) = b.value_counts.as_ref() else {
                    check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                    check.message = "value counts were not requested for this column. Profile \
                                     again with this column in value_counts."
                        .to_string();
                    return check;
                };
                match curr_counts {
                    dataprof_core::ColumnValueCounts::Withheld { reason, .. } => {
                        check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                        check.message = format!(
                            "value counts for this column were withheld (sensitive pattern: \
                             {reason})"
                        );
                    }
                    dataprof_core::ColumnValueCounts::Exceeded {
                        limit,
                        slash_date_order,
                        ..
                    } => {
                        if slash_readings_conflict(base_order, *slash_date_order) {
                            check.status =
                                CheckStatus::NotEvaluated(NotEvaluated::SlashOrderConflict);
                            check.message = SLASH_READINGS_CONFLICT.to_string();
                        } else if let (PolicyScope::FullSource, Some(gap)) =
                            (self.scope, delta.reports.b.evidence.gap())
                            && !date_order_settled(*slash_date_order)
                        {
                            check.status =
                                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                            check.message = UNSETTLED_SLASH_ORDER.to_string();
                        } else if *limit >= allowed_count {
                            check.status = CheckStatus::Failed;
                            check.unexpected_values = Some(UnexpectedValuesEvidence {
                                samples: Vec::new(),
                                distinct_unexpected: None,
                                unexpected_rows: None,
                                allowed_count,
                                limit: Some(*limit),
                            });
                            check.message = format!(
                                "more than {limit} distinct values were observed, exceeding the \
                                 baseline's {allowed_count} {}",
                                if allowed_count == 1 {
                                    "value"
                                } else {
                                    "values"
                                }
                            );
                        } else {
                            check.status =
                                CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount);
                            check.message =
                                if allowed_count <= dataprof_core::MAX_VALUE_COUNTS_LIMIT {
                                    format!(
                                        "value counts exceeded the cap of {limit} against \
                                     {allowed_count} baseline values. Raise the value_counts cap \
                                     for this column to at least {allowed_count}."
                                    )
                                } else {
                                    format!(
                                        "value counts exceeded the cap of {limit} against \
                                     {allowed_count} baseline values, which is above the maximum \
                                     cap of {}",
                                        dataprof_core::MAX_VALUE_COUNTS_LIMIT
                                    )
                                };
                        }
                    }
                    dataprof_core::ColumnValueCounts::Complete {
                        limit,
                        values,
                        slash_date_order,
                        ..
                    } => {
                        let mut unexpected: Vec<&dataprof_core::ValueCountItem> = values
                            .iter()
                            .filter(|item| !allowed.contains(item.value.as_str()))
                            .collect();
                        let any_unexpected = !unexpected.is_empty();
                        if slash_readings_conflict(base_order, *slash_date_order)
                            && drop_dates(&mut unexpected)
                        {
                            check.status =
                                CheckStatus::NotEvaluated(NotEvaluated::SlashOrderConflict);
                            check.message = SLASH_READINGS_CONFLICT.to_string();
                        } else if let (PolicyScope::FullSource, Some(gap)) =
                            (self.scope, delta.reports.b.evidence.gap())
                            && !date_order_settled(*slash_date_order)
                            && any_unexpected
                            && drop_dates(&mut unexpected)
                        {
                            check.status =
                                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                            check.message = UNSETTLED_SLASH_ORDER.to_string();
                        } else if !unexpected.is_empty() {
                            let distinct_unexpected = unexpected.len();
                            let unexpected_rows: usize =
                                unexpected.iter().map(|item| item.count).sum();
                            let samples: Vec<dataprof_core::ValueCountItem> =
                                unexpected.into_iter().take(5).cloned().collect();
                            check.status = CheckStatus::Failed;
                            check.observed = Some(MetricValue::Count(unexpected_rows));
                            check.message = format_unexpected_values_message(
                                "new",
                                "not in the baseline",
                                distinct_unexpected,
                                &samples,
                            );
                            check.unexpected_values = Some(UnexpectedValuesEvidence {
                                samples,
                                distinct_unexpected: Some(distinct_unexpected),
                                unexpected_rows: Some(unexpected_rows),
                                allowed_count,
                                limit: Some(*limit),
                            });
                        } else if let (PolicyScope::FullSource, Some(gap)) =
                            (self.scope, delta.reports.b.evidence.gap())
                        {
                            check.status =
                                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                            check.message = "no new value was observed, and the rows that were \
                                             not read may contain one"
                                .to_string();
                        } else {
                            check.observed = Some(MetricValue::Count(0));
                            check.message =
                                "all observed values were present in the baseline".to_string();
                        }
                    }
                    _ => {
                        check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                        check.message = "value counts are in an unrecognized state".to_string();
                    }
                }
                check
            })
            .collect()
    }

    fn allowed_values_check(
        &self,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        allowed: &AllowedValues,
    ) -> Check {
        let allowed_count = allowed.len();
        let mut check = Check {
            code: CheckCode::AllowedValues,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::InAllowedSet {
                value: MetricValue::Count(allowed_count),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let Some(counts) = profile.value_counts.as_ref() else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = "value counts were not requested for this column. Profile again with \
                             this column in value_counts."
                .to_string();
            return check;
        };
        match counts {
            dataprof_core::ColumnValueCounts::Withheld { reason, .. } => {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                check.message = format!(
                    "value counts for this column were withheld (sensitive pattern: {reason})"
                );
            }
            dataprof_core::ColumnValueCounts::Exceeded {
                limit,
                slash_date_order,
                ..
            } => {
                if let (PolicyScope::FullSource, Some(gap)) = (self.scope, scan.gap())
                    && !date_order_settled(*slash_date_order)
                {
                    check.status =
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                    check.message = UNSETTLED_SLASH_ORDER.to_string();
                } else if *limit >= allowed_count {
                    check.status = CheckStatus::Failed;
                    check.unexpected_values = Some(UnexpectedValuesEvidence {
                        samples: Vec::new(),
                        distinct_unexpected: None,
                        unexpected_rows: None,
                        allowed_count,
                        limit: Some(*limit),
                    });
                    check.message = format!(
                        "more than {limit} distinct values were observed, exceeding the allowed \
                         set of {allowed_count} {}",
                        if allowed_count == 1 {
                            "value"
                        } else {
                            "values"
                        }
                    );
                } else {
                    check.status = CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount);
                    check.message = if allowed_count <= dataprof_core::MAX_VALUE_COUNTS_LIMIT {
                        format!(
                            "value counts exceeded the cap of {limit} for an allowed set of \
                             {allowed_count} values. Raise the value_counts cap for this column \
                             to at least {allowed_count}."
                        )
                    } else {
                        format!(
                            "value counts exceeded the cap of {limit} for an allowed set of \
                             {allowed_count} values, which is above the maximum cap of {}",
                            dataprof_core::MAX_VALUE_COUNTS_LIMIT
                        )
                    };
                }
            }
            dataprof_core::ColumnValueCounts::Complete {
                limit,
                values,
                slash_date_order,
                ..
            } => {
                let decimal = profile
                    .native_type
                    .as_ref()
                    .is_some_and(NativeType::declares_decimal);
                let allowed_count = allowed.read_in(*slash_date_order, decimal).len();
                check.expected = Expectation::InAllowedSet {
                    value: MetricValue::Count(allowed_count),
                };
                let mut unexpected: Vec<&dataprof_core::ValueCountItem> = values
                    .iter()
                    .filter(|item| !allowed.contains(&item.value, *slash_date_order, decimal))
                    .collect();
                let any_unexpected = !unexpected.is_empty();
                if let (PolicyScope::FullSource, Some(gap)) = (self.scope, scan.gap())
                    && !date_order_settled(*slash_date_order)
                    && any_unexpected
                    && drop_dates(&mut unexpected)
                {
                    check.status =
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                    check.message = UNSETTLED_SLASH_ORDER.to_string();
                } else if !unexpected.is_empty() {
                    let distinct_unexpected = unexpected.len();
                    let unexpected_rows: usize = unexpected.iter().map(|item| item.count).sum();
                    let samples: Vec<dataprof_core::ValueCountItem> =
                        unexpected.into_iter().take(5).cloned().collect();
                    check.status = CheckStatus::Failed;
                    check.observed = Some(MetricValue::Count(unexpected_rows));
                    check.message = format_unexpected_values_message(
                        "unexpected",
                        "outside the allowed set",
                        distinct_unexpected,
                        &samples,
                    );
                    check.unexpected_values = Some(UnexpectedValuesEvidence {
                        samples,
                        distinct_unexpected: Some(distinct_unexpected),
                        unexpected_rows: Some(unexpected_rows),
                        allowed_count,
                        limit: Some(*limit),
                    });
                } else if let (PolicyScope::FullSource, Some(gap)) = (self.scope, scan.gap()) {
                    check.status =
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                    check.message = "no unexpected value was observed, and the rows that were not \
                                     read may contain one"
                        .to_string();
                } else {
                    check.observed = Some(MetricValue::Count(0));
                    check.message = "all observed values are in the allowed set".to_string();
                }
            }
            _ => {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                check.message = "value counts are in an unrecognized state".to_string();
            }
        }
        check
    }

    /// One check per named date column, in name order, requiring its newest
    /// date (`max_datetime`) not to move earlier than the baseline's (#1523).
    fn date_regression_checks(
        &self,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
    ) -> Vec<Check> {
        if self.forbid_date_regression.is_empty() {
            return Vec::new();
        }
        let columns = Sides {
            a: columns_by_name(sides.a),
            b: columns_by_name(sides.b),
        };
        self.forbid_date_regression
            .iter()
            .map(|column| self.date_regression_check(delta, sides, &columns, column))
            .collect()
    }

    fn date_regression_check(
        &self,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
        columns: &Sides<HashMap<&str, &ColumnSide>>,
        column: &str,
    ) -> Check {
        let subject = "this column's newest date";
        let b = columns.b.get(column).copied();
        let date_b = b.and_then(|side| side.date_stats.as_ref());
        let newest_b = date_b.and_then(|stats| stats.max_datetime);
        let evidence_b = match (newest_b, date_b) {
            (Some(_), Some(stats)) => delta.reports.b.evidence.and(stats.statistics_evidence),
            _ => delta.reports.b.evidence,
        };
        let mut check = Check {
            code: CheckCode::ForbidDateRegression,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: date_regression_expectation(),
            observed: newest_b.map(MetricValue::Date),
            scope: self.scope,
            evidence: evidence_b,
            bounds: None,
            baseline: Some(BaselineReading {
                observed: None,
                evidence: delta.reports.a.evidence,
                change: None,
                bounds: None,
            }),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(b) = b else {
            let exact_a = columns.a.get(column).copied();
            let date_a = exact_a.and_then(|side| side.date_stats.as_ref());
            let newest_a = date_a.and_then(|stats| stats.max_datetime);
            let evidence_a = match (newest_a, date_a) {
                (Some(_), Some(stats)) => delta.reports.a.evidence.and(stats.statistics_evidence),
                _ => delta.reports.a.evidence,
            };
            check.baseline = Some(BaselineReading {
                observed: newest_a.map(MetricValue::Date),
                evidence: evidence_a,
                change: None,
                bounds: None,
            });
            return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
        };
        let (a, baseline_name) = match find_baseline_column(sides.a, &columns.a, sides.b, column) {
            BaselineColumnMatch::Exact(col) => (col, column),
            BaselineColumnMatch::Trimmed { column: col, name } => {
                check.baseline_column = Some(name.to_string());
                (col, name)
            }
            BaselineColumnMatch::Ambiguous(candidates) => {
                return ambiguous_baseline_check(check, candidates);
            }
            BaselineColumnMatch::Missing => {
                return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
            }
        };
        let date_a = a.date_stats.as_ref();
        let newest_a = date_a.and_then(|stats| stats.max_datetime);
        let struct_ok = sides
            .a
            .struct_parent_nulls_comparable(baseline_name, sides.b, column);
        let tokens_ok = delta.paired_column_null_tokens_comparable(baseline_name, column);
        let nulls_comparable = struct_ok && tokens_ok;
        let evidence = Sides {
            a: match (newest_a, date_a) {
                (Some(_), Some(stats)) => delta.reports.a.evidence.and(stats.statistics_evidence),
                _ => delta.reports.a.evidence,
            },
            b: evidence_b,
        };
        let change = newest_a
            .zip(newest_b)
            .filter(|_| nulls_comparable)
            .map(|(a, b)| (b - a).num_days());
        check.baseline = Some(BaselineReading {
            observed: newest_a.map(MetricValue::Date),
            evidence: evidence.a,
            change: change.map(MetricValue::Days),
            bounds: None,
        });
        if !struct_ok && (newest_a.is_some() || newest_b.is_some()) {
            return not_evaluated_change(check, struct_parent_nulls_gap(), subject);
        }
        if !tokens_ok && (newest_a.is_some() || newest_b.is_some()) {
            return not_evaluated_change(check, null_tokens_gap(), subject);
        }
        if newest_b.is_none() {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = if date_b.is_some_and(|stats| stats.malformed) {
                "the newest date recorded for this column is not a YYYY-MM-DD date"
            } else if b.data_type == Some(DataType::Date) {
                "no newest date was recorded for this column"
            } else {
                "this column is not typed as a date, so it has no newest date"
            }
            .to_string();
            return check;
        }
        if newest_a.is_none() {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
            check.message = if date_a.is_some_and(|stats| stats.malformed) {
                "the baseline's newest date for this column is not a YYYY-MM-DD date"
            } else {
                "the baseline recorded no newest date for this column"
            }
            .to_string();
            return check;
        }
        if !struct_ok {
            return not_evaluated_change(check, struct_parent_nulls_gap(), subject);
        }
        if !tokens_ok {
            return not_evaluated_change(check, null_tokens_gap(), subject);
        }
        // Native date columns do not parse text grammars, so they compare
        // across `date_forms` revisions; text-inferred columns need the same
        // recorded grammar on both sides.
        let both_native_date = a
            .native_type
            .as_ref()
            .is_some_and(NativeType::declares_date)
            && b.native_type
                .as_ref()
                .is_some_and(NativeType::declares_date);
        if !both_native_date
            && (sides.a.date_forms().is_none() || sides.a.date_forms() != sides.b.date_forms())
        {
            return not_evaluated_change(
                check,
                NotEvaluated::DefinitionNotComparable {
                    definition: "date_forms".to_string(),
                },
                subject,
            );
        }
        let (Some(d_a), Some(d_b), Some(date_a), Some(date_b)) =
            (newest_a, newest_b, date_a, date_b)
        else {
            unreachable!("a decided rule has a newest date on both sides")
        };
        let satisfied = d_b >= d_a;
        let type_settled_a = date_type_settled(
            delta.reports.a.evidence,
            delta.metric_semantics.a.as_ref(),
            a,
        );
        let type_settled_b = date_type_settled(
            delta.reports.b.evidence,
            delta.metric_semantics.b.as_ref(),
            b,
        );
        let order_settled_a = date_order_settled(date_a.slash_date_order);
        let order_settled_b = date_order_settled(date_b.slash_date_order);
        let (status, message) = match self.scope {
            PolicyScope::Observed => {
                if satisfied {
                    (
                        CheckStatus::Passed,
                        "this column's newest date did not move earlier than the baseline's",
                    )
                } else {
                    (
                        CheckStatus::Failed,
                        "this column's newest date moved earlier than the baseline's",
                    )
                }
            }
            PolicyScope::FullSource => {
                if satisfied {
                    if let Some(gap) = evidence.a.gap() {
                        (
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                            "this column's newest date did not move earlier than the baseline's, \
                             and the values the baseline did not read may hold a newer one",
                        )
                    } else if let Some(gap) = evidence.b.gap()
                        && !(type_settled_b && order_settled_b)
                    {
                        let message = if !order_settled_b {
                            "this column's newest date did not move earlier than the baseline's, \
                             and the values that were not read may change the day and month order \
                             its slash dates are read in"
                        } else {
                            "this column's newest date did not move earlier than the baseline's, \
                             and the rows that were not read may hold values that are not dates, \
                             which would type the column as text"
                        };
                        (
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                            message,
                        )
                    } else {
                        (
                            CheckStatus::Passed,
                            "this column's newest date did not move earlier than the baseline's",
                        )
                    }
                } else if let Some(gap) = evidence.b.gap() {
                    (
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                        "this column's newest date moved earlier than the baseline's, and the \
                         values that were not read may hold a newer one",
                    )
                } else if let Some(gap) = evidence.a.gap()
                    && !(type_settled_a && order_settled_a)
                {
                    let message = if !order_settled_a {
                        "this column's newest date moved earlier than the baseline's, and the \
                         values the baseline did not read may change the day and month order its \
                         slash dates are read in"
                    } else {
                        "this column's newest date moved earlier than the baseline's, and the \
                         rows the baseline did not read may hold values that are not dates, which \
                         would type the column as text"
                    };
                    (
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                        message,
                    )
                } else {
                    (
                        CheckStatus::Failed,
                        "this column's newest date moved earlier than the baseline's",
                    )
                }
            }
        };
        check.status = status;
        check.message = message.to_string();
        check
    }

    /// One check per named date column, in name order, limiting how many
    /// calendar days its lag behind the timeliness reference date may grow
    /// beyond the baseline's carried lag (#1533).
    fn date_lag_increase_checks(
        &self,
        report: &ProfileReport,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
    ) -> Vec<Check> {
        if self.max_date_lag_increase.is_empty() {
            return Vec::new();
        }
        let columns = Sides {
            a: columns_by_name(sides.a),
            b: columns_by_name(sides.b),
        };
        self.max_date_lag_increase
            .iter()
            .map(|(column, days)| {
                self.date_lag_increase_check(report, delta, sides, &columns, column, *days)
            })
            .collect()
    }

    fn date_lag_increase_check(
        &self,
        report: &ProfileReport,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
        columns: &Sides<HashMap<&str, &ColumnSide>>,
        column: &str,
        max_days: u32,
    ) -> Check {
        let subject = "this column's date lag";
        let b = columns.b.get(column).copied();
        let date_b = b.and_then(|side| side.date_stats.as_ref());
        let newest_b = date_b.and_then(|stats| stats.max_datetime);
        let current_clock = report
            .quality
            .as_ref()
            .and_then(|quality| quality.metrics.timeliness.as_ref())
            .and_then(|timeliness| timeliness.clock);
        let current_lag = newest_b
            .zip(current_clock)
            .map(|(newest, clock)| (clock.reference_date - newest).num_days());
        let evidence_b = match (newest_b, date_b) {
            (Some(_), Some(stats)) => delta.reports.b.evidence.and(stats.statistics_evidence),
            _ => delta.reports.b.evidence,
        };
        let mut check = Check {
            code: CheckCode::MaxDateLagIncrease,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: date_lag_increase_expectation(max_days),
            observed: current_lag.map(MetricValue::Days),
            scope: self.scope,
            evidence: evidence_b,
            bounds: None,
            baseline: Some(BaselineReading {
                observed: None,
                evidence: delta.reports.a.evidence,
                change: None,
                bounds: None,
            }),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(b) = b else {
            let exact_a = columns.a.get(column).copied();
            let date_a = exact_a.and_then(|side| side.date_stats.as_ref());
            let newest_a = date_a.and_then(|stats| stats.max_datetime);
            let baseline_lag = date_a.and_then(|stats| stats.carried_lag_days);
            let evidence_a = match (newest_a, date_a) {
                (Some(_), Some(stats)) => delta.reports.a.evidence.and(stats.statistics_evidence),
                _ => delta.reports.a.evidence,
            };
            check.baseline = Some(BaselineReading {
                observed: baseline_lag.map(MetricValue::Days),
                evidence: evidence_a,
                change: None,
                bounds: None,
            });
            return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
        };
        let (a, baseline_name) = match find_baseline_column(sides.a, &columns.a, sides.b, column) {
            BaselineColumnMatch::Exact(col) => (col, column),
            BaselineColumnMatch::Trimmed { column: col, name } => {
                check.baseline_column = Some(name.to_string());
                (col, name)
            }
            BaselineColumnMatch::Ambiguous(candidates) => {
                return ambiguous_baseline_check(check, candidates);
            }
            BaselineColumnMatch::Missing => {
                return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
            }
        };
        let date_a = a.date_stats.as_ref();
        let newest_a = date_a.and_then(|stats| stats.max_datetime);
        let baseline_lag = date_a.and_then(|stats| stats.carried_lag_days);
        let struct_ok = sides
            .a
            .struct_parent_nulls_comparable(baseline_name, sides.b, column);
        let tokens_ok = delta.paired_column_null_tokens_comparable(baseline_name, column);
        let nulls_comparable = struct_ok && tokens_ok;
        let evidence = Sides {
            a: match (newest_a, date_a) {
                (Some(_), Some(stats)) => delta.reports.a.evidence.and(stats.statistics_evidence),
                _ => delta.reports.a.evidence,
            },
            b: evidence_b,
        };
        let change = baseline_lag
            .zip(current_lag)
            .filter(|_| nulls_comparable)
            .map(|(base, cur)| cur - base);
        check.baseline = Some(BaselineReading {
            observed: baseline_lag.map(MetricValue::Days),
            evidence: evidence.a,
            change: change.map(MetricValue::Days),
            bounds: None,
        });
        // A baseline that carries a lag compares only under the same null
        // definitions; that decides before a current column with no newest
        // date, which another vocabulary may be what emptied.
        if newest_a.is_some() && baseline_lag.is_some() {
            if !struct_ok {
                return not_evaluated_change(check, struct_parent_nulls_gap(), subject);
            }
            if !tokens_ok {
                return not_evaluated_change(check, null_tokens_gap(), subject);
            }
        }
        if newest_b.is_none() {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = if date_b.is_some_and(|stats| stats.malformed) {
                "the newest date recorded for this column is not a YYYY-MM-DD date"
            } else if b.data_type == Some(DataType::Date) {
                "no newest date was recorded for this column"
            } else {
                "this column is not typed as a date, so it has no newest date"
            }
            .to_string();
            return check;
        }
        if report.quality.is_none() {
            return unavailable_quality(check, report);
        }
        if current_clock.is_none() {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::SettingUnrecorded {
                setting: "timeliness_clock".to_string(),
            });
            check.message =
                "the report records no timeliness clock to measure the lag against".to_string();
            return check;
        }
        if newest_a.is_none() {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
            check.message = if date_a.is_some_and(|stats| stats.malformed) {
                "the baseline's newest date for this column is not a YYYY-MM-DD date"
            } else {
                "the baseline recorded no newest date for this column"
            }
            .to_string();
            return check;
        }
        if baseline_lag.is_none() {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
            check.message = "the baseline recorded no date lag for this column".to_string();
            return check;
        }
        if !struct_ok {
            return not_evaluated_change(check, struct_parent_nulls_gap(), subject);
        }
        if !tokens_ok {
            return not_evaluated_change(check, null_tokens_gap(), subject);
        }
        // Native date columns do not parse text grammars, so they compare
        // across `date_forms` revisions; text-inferred columns need the same
        // recorded grammar on both sides.
        let both_native_date = a
            .native_type
            .as_ref()
            .is_some_and(NativeType::declares_date)
            && b.native_type
                .as_ref()
                .is_some_and(NativeType::declares_date);
        if !both_native_date
            && (sides.a.date_forms().is_none() || sides.a.date_forms() != sides.b.date_forms())
        {
            return not_evaluated_change(
                check,
                NotEvaluated::DefinitionNotComparable {
                    definition: "date_forms".to_string(),
                },
                subject,
            );
        }
        let (Some(d_a), Some(base_lag), Some(cur_lag), Some(date_a), Some(date_b)) =
            (newest_a, baseline_lag, current_lag, date_a, date_b)
        else {
            unreachable!("a decided rule has a newest date and lag on both sides")
        };
        let satisfied = (cur_lag - base_lag) <= i64::from(max_days);
        let type_settled_a = date_type_settled(
            delta.reports.a.evidence,
            delta.metric_semantics.a.as_ref(),
            a,
        );
        let type_settled_b = date_type_settled(
            delta.reports.b.evidence,
            delta.metric_semantics.b.as_ref(),
            b,
        );
        let order_settled_a = date_order_settled(date_a.slash_date_order);
        let order_settled_b = date_order_settled(date_b.slash_date_order);
        let (status, message) = match self.scope {
            PolicyScope::Observed => {
                if satisfied {
                    (
                        CheckStatus::Passed,
                        "this column's date lag is within the allowed increase",
                    )
                } else {
                    (
                        CheckStatus::Failed,
                        "this column's date lag exceeded the allowed increase",
                    )
                }
            }
            PolicyScope::FullSource => {
                if satisfied {
                    if let Some(gap) = evidence.a.gap() {
                        (
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                            "this column's date lag is within the allowed increase, and the \
                             values the baseline did not read may hold a newer date",
                        )
                    } else if let Some(gap) = evidence.b.gap()
                        && !(type_settled_b && order_settled_b)
                    {
                        let message = if !order_settled_b {
                            "this column's date lag is within the allowed increase, and the \
                             values that were not read may change the day and month order its \
                             slash dates are read in"
                        } else {
                            "this column's date lag is within the allowed increase, and the rows \
                             that were not read may hold values that are not dates, which would \
                             type the column as text"
                        };
                        (
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                            message,
                        )
                    } else {
                        (
                            CheckStatus::Passed,
                            "this column's date lag is within the allowed increase",
                        )
                    }
                } else if let Some(gap) = evidence.b.gap() {
                    (
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                        "this column's date lag exceeded the allowed increase, and the values \
                         that were not read may hold a newer date",
                    )
                } else if let Some(gap) = evidence.a.gap() {
                    // When the baseline carried a lag strictly smaller than its
                    // own raw lag, unread rows on the baseline could have
                    // advanced its newest date and refreshed its carried lag
                    // upward, so a failure is not settled.
                    let baseline_lag_monotone =
                        delta.configuration.timeliness_clock.a.is_some_and(|clock| {
                            base_lag >= (clock.reference_date - d_a).num_days()
                        });
                    if !(type_settled_a && order_settled_a && baseline_lag_monotone) {
                        let message = if !order_settled_a {
                            "this column's date lag exceeded the allowed increase, and the \
                             values the baseline did not read may change the day and month order \
                             its slash dates are read in"
                        } else if !type_settled_a {
                            "this column's date lag exceeded the allowed increase, and the rows \
                             the baseline did not read may hold values that are not dates, which \
                             would type the column as text"
                        } else {
                            "this column's date lag exceeded the allowed increase, and the \
                             values the baseline did not read may have advanced its newest date \
                             and raised its carried lag"
                        };
                        (
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                            message,
                        )
                    } else {
                        (
                            CheckStatus::Failed,
                            "this column's date lag exceeded the allowed increase",
                        )
                    }
                } else {
                    (
                        CheckStatus::Failed,
                        "this column's date lag exceeded the allowed increase",
                    )
                }
            }
        };
        check.status = status;
        check.message = message.to_string();
        check
    }

    /// The requirements about the report alone, in their fixed order.
    fn absolute_checks(&self, report: &ProfileReport) -> Vec<Check> {
        let scan = scan_evidence(&report.execution);
        let mut checks = Vec::new();

        for metric in required_metrics_in_order(&self.require_metrics) {
            checks.push(self.require_metric_check(report, metric));
        }
        if !self.require_columns.is_empty() {
            let side = ReportSide::from_report(report);
            let names = column_names(&side);
            for column in &self.require_columns {
                checks.push(self.require_column_check(&side, &names, column));
            }
        }
        if let Some(exact) = &self.exact_columns {
            let side = ReportSide::from_report(report);
            let names = column_names(&side);
            for column in exact {
                checks.push(self.exact_column_present_check(&side, &names, column));
            }
            // Extra columns in sorted name order so every format and route
            // reports the same violations in a stable order.
            let extras: BTreeSet<&str> = side
                .columns()
                .iter()
                .map(|column| column.name.as_str())
                .filter(|name| !exact.contains(*name))
                .collect();
            for column in extras {
                checks.push(self.column_check(
                    CheckCode::ExactColumns,
                    column,
                    Expectation::Absent,
                    &side,
                    None,
                    CheckStatus::Failed,
                    "the source has a column that exact_columns does not list",
                ));
            }
            if self.scope == PolicyScope::FullSource
                && let Some(reason) = unenumerated_columns(&side)
            {
                checks.push(self.unprofiled_exact_columns_check(&side, reason));
            }
        }
        if let Some(min) = self.min_rows {
            checks.push(self.row_count_check(report, scan, min));
        }
        if let Some(min) = self.min_quality_score {
            checks.push(self.quality_score_check(report, scan, min));
        }
        for dimension in QualityDimension::all() {
            if let Some((_, min)) = self.min_dimension_scores.get(&dimension.to_string()) {
                checks.push(self.dimension_score_check(report, scan, dimension, *min));
            }
        }
        checks.extend(self.null_percentage_checks(report, scan));
        checks.extend(self.null_count_checks(report, scan));
        checks.extend(self.invalid_percentage_checks(report, scan));
        checks.extend(self.invalid_count_checks(report, scan));
        if let Some(max) = self.max_duplicate_rows {
            checks.push(self.duplicate_rows_check(report, scan, max));
        }
        for column in &self.unique_columns {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.unique_column_check(report, column, profile, scan));
        }
        for columns in self.unique_key_groups() {
            checks.push(self.unique_key_check(report, columns, scan));
        }
        for (column, days) in &self.max_date_age {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.date_age_check(report, column, profile, scan, *days));
        }
        for (column, days) in &self.max_date_gap {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.date_gap_check(report, column, profile, scan, *days));
        }
        for (column, min) in &self.min_value {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.value_bound_check(column, profile, scan, ValueBoundKind::Min, *min));
        }
        for (column, max) in &self.max_value {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.value_bound_check(column, profile, scan, ValueBoundKind::Max, *max));
        }
        for (column, expected) in &self.column_types {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.column_type_check(report, column, profile, scan, expected));
        }
        for (column, allowed) in &self.allowed_values {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.allowed_values_check(column, profile, scan, allowed));
        }
        if !self.forbid_findings.is_empty() {
            let input = FindingsInput::from(report);
            let findings = FindingPolicy::default().collect(&input);
            for &code in &self.forbid_findings {
                let sample = if input.reads_a_partial_sample(code) {
                    Evidence::Incomplete {
                        reason: EvidenceGap::QualitySampled,
                    }
                } else {
                    Evidence::Complete
                };
                checks.push(self.forbid_finding_check(report, &findings, scan.and(sample), code));
            }
        }
        checks
    }

    /// Decide one forbidden findings code.
    ///
    /// A finding present fails the check if unread rows cannot retract it
    /// under [`PolicyScope::FullSource`]. Shares and date findings that
    /// depend on an unsettled slash-date order can change. No finding passes only when the
    /// rule looked at all of the report and, unless it is about how the
    /// source was read ([`FindingReach::Read`]), the scan covers the source
    /// or the scope is [`PolicyScope::Observed`].
    fn forbid_finding_check(
        &self,
        report: &ProfileReport,
        result: &FindingsResult,
        scan: Evidence,
        code: FindingCode,
    ) -> Check {
        let found: Vec<Finding> = result
            .findings
            .iter()
            .filter(|finding| finding.code == code)
            .cloned()
            .collect();
        let skipped: Vec<UnevaluatedRule> = result
            .not_evaluated
            .iter()
            .filter(|rule| rule.code == code)
            .cloned()
            .collect();
        // A duplicate-row rule skipped over an estimate says what would let
        // it look (#1292).
        let estimated_duplicates = code == FindingCode::DuplicateRows
            && skipped
                .iter()
                .any(|rule| rule.reason == NotEvaluatedReason::Estimated);
        let reach = FindingReach::of(code);
        let evidence = match reach {
            FindingReach::Read => Evidence::Complete,
            FindingReach::Witness | FindingReach::DateWitness | FindingReach::Share => scan,
        };
        let gap = match self.scope {
            PolicyScope::FullSource => evidence.gap(),
            PolicyScope::Observed => None,
        };
        let (status, message) = match (found.is_empty(), gap) {
            (false, Some(EvidenceGap::QualitySampled)) if reach == FindingReach::Share => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                    gap: EvidenceGap::QualitySampled,
                }),
                "the finding holds for the retained sample of values, and the values outside \
                 it may change it",
            ),
            (false, Some(gap)) if reach == FindingReach::Share => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                "the finding holds for the rows read, and the rows that were not read may \
                 change it",
            ),
            (false, Some(gap))
                if reach == FindingReach::DateWitness
                    && scan_left_rows_out(scan)
                    && !date_finding_survives_slash_order(report, code) =>
            {
                (
                    CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                    UNSETTLED_SLASH_ORDER,
                )
            }
            (false, _) => (
                CheckStatus::Failed,
                "the report holds a finding the policy forbids",
            ),
            (true, _) if !skipped.is_empty() => (
                CheckStatus::NotEvaluated(NotEvaluated::FindingNotEvaluated { rules: skipped }),
                FINDING_NOT_EVALUATED,
            ),
            (true, Some(EvidenceGap::QualitySampled)) => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                    gap: EvidenceGap::QualitySampled,
                }),
                "the finding's rule found nothing in the retained sample of values, and the \
                 values outside it may hold it",
            ),
            (true, Some(gap)) => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                "the finding's rule found nothing in the rows read, and the rows that were not \
                 read may hold it",
            ),
            (true, None) => (
                CheckStatus::Passed,
                "the finding's rule looked and found nothing",
            ),
        };
        // Where the rule could not look, the zero it found elsewhere is not a
        // count of the report's findings.
        let observed = match status {
            CheckStatus::NotEvaluated(NotEvaluated::FindingNotEvaluated { .. }) => None,
            _ => Some(MetricValue::Count(found.len())),
        };
        Check {
            code: CheckCode::ForbidFinding,
            column: None,
            baseline_column: None,
            group: None,
            dimension: None,
            finding: Some(code),
            expected: Expectation::AtMost {
                value: MetricValue::Count(0),
            },
            observed,
            scope: self.scope,
            evidence,
            bounds: None,
            baseline: None,
            findings: found,
            key: None,
            unexpected_values: None,
            violation_count: None,
            status,
            message: with_exact_count_hint(message, report, estimated_duplicates),
        }
    }

    /// Decide a comparison whose observed value is an average or a ratio.
    ///
    /// Such a value, computed over part of a source, bounds nothing about the
    /// rest of it, so under [`PolicyScope::FullSource`] incomplete evidence
    /// leaves the requirement unevaluated in both directions. Under
    /// [`PolicyScope::Observed`] the question is about the data that was
    /// measured, so the comparison always stands.
    fn decide_aggregate(&self, evidence: Evidence, satisfied: bool) -> CheckStatus {
        match (self.scope, evidence.gap()) {
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if satisfied => CheckStatus::Passed,
            _ => CheckStatus::Failed,
        }
    }

    fn require_metric_check(&self, report: &ProfileReport, metric: RequiredMetric) -> Check {
        let dimension = match metric {
            RequiredMetric::Quality => None,
            RequiredMetric::Dimension(dimension) => Some(dimension),
        };
        // Availability is a property of the report, not of how much of the
        // source it covers: a sampled run still either analyzed the metric or
        // did not. So this check never consults evidence.
        let analyzed = match (report.quality.as_ref(), dimension) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(quality), Some(dimension)) => {
                quality.metrics.dimension_score(dimension).is_some()
            }
        };
        let message = match (analyzed, dimension) {
            (true, None) => "quality was analyzed",
            (false, None) => "the report carries no quality assessment",
            (true, Some(_)) => "the required dimension was assessed",
            (false, Some(_)) => "the required dimension was not assessed",
        };
        Check {
            code: CheckCode::RequireMetric,
            column: None,
            baseline_column: None,
            group: None,
            dimension,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::Analyzed,
            observed: None,
            scope: self.scope,
            evidence: Evidence::Complete,
            bounds: None,
            baseline: None,
            status: if analyzed {
                CheckStatus::Passed
            } else {
                CheckStatus::Failed
            },
            message: message.to_string(),
        }
    }

    /// The mirror of the duplicate-row rule: rows already read do not stop
    /// existing when more are read, so a scan that read at least `min` rows
    /// settles the requirement whatever it missed. Fewer is a failure only
    /// when the scan covered the whole source, or under
    /// [`PolicyScope::Observed`]; under [`PolicyScope::FullSource`] the rows
    /// that were not read may make up the difference.
    fn row_count_check(&self, report: &ProfileReport, scan: Evidence, min: usize) -> Check {
        let observed = report.execution.rows_processed;
        let status = match (self.scope, scan.gap()) {
            _ if observed >= min => CheckStatus::Passed,
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ => CheckStatus::Failed,
        };
        let message = match status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "the scan read at least the required number of rows",
            CheckStatus::Failed => "fewer rows were read than the required minimum",
            CheckStatus::NotEvaluated(_) => {
                "fewer rows were read than the required minimum, and the rows that were not \
                 read may make up the difference"
            }
        };
        Check {
            code: CheckCode::MinRows,
            column: None,
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtLeast {
                value: MetricValue::Count(min),
            },
            observed: Some(MetricValue::Count(observed)),
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status,
            message: message.to_string(),
        }
    }

    fn quality_score_check(&self, report: &ProfileReport, scan: Evidence, min: f64) -> Check {
        let mut check = Check {
            code: CheckCode::MinQualityScore,
            column: None,
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtLeast {
                value: MetricValue::Percentage(min),
            },
            observed: None,
            scope: self.scope,
            evidence: scan.and(quality_evidence(
                report.quality.as_ref(),
                Provenance::Overall,
            )),
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(quality) = report.quality.as_ref() else {
            return unavailable_quality(check, report);
        };
        let Some(score) = quality.score() else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message =
                "no quality dimension had anything to assess, so there is no overall score"
                    .to_string();
            return check;
        };
        check.observed = Some(MetricValue::Percentage(score));
        let bounds = quality
            .score_bounds()
            .and_then(|bounds| check_bounds(bounds, bounds.overall_score));
        self.decide_score(&mut check, score, min, bounds, "the overall quality score");
        if check.status == CheckStatus::Failed
            && let Some(detail) = failed_contributions_summary(quality, None)
        {
            check.message = format!("{} ({detail})", check.message);
        }
        check
    }

    fn dimension_score_check(
        &self,
        report: &ProfileReport,
        scan: Evidence,
        dimension: QualityDimension,
        min: f64,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::MinDimensionScore,
            column: None,
            baseline_column: None,
            group: None,
            dimension: Some(dimension),
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtLeast {
                value: MetricValue::Percentage(min),
            },
            observed: None,
            scope: self.scope,
            evidence: scan.and(quality_evidence(
                report.quality.as_ref(),
                Provenance::Dimension(dimension),
            )),
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(quality) = report.quality.as_ref() else {
            return unavailable_quality(check, report);
        };
        let Some(score) = quality
            .scores()
            .dimension_scores
            .get(&dimension.to_string())
            .copied()
            .flatten()
        else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = "this dimension had nothing to assess in this run".to_string();
            return check;
        };
        check.observed = Some(MetricValue::Percentage(score));
        let bounds = quality.score_bounds().and_then(|bounds| {
            check_bounds(
                bounds,
                bounds
                    .dimension_scores
                    .get(&dimension.to_string())
                    .copied()
                    .flatten(),
            )
        });
        self.decide_score(&mut check, score, min, bounds, "this dimension's score");
        if check.status == CheckStatus::Failed
            && let Some(detail) = failed_contributions_summary(quality, Some((dimension, score)))
        {
            check.message = format!("{} ({detail})", check.message);
        }
        check
    }

    /// Decide a minimum on a score, on its whole-source interval when the
    /// only gap in the evidence is the quality sample and the report bounds
    /// the score. The interval settles the requirement when it lies wholly on
    /// one side of the minimum; a minimum inside it is left unevaluated.
    ///
    /// The score, its bounds and the minimum are compared at the serialized
    /// precision, as the rules about change are: the result and the saved
    /// report show them at two decimals, so a raw comparison failed a score
    /// shown as meeting its minimum, and a reloaded report then passed (#1085).
    fn decide_score(
        &self,
        check: &mut Check,
        score: f64,
        min: f64,
        bounds: Option<CheckBounds>,
        subject: &str,
    ) {
        let sampled = check.evidence.gap() == Some(EvidenceGap::QualitySampled);
        let min = rounded_2(min);
        match bounds {
            Some(bounds) if self.scope == PolicyScope::FullSource && sampled => {
                check.bounds = Some(bounds);
                check.status = if rounded_2(bounds.lower) >= min {
                    CheckStatus::Passed
                } else if rounded_2(bounds.upper) < min {
                    CheckStatus::Failed
                } else {
                    CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                        gap: EvidenceGap::QualitySampled,
                    })
                };
                check.message = bounded_message(&check.status, subject);
            }
            _ => {
                check.status = self.decide_aggregate(check.evidence, rounded_2(score) >= min);
                check.message = aggregate_message(&check.status, subject);
            }
        }
    }

    /// One check per named column, in column-name order, then one per
    /// remaining profiled column when a wildcard limit is set, in report
    /// column order.
    ///
    /// The order is fixed by the data rather than by how the policy was
    /// written, so a policy read out of a JSON object — where key order is not
    /// preserved uniformly across languages — still evaluates identically.
    fn null_percentage_checks(&self, report: &ProfileReport, scan: Evidence) -> Vec<Check> {
        let mut checks = Vec::new();
        for (column, max) in &self.max_null_percentage {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.null_percentage_check(column, profile, scan, *max));
        }
        if let Some(max) = self.max_null_percentage_any {
            if report.column_profiles.is_empty() {
                checks.push(self.no_columns_check(
                    CheckCode::MaxNullPercentage,
                    MetricValue::Percentage(max),
                    scan,
                ));
            }
            for profile in &report.column_profiles {
                if !self.max_null_percentage.contains_key(&profile.name) {
                    checks.push(self.null_percentage_check(
                        &profile.name,
                        Some(profile),
                        scan,
                        max,
                    ));
                }
            }
        }
        checks
    }

    fn null_percentage_check(
        &self,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        max: f64,
    ) -> Check {
        // Null counts accumulate over every scanned row rather than over the
        // retained quality sample, so only the scan's own gap applies here.
        let mut check = Check {
            code: CheckCode::MaxNullPercentage,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Percentage(max),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let Some(percentage) = null_percentage(profile) else {
            // No value was read for the column, so "what share of its values
            // are null" has no answer. Zero rows is not zero percent.
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = "no values were read for this column".to_string();
            return check;
        };
        check.observed = Some(MetricValue::Percentage(percentage));
        // At the precision `observed` is shown at, as for scores (#1085).
        check.status =
            self.decide_aggregate(check.evidence, rounded_2(percentage) <= rounded_2(max));
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "this column's null percentage is within the allowance",
            CheckStatus::Failed => "this column's null percentage is above the allowance",
            CheckStatus::NotEvaluated(_) => {
                "the scan does not cover the whole source, and a null percentage over \
                 part of it bounds nothing about the rest"
            }
        }
        .to_string();
        check
    }

    /// The check of a rule over every column when the report has none, so the
    /// rule is never met by having nothing to look at.
    fn no_columns_check(&self, code: CheckCode, max: MetricValue, scan: Evidence) -> Check {
        let (reason, message) = match (self.scope, scan.gap()) {
            (PolicyScope::FullSource, Some(gap)) => (
                NotEvaluated::EvidenceIncomplete { gap },
                "no column was found in the part of the source the report read, and the rest \
                 may hold some",
            ),
            _ => (
                NotEvaluated::NotAssessed,
                "the report has no columns, so this rule had nothing to look at",
            ),
        };
        Check {
            code,
            column: None,
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost { value: max },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::NotEvaluated(reason),
            message: message.to_string(),
        }
    }

    /// The null-count ceilings, in the same order as the null-percentage
    /// ones: named columns in name order, then every other profiled column in
    /// report order.
    fn null_count_checks(&self, report: &ProfileReport, scan: Evidence) -> Vec<Check> {
        let mut checks = Vec::new();
        for (column, max) in &self.max_null_count {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.null_count_check(column, profile, scan, *max));
        }
        if let Some(max) = self.max_null_count_any {
            if report.column_profiles.is_empty() {
                checks.push(self.no_columns_check(
                    CheckCode::MaxNullCount,
                    MetricValue::Count(max),
                    scan,
                ));
            }
            for profile in &report.column_profiles {
                if !self.max_null_count.contains_key(&profile.name) {
                    checks.push(self.null_count_check(&profile.name, Some(profile), scan, max));
                }
            }
        }
        checks
    }

    /// A null count, like a duplicate count, only grows as more rows are read:
    /// nulls the scan witnessed above the allowance fail a full-source rule
    /// whatever the scan missed, and a count within it passes only when the
    /// scan covered the source. The count is exact, so nothing is rounded.
    /// Unlike a percentage, it has an answer when no value was read: zero.
    fn null_count_check(
        &self,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        max: usize,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::MaxNullCount,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Count(max),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let exceeded = profile.null_count > max;
        check.observed = Some(MetricValue::Count(profile.null_count));
        check.status = match (self.scope, scan.gap()) {
            (PolicyScope::FullSource, Some(_)) if exceeded => CheckStatus::Failed,
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if exceeded => CheckStatus::Failed,
            _ => CheckStatus::Passed,
        };
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "this column's null count is within the allowance",
            CheckStatus::Failed => "nulls were observed in this column above the allowance",
            CheckStatus::NotEvaluated(_) => {
                "no nulls above the allowance were observed in this column, and the rows \
                 that were not read may hold more"
            }
        }
        .to_string();
        check
    }

    /// One check per named column, in column-name order (#1514).
    fn invalid_percentage_checks(&self, report: &ProfileReport, scan: Evidence) -> Vec<Check> {
        let mut checks = Vec::new();
        for (column, max) in &self.max_invalid_percentage {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.invalid_percentage_check(column, profile, scan, *max));
        }
        checks
    }

    /// Bound the percentage of non-null values in a column that did not parse
    /// as its type, read from `invalid_count` (#1514).
    ///
    /// `invalid_count` of `None` means the check did not run (for example,
    /// statistics were skipped, or the column is typed as string, identifier,
    /// boolean, or nested) and is [`NotEvaluated::NotAssessed`], never a pass.
    /// `Some(0)` over at least one non-null value passes. Like
    /// [`null_percentage_check`](Self::null_percentage_check), the share is
    /// compared at the two decimals shown in the result, and under
    /// [`PolicyScope::FullSource`] an incomplete scan leaves it
    /// [`NotEvaluated::EvidenceIncomplete`].
    fn invalid_percentage_check(
        &self,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        max: f64,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::MaxInvalidPercentage,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Percentage(max),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let Some(invalid) = profile.invalid_count else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = format!(
                "{}{}",
                no_invalid_count_message(&profile.data_type),
                declared_text_note(profile)
            );
            return check;
        };
        let non_null = profile.total_count.saturating_sub(profile.null_count);
        if non_null == 0 {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = "no non-null values were read for this column".to_string();
            return check;
        }
        if invalid > non_null {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = INCONSISTENT_INVALID_COUNT.to_string();
            return check;
        }
        let percentage = invalid as f64 / non_null as f64 * PERCENTAGE_MAX;
        check.observed = Some(MetricValue::Percentage(percentage));
        // At the precision `observed` is shown at, as for null_percentage (#1085).
        check.status =
            self.decide_aggregate(check.evidence, rounded_2(percentage) <= rounded_2(max));
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "this column's invalid-value percentage is within the allowance",
            CheckStatus::Failed => "this column's invalid-value percentage is above the allowance",
            CheckStatus::NotEvaluated(_) => {
                "the scan does not cover the whole source, and an invalid-value percentage over \
                 part of it bounds nothing about the rest"
            }
        }
        .to_string();
        check
    }

    /// One check per named column, in column-name order (#1514).
    fn invalid_count_checks(&self, report: &ProfileReport, scan: Evidence) -> Vec<Check> {
        let mut checks = Vec::new();
        for (column, max) in &self.max_invalid_count {
            let profile = report
                .column_profiles
                .iter()
                .find(|candidate| &candidate.name == column);
            checks.push(self.invalid_count_check(column, profile, scan, *max));
        }
        checks
    }

    /// Unlike a null count, an invalid-value count does not only grow as more
    /// rows are read: it counts the values that did not parse as the type
    /// inferred from the rows read, and more rows can change that type. So a
    /// full-source rule decides only on a complete scan, either way. The count
    /// is exact, so nothing is rounded. `invalid_count` of `None`, or above
    /// the non-null values, is [`NotEvaluated::NotAssessed`], never a pass
    /// (#1514).
    fn invalid_count_check(
        &self,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        max: usize,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::MaxInvalidCount,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Count(max),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let Some(invalid) = profile.invalid_count else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = format!(
                "{}{}",
                no_invalid_count_message(&profile.data_type),
                declared_text_note(profile)
            );
            return check;
        };
        if invalid > profile.total_count.saturating_sub(profile.null_count) {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = INCONSISTENT_INVALID_COUNT.to_string();
            return check;
        }
        let exceeded = invalid > max;
        check.observed = Some(MetricValue::Count(invalid));
        check.status = match (self.scope, scan.gap()) {
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if exceeded => CheckStatus::Failed,
            _ => CheckStatus::Passed,
        };
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "this column's invalid-value count is within the allowance",
            CheckStatus::Failed => {
                "values that did not parse as this column's type were observed above the allowance"
            }
            CheckStatus::NotEvaluated(_) => {
                "the scan does not cover the whole source, and the rows that were not read can \
                 change both the column's type and its invalid-value count"
            }
        }
        .to_string();
        check
    }

    /// A duplicate count, like a null count, is a requirement that an incomplete scan
    /// can still settle in one direction: rows already witnessed as duplicates
    /// do not stop being duplicates when more rows are read, so an exact count
    /// above the allowance is a conclusive failure. A count at or below it is
    /// not a pass — the rows that were not read may hold more. An estimated
    /// count witnesses nothing and settles neither direction.
    fn duplicate_rows_check(&self, report: &ProfileReport, scan: Evidence, max: usize) -> Check {
        let mut check = Check {
            code: CheckCode::MaxDuplicateRows,
            column: None,
            baseline_column: None,
            group: None,
            dimension: Some(QualityDimension::Uniqueness),
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Count(max),
            },
            observed: None,
            scope: self.scope,
            evidence: scan.and(quality_evidence(
                report.quality.as_ref(),
                Provenance::Component("duplicate_rows"),
            )),
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(quality) = report.quality.as_ref() else {
            return unavailable_quality(check, report);
        };
        let Some(uniqueness) = quality
            .metrics
            .uniqueness
            .as_ref()
            .filter(|metrics| metrics.rows_checked > 0)
        else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = "no rows were scanned for duplicates in this run".to_string();
            return check;
        };
        let observed = uniqueness.duplicate_rows;
        let exceeded = observed > max;
        let estimated = uniqueness.duplicate_rows_approximate;
        if estimated {
            // The tracker fed every scanned row into the sketch. The quality
            // score groups estimates with samples, but coverage follows the scan.
            check.evidence = scan;
        }
        check.observed = Some(MetricValue::Count(observed));
        check.status = match (self.scope, check.evidence.gap()) {
            (_, _) if estimated => CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount),
            // A witnessed violation is a decision, whatever the scan missed.
            (PolicyScope::FullSource, Some(_)) if exceeded => CheckStatus::Failed,
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if exceeded => CheckStatus::Failed,
            _ => CheckStatus::Passed,
        };
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.to_string(),
            CheckStatus::Passed => "the duplicate-row count is within the allowance".to_string(),
            CheckStatus::Failed => "duplicate rows were observed above the allowance".to_string(),
            CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount) => {
                let rows = uniqueness.rows_checked;
                let configured = uniqueness
                    .duplicate_rows_exact_limit
                    .map(|limit| format!(". The configured limit was {limit} distinct rows"))
                    .unwrap_or_default();
                format!(
                    "the duplicate-row count is an estimate, which can neither witness \
                     duplicates above the allowance nor rule them out{configured}. Profile again \
                     with duplicate_rows_exact_limit set to at least {rows}, the rows checked \
                     (CLI: --duplicate-rows-exact-limit {rows})."
                )
            }
            CheckStatus::NotEvaluated(_) => {
                "no duplicate above the allowance was observed, and the rows that were not \
                 read may hold more"
                    .to_string()
            }
        };
        check
    }

    /// Whether a column's non-null values repeat. See
    /// [`unique_columns`](Self::unique_columns).
    fn unique_column_check(
        &self,
        report: &ProfileReport,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::UniqueColumn,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Count(0),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let Some(distinct) = profile.unique_count else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = "the report counted no distinct values for this column".to_string();
            return check;
        };
        if profile.unique_count_is_approximate != Some(false) {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount);
            check.message = "this column's distinct count is an estimate, or not recorded as \
                             exact, which can neither witness a repeated value nor rule one out"
                .to_string();
            if profile.unique_count_is_approximate == Some(true) {
                let values = profile.total_count.saturating_sub(profile.null_count);
                let requested = report
                    .analysis_settings
                    .as_ref()
                    .and_then(|settings| settings.unique_count_exact_limits.get(column));
                if let Some(limit) = requested {
                    check
                        .message
                        .push_str(&format!(". The configured limit was {limit}"));
                }
                check.message.push_str(&format!(
                    ". Profile again with unique_count_exact_limits={{ {column:?}: {values} }} \
                     to count up to the number of non-null values observed."
                ));
            }
            return check;
        }
        let values = profile.total_count.saturating_sub(profile.null_count);
        let repeated = values.saturating_sub(distinct);
        check.observed = Some(MetricValue::Count(repeated));
        check.status = match (self.scope, scan.gap()) {
            _ if repeated > 0 => CheckStatus::Failed,
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ => CheckStatus::Passed,
        };
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "no non-null value of this column occurs more than once",
            CheckStatus::Failed => "some non-null values of this column occur more than once",
            CheckStatus::NotEvaluated(_) => {
                "no value of this column was observed more than once, and the rows that were \
                 not read may repeat one"
            }
        }
        .to_string();
        check
    }

    fn unique_key_check(
        &self,
        report: &ProfileReport,
        columns: &[String],
        scan: Evidence,
    ) -> Check {
        let summary = report
            .composite_keys
            .iter()
            .flatten()
            .find(|summary| summary.columns == columns);
        let witnessed =
            summary.filter(|summary| summary.repeated_rows > 0 && !summary.slash_order_conflict);
        let mut check = Check {
            code: CheckCode::UniqueKey,
            column: None,
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: Some(UniqueKeyEvidence {
                columns: columns.to_vec(),
                repeats: witnessed.map(|summary| KeyRepeats {
                    distinct_repeated_keys: summary.distinct_repeated_keys,
                    sample_repeated_keys: summary.sample_repeated_keys.clone(),
                    samples_withheld: summary.samples_withheld.clone(),
                    is_exact: summary.is_exact,
                }),
            }),
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Count(0),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(summary) = summary else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message =
                "this key group was not counted. Profile again with this group in unique_keys."
                    .to_string();
            return check;
        };
        if summary.slash_order_conflict {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::SlashOrderConflict);
            check.message = "columns of this key hold ambiguous slash dates in opposite day and \
                             month orders. Write them in one order, or as ISO dates."
                .to_string();
        } else if witnessed.is_some() {
            check.observed = Some(MetricValue::Count(summary.repeated_rows));
            if let (PolicyScope::FullSource, Some(gap)) = (self.scope, scan.gap())
                && scan_left_rows_out(scan)
                && !summary.repeat_survives_slash_order.unwrap_or_else(|| {
                    !report.column_profiles.iter().any(|profile| {
                        columns.contains(&profile.name) && column_slash_order_can_change(profile)
                    })
                })
            {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                check.message = UNSETTLED_SLASH_ORDER.to_string();
            } else {
                check.status = CheckStatus::Failed;
                check.message = "some key tuples occur more than once".to_string();
            }
        } else if !summary.is_exact {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount);
            check.message = format!(
                "the key tracking limit was exceeded and no repeat was witnessed. Profile again \
                 with unique_keys_exact_limit set to at least {} (CLI: --unique-keys-exact-limit {}).",
                summary.rows_counted, summary.rows_counted
            );
        } else if let (PolicyScope::FullSource, Some(gap)) = (self.scope, scan.gap()) {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
            check.message =
                "no key tuple was observed more than once, and the rows that were not read may repeat one"
                    .to_string();
        } else {
            check.observed = Some(MetricValue::Count(0));
            check.message = "no key tuple occurs more than once".to_string();
        }
        check
    }

    /// How old a column's newest date may be, in days before the timeliness
    /// reference date. See [`max_date_age`](Self::max_date_age).
    fn date_age_check(
        &self,
        report: &ProfileReport,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        max_days: u32,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::MaxDateAge,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Days(i64::from(max_days)),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let (newest, slash_order) = match newest_date(profile) {
            NewestDate::Date { date, order } => (date, order),
            absent => {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                check.message = match absent {
                    NewestDate::Malformed => {
                        "the newest date recorded for this column is not a YYYY-MM-DD date"
                    }
                    _ if profile.data_type == DataType::Date => {
                        "no newest date was recorded for this column"
                    }
                    _ => "this column is not typed as a date, so it has no newest date",
                }
                .to_string();
                return check;
            }
        };
        check.evidence = scan.and(date_statistics_evidence(report, profile));
        let Some(quality) = report.quality.as_ref() else {
            return unavailable_quality(check, report);
        };
        let Some(clock) = quality
            .metrics
            .timeliness
            .as_ref()
            .and_then(|timeliness| timeliness.clock)
        else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::SettingUnrecorded {
                setting: "timeliness_clock".to_string(),
            });
            check.message =
                "the report records no timeliness clock to measure the age against".to_string();
            return check;
        };
        let age = (clock.reference_date - newest).num_days();
        check.observed = Some(MetricValue::Days(age));
        let fresh = age <= i64::from(max_days);
        // The newest date only moves forward as more values are read, so a
        // fresh one is a decision whatever the evidence missed, as long as
        // the values read keep the reading they were given. A date type
        // inferred from the rows read is one such reading: rows the scan did
        // not reach may hold text that types the column as text, and the
        // whole column then has no newest date (#1333). Slash dates are read
        // in an order the column's values decide (#811), and an order the
        // unread values can still change may move the dates already read.
        let type_settled = !scan_left_rows_out(scan)
            || profile
                .native_type
                .as_ref()
                .is_some_and(NativeType::declares_date);
        let order_settled = date_order_settled(slash_order);
        check.status = match (self.scope, check.evidence.gap()) {
            (PolicyScope::FullSource, Some(gap)) if !(fresh && type_settled && order_settled) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if fresh => CheckStatus::Passed,
            _ => CheckStatus::Failed,
        };
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "this column's newest date is within the allowed age",
            CheckStatus::Failed => "this column's newest date is older than the allowed age",
            CheckStatus::NotEvaluated(_) if fresh && !order_settled => {
                "the newest date read in this column is within the allowed age, and the values \
                 that were not read may change the day and month order its slash dates are \
                 read in"
            }
            CheckStatus::NotEvaluated(_) if fresh => {
                "the newest date read in this column is within the allowed age, and the rows \
                 that were not read may hold values that are not dates, which would type the \
                 column as text"
            }
            CheckStatus::NotEvaluated(_) => {
                "the newest date read in this column is older than the allowed age, and the \
                 values that were not read may hold a newer one"
            }
        }
        .to_string();
        check
    }

    /// How long a hole a column's dates may hold. See
    /// [`max_date_gap`](Self::max_date_gap).
    fn date_gap_check(
        &self,
        report: &ProfileReport,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        max_days: u32,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::MaxDateGap,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::AtMost {
                value: MetricValue::Days(i64::from(max_days)),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let gap = match &profile.stats {
            ColumnStats::DateTime(stats) => stats.largest_gap.as_ref().ok_or(
                if stats.max_datetime.is_empty() {
                    "no date was recorded for this column"
                } else {
                    "no largest gap was recorded for this column: the report predates it, or                      the column's dates span more years than the profiler tracks days for"
                },
            ),
            _ if profile.data_type == DataType::Date => Err("no date was recorded for this column"),
            _ => Err("this column is not typed as a date, so it has no gap between dates"),
        };
        let gap = match gap {
            Ok(gap) => gap,
            Err(message) => {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                check.message = message.to_string();
                return check;
            }
        };
        check.evidence = scan.and(date_statistics_evidence(report, profile));
        check.observed = Some(MetricValue::Days(gap.days));
        let within = gap.days <= i64::from(max_days);
        // Unread values can both fill a hole and open one past either edge,
        // so neither reading is a decision on part of the column.
        check.status = match (self.scope, check.evidence.gap()) {
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if within => CheckStatus::Passed,
            _ => CheckStatus::Failed,
        };
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.into(),
            CheckStatus::Passed => format!(
                "this column's largest gap between dates, {} days from {} to {}, is within the                  allowance",
                gap.days, gap.from, gap.to
            ),
            CheckStatus::Failed => format!(
                "this column's dates hold a gap of {} days from {} to {}, longer than allowed",
                gap.days, gap.from, gap.to
            ),
            CheckStatus::NotEvaluated(_) if within => format!(
                "the largest gap between the dates read in this column, {} days, is within the                  allowance, and the values that were not read may open a longer one",
                gap.days
            ),
            CheckStatus::NotEvaluated(_) => format!(
                "the dates read in this column hold a gap of {} days from {} to {}, and the                  values that were not read may fill it",
                gap.days, gap.from, gap.to
            ),
        };
        check
    }

    /// Evaluate a declared lower or upper value bound on one numeric column.
    ///
    /// An extreme read outside the bound fails under either scope and on any
    /// evidence, because unread rows cannot retract a witnessed value. An
    /// extreme within the bound passes on a complete scan or under
    /// [`PolicyScope::Observed`], and is [`NotEvaluated::EvidenceIncomplete`]
    /// under [`PolicyScope::FullSource`] when the scan left rows out.
    fn value_bound_check(
        &self,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        kind: ValueBoundKind,
        bound: f64,
    ) -> Check {
        let bound = normalize_zero(bound);
        let (code, expected) = match kind {
            ValueBoundKind::Min => (
                CheckCode::MinValue,
                Expectation::AtLeast {
                    value: MetricValue::Value(bound),
                },
            ),
            ValueBoundKind::Max => (
                CheckCode::MaxValue,
                Expectation::AtMost {
                    value: MetricValue::Value(bound),
                },
            ),
        };
        let mut check = Check {
            code,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected,
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        let ColumnStats::Numeric(stats) = &profile.stats else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            let reason = match profile.data_type {
                DataType::Integer | DataType::Float => {
                    "no numeric statistics were recorded for this column"
                }
                DataType::Date => "this column is typed as a date, so it has no numeric statistics",
                DataType::Boolean => {
                    "this column is typed as boolean, so it has no numeric statistics"
                }
                DataType::Nested => "this column is nested, so it has no numeric statistics",
                DataType::String | DataType::Identifier => {
                    "this column is not typed as numeric, so it has no numeric statistics"
                }
            };
            check.message = format!("{reason}{}", declared_text_note(profile));
            return check;
        };

        // The exact extreme, when `observed` (an f64) cannot show it: past
        // 2^53 a failing maximum would otherwise read as equal to its bound.
        let mut exact_note = None;
        let (violated, observed) = if let Some(exact) = stats.exact.as_ref() {
            let exact_text = match kind {
                ValueBoundKind::Min => exact.min.as_str(),
                ValueBoundKind::Max => exact.max.as_str(),
            };
            let Some(ordering) = cmp_decimal_to_f64(exact_text, bound) else {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                check.message =
                    "the exact extreme recorded for this column is not a valid decimal number"
                        .to_string();
                return check;
            };
            let violated = match kind {
                ValueBoundKind::Min => ordering.is_lt(),
                ValueBoundKind::Max => ordering.is_gt(),
            };
            let observed = exact_text
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .map(normalize_zero);
            if observed.and_then(|v| cmp_decimal_to_f64(exact_text, v))
                != Some(std::cmp::Ordering::Equal)
            {
                exact_note = Some(exact_text.trim().to_string());
            }
            (violated, observed.map(MetricValue::Value))
        } else {
            let raw = match kind {
                ValueBoundKind::Min => stats.min,
                ValueBoundKind::Max => stats.max,
            };
            if !raw.is_finite() {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                check.message = "the extreme recorded for this column is not finite".to_string();
                return check;
            }
            let shown = normalize_zero(settled_rounded_4(raw));
            let violated = match kind {
                ValueBoundKind::Min => shown < bound,
                ValueBoundKind::Max => shown > bound,
            };
            (violated, Some(MetricValue::Value(shown)))
        };

        let invalid = profile.invalid_count;
        check.observed = observed;
        check.status = if violated {
            CheckStatus::Failed
        } else if invalid != Some(0) {
            CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
        } else {
            match (self.scope, scan.gap()) {
                (PolicyScope::FullSource, Some(gap)) => {
                    CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
                }
                _ => CheckStatus::Passed,
            }
        };
        check.message = match (kind, &check.status) {
            (_, CheckStatus::NotApplicable) => NO_BASELINE.to_string(),
            (ValueBoundKind::Min, CheckStatus::Passed) => {
                "this column's minimum value is within the lower bound".to_string()
            }
            (ValueBoundKind::Min, CheckStatus::Failed) => {
                "a value below the lower bound was observed in this column".to_string()
            }
            (ValueBoundKind::Min, CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)) => {
                match invalid {
                    Some(1) => "no value below the lower bound was observed among parsed values, \
                                but 1 non-null value did not parse as a number and was excluded"
                        .to_string(),
                    Some(count) => format!(
                        "no value below the lower bound was observed among parsed values, \
                         but {count} non-null values did not parse as numbers and were excluded"
                    ),
                    None => "the report did not record an invalid-value count for this column, so \
                             values excluded from the numeric statistics cannot be ruled out"
                        .to_string(),
                }
            }
            (ValueBoundKind::Min, CheckStatus::NotEvaluated(_)) => {
                "no value below the lower bound was observed in this column, and the rows that \
                 were not read may hold one"
                    .to_string()
            }
            (ValueBoundKind::Max, CheckStatus::Passed) => {
                "this column's maximum value is within the upper bound".to_string()
            }
            (ValueBoundKind::Max, CheckStatus::Failed) => {
                "a value above the upper bound was observed in this column".to_string()
            }
            (ValueBoundKind::Max, CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)) => {
                match invalid {
                    Some(1) => "no value above the upper bound was observed among parsed values, \
                                but 1 non-null value did not parse as a number and was excluded"
                        .to_string(),
                    Some(count) => format!(
                        "no value above the upper bound was observed among parsed values, \
                         but {count} non-null values did not parse as numbers and were excluded"
                    ),
                    None => "the report did not record an invalid-value count for this column, so \
                             values excluded from the numeric statistics cannot be ruled out"
                        .to_string(),
                }
            }
            (ValueBoundKind::Max, CheckStatus::NotEvaluated(_)) => {
                "no value above the upper bound was observed in this column, and the rows that \
                 were not read may hold one"
                    .to_string()
            }
        };
        if violated && let Some(counts) = profile.value_bounds {
            let (declared, count, direction) = match kind {
                ValueBoundKind::Min => (counts.min, counts.below_min, "below the lower bound"),
                ValueBoundKind::Max => (counts.max, counts.above_max, "above the upper bound"),
            };
            if declared == Some(bound) {
                check.violation_count = Some(count);
                let noun = if count == 1 { "value" } else { "values" };
                let coverage = if scan.is_complete() {
                    "in this column"
                } else {
                    "in the rows scanned (partial scan)"
                };
                check.message = format!("{count} {noun} {direction} {coverage}");
            }
        }
        if let Some(exact) = exact_note {
            let extreme = match kind {
                ValueBoundKind::Min => "minimum",
                ValueBoundKind::Max => "maximum",
            };
            check.message = format!("{}; the exact {extreme} is {exact}", check.message);
        }
        check
    }

    /// Evaluate a declared column type contract on one named column (#1025).
    ///
    /// Uses the same populated condition (`null_count < total_count`) as
    /// `ColumnSide::established_type`, so an all-null or zero-row column
    /// establishes no type and is [`NotEvaluated::NotAssessed`]. A declared
    /// [`DataType::String`] also accepts [`DataType::Identifier`];
    /// every other declared type requires an exact match.
    ///
    /// Under [`PolicyScope::FullSource`], a type declared by a fixed non-text
    /// source schema ([`NativeType::declares_fixed_type`]) decides on any
    /// scan, whereas a type inferred from text needs a complete scan and
    /// full-value classification.
    fn column_type_check(
        &self,
        report: &ProfileReport,
        column: &str,
        profile: Option<&ColumnProfile>,
        scan: Evidence,
        expected: &DataType,
    ) -> Check {
        let mut check = Check {
            code: CheckCode::ColumnType,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::IsType {
                value: MetricValue::Type(expected.name()),
            },
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(profile) = profile else {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled);
            check.message = "this column has no profile in the report".to_string();
            return check;
        };
        if profile.null_count >= profile.total_count {
            check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
            check.message = if profile.total_count == 0 {
                "this column has no rows, so it establishes no type"
            } else {
                "an all-null column establishes no type"
            }
            .to_string();
            return check;
        }

        let non_null = profile.total_count - profile.null_count;
        let schema_settled = profile
            .native_type
            .as_ref()
            .is_some_and(NativeType::declares_fixed_type);
        // A report that records `value_facts` typed the column from every
        // value read (#788). Before that, `type_homogeneity` classified the
        // values the type was inferred from: short of the non-null count it
        // says a sample typed the column, and absent it says nothing, which
        // is not read as complete.
        let classification = if schema_settled
            || report
                .metric_semantics
                .as_ref()
                .and_then(|semantics| semantics.value_facts)
                == Some(ValueFacts::ScanTallies)
        {
            Evidence::Complete
        } else {
            match profile.type_homogeneity {
                Some(forms) if forms.classified_count() >= non_null => Evidence::Complete,
                Some(_) => Evidence::Incomplete {
                    reason: EvidenceGap::QualitySampled,
                },
                None => Evidence::Incomplete {
                    reason: EvidenceGap::CoverageUnrecorded,
                },
            }
        };
        let type_sampled = classification.gap() == Some(EvidenceGap::QualitySampled);
        check.evidence = scan.and(classification);
        check.observed = Some(MetricValue::Type(profile.data_type.name()));

        let matches = profile.data_type == *expected
            || (*expected == DataType::String && profile.data_type == DataType::Identifier);
        let type_settled = check.evidence.gap().is_none() || schema_settled;
        check.status = match (self.scope, check.evidence.gap()) {
            (PolicyScope::FullSource, Some(gap)) if !type_settled => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if matches => CheckStatus::Passed,
            _ => CheckStatus::Failed,
        };

        let identifier_hint = profile.data_type == DataType::Identifier
            && report.semantic_hint_bindings.iter().any(|binding| {
                binding.kind == SemanticHintKind::Identifier && binding.column == column
            });
        let reading = if identifier_hint {
            "typed identifier because identifier_columns names it".to_string()
        } else {
            match profile.native_type.as_ref() {
                Some(native) => format!(
                    "inferred as {} from {} {}",
                    profile.data_type.name(),
                    native.system,
                    native.name
                ),
                None => format!("inferred as {}", profile.data_type.name()),
            }
        };
        let expected_name = expected.name();
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.to_string(),
            CheckStatus::Passed
                if *expected == DataType::String && profile.data_type == DataType::Identifier =>
            {
                format!("this column is {reading}, which satisfies {expected_name}")
            }
            CheckStatus::Passed => {
                format!("this column is {reading}, matching {expected_name}")
            }
            CheckStatus::Failed if identifier_hint => format!(
                "this column is {reading}, expected {expected_name}. Declare identifier to match \
                 the reported type, or drop the hint to infer the type from the source"
            ),
            CheckStatus::Failed => match profile.invalid_count {
                Some(invalid) if invalid > 0 => {
                    let detail = match (&profile.data_type, invalid) {
                        (DataType::Integer | DataType::Float, 1) => {
                            "1 non-null value did not parse as a number".to_string()
                        }
                        (DataType::Integer | DataType::Float, count) => {
                            format!("{count} non-null values did not parse as numbers")
                        }
                        (DataType::Date, 1) => {
                            "1 non-null value did not parse as a date".to_string()
                        }
                        (DataType::Date, count) => {
                            format!("{count} non-null values did not parse as dates")
                        }
                        (_, 1) => "1 non-null value did not parse".to_string(),
                        (_, count) => format!("{count} non-null values did not parse"),
                    };
                    format!("this column is {reading}, expected {expected_name} ({detail})")
                }
                _ => format!(
                    "this column is {reading}, expected {expected_name}{}",
                    declared_text_note(profile)
                ),
            },
            CheckStatus::NotEvaluated(_) if identifier_hint => format!(
                "this column is {reading}. The report has insufficient evidence to decide this \
                 check for the full source"
            ),
            CheckStatus::NotEvaluated(_)
                if classification.gap() == Some(EvidenceGap::CoverageUnrecorded) =>
            {
                format!(
                    "this column was {reading}, and the report does not record whether every                      value read was classified; a retained sample may have typed it"
                )
            }
            CheckStatus::NotEvaluated(_) if type_sampled => {
                format!(
                    "this column was {reading} from a retained sample; values outside the sample \
                     may change its inferred type"
                )
            }
            CheckStatus::NotEvaluated(_) => {
                format!(
                    "this column was {reading} on the rows read; rows that were not read may \
                     change its inferred type"
                )
            }
        };
        check
    }

    /// How far a score may drop below the baseline's. Both sides are read
    /// from the delta, at their serialized precision, so the decision is the
    /// one a saved report and its baseline document reproduce.
    fn score_drop_check(
        &self,
        report: &ProfileReport,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
        identifiers: &Sides<Option<&[String]>>,
        dimension: Option<QualityDimension>,
        points: f64,
    ) -> Check {
        let (code, change, subject) = match dimension {
            None => (
                CheckCode::MaxQualityScoreDrop,
                &delta.quality_score,
                "the overall quality score",
            ),
            Some(dimension) => (
                CheckCode::MaxDimensionScoreDrop,
                &delta
                    .dimensions
                    .iter()
                    .find(|change| change.dimension == dimension)
                    .expect("a delta lists every dimension this build knows")
                    .score,
                "this dimension's score",
            ),
        };
        let mut check = Check {
            code,
            column: None,
            baseline_column: None,
            group: None,
            dimension,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: score_drop_expectation(points),
            observed: change.b.map(MetricValue::Percentage),
            scope: self.scope,
            evidence: change.evidence.b,
            bounds: None,
            baseline: Some(baseline_reading(change.a, change.evidence.a, change.abs)),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        if report.quality.is_none() {
            return unavailable_quality(check, report);
        }
        let schema_changed = !delta.schema.added.is_empty() || !delta.schema.removed.is_empty();
        // The overall score averages the dimensions that had something to
        // assess, so a dimension scored on one side only changes the average
        // itself, whatever the data did.
        let dimensions_changed = dimension.is_none()
            && delta
                .dimensions
                .iter()
                .any(|change| change.score.a.is_some() != change.score.b.is_some());
        let facts = RunFacts::of(sides, dimension);
        let def_gap = || {
            definition_gap(
                delta.metric_semantics.a.as_ref(),
                delta.metric_semantics.b.as_ref(),
                delta.report_null_tokens_comparable(),
                score_definitions(dimension)
                    .iter()
                    .filter(|definition| definition.reaches(&facts)),
            )
        };
        let set_gap = || {
            setting_gap(
                &delta.configuration,
                identifiers,
                dimension,
                self.timeliness_clock,
                |read| score_reads(delta, dimension, read),
            )
        };
        let reason = if let Some(gap) = pack_gap(delta, dimension) {
            Some(gap)
        } else if change.a.is_none() && change.b.is_none() {
            Some(NotEvaluated::NotAssessed)
        } else if delta.struct_parent_nulls_affect_score() {
            Some(struct_parent_nulls_gap())
        } else if (change.b.is_none() || change.a.is_none())
            && let Some(gap) = def_gap().or_else(set_gap)
        {
            Some(gap)
        } else if change.b.is_none() {
            Some(NotEvaluated::NotAssessed)
        } else if change.a.is_none() {
            Some(NotEvaluated::NotInBaseline)
        } else if schema_changed {
            Some(NotEvaluated::SchemaChanged)
        } else if dimensions_changed {
            def_gap()
                .or_else(set_gap)
                .or(Some(NotEvaluated::DimensionsChanged))
        } else {
            def_gap().or_else(set_gap)
        };
        if let Some(reason) = reason {
            return not_evaluated_change(check, reason, subject);
        }
        let change_points = change
            .abs
            .expect("a delta has a change whenever both sides have a score");
        // Both sides and their change are at the serialized precision, so the
        // allowance is too: the decision is the one the document shows.
        let allowance = 0.0 - rounded_2(points);
        let bounded = match self.bounded_change(change, sides, dimension) {
            ChangeReading::Points => None,
            ChangeReading::Bounded(bounded) => Some(bounded),
            ChangeReading::Blocked(gap) => {
                return not_evaluated_change(
                    check,
                    NotEvaluated::EvidenceIncomplete { gap },
                    subject,
                );
            }
        };
        if let Some(bounded) = bounded {
            check.bounds = bounded.b;
            if let Some(baseline) = check.baseline.as_mut() {
                baseline.bounds = bounded.a;
            }
            check.status = if bounded.lower >= allowance {
                CheckStatus::Passed
            } else if bounded.upper < allowance {
                CheckStatus::Failed
            } else {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                    gap: EvidenceGap::QualitySampled,
                })
            };
            check.message = match check.status {
                CheckStatus::NotApplicable => NO_BASELINE.into(),
                CheckStatus::Passed => format!(
                    "{subject} was computed over a sample on at least one side, and every \
                     change the whole-source intervals allow is within the permitted drop"
                ),
                CheckStatus::Failed => format!(
                    "{subject} was computed over a sample on at least one side, and every \
                     change the whole-source intervals allow is a larger drop than permitted"
                ),
                CheckStatus::NotEvaluated(_) => format!(
                    "{subject} was computed over a sample on at least one side, and the \
                     permitted drop lies within the change the whole-source intervals allow"
                ),
            };
            return check;
        }
        check.status = self.decide_change(&change.evidence, change_points >= allowance);
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.into(),
            CheckStatus::Passed => {
                format!("{subject} dropped no more than allowed from the baseline")
            }
            CheckStatus::Failed => format!("{subject} dropped more than allowed from the baseline"),
            CheckStatus::NotEvaluated(_) => evidence_message(subject),
        };
        check
    }

    /// The interval a full-source score change lies in, when at least one
    /// side's score came from a retained sample and every such side bounds
    /// it (#1035). A side whose score covers its whole source is a point.
    /// The change runs from the current side's lower bound minus the
    /// baseline's upper bound to the current upper bound minus the baseline
    /// lower bound, at the serialized precision.
    ///
    /// [`ChangeReading::Points`] leaves the decision to
    /// [`Self::decide_change`]: under [`PolicyScope::Observed`], and when
    /// both sides cover their whole source. A side with another gap, or a
    /// sampled score without a recorded interval, blocks the decision with
    /// its gap, the evaluated report's named first. Stored bounds on a score
    /// whose coverage is unrecorded are not read, as the minimum score rules
    /// do not read them: this build cannot tell which components such a
    /// score weighs, so it cannot tell what the interval vouches for.
    fn bounded_change(
        &self,
        change: &ScoreChange,
        sides: &Sides<&ReportSide>,
        dimension: Option<QualityDimension>,
    ) -> ChangeReading {
        if self.scope != PolicyScope::FullSource {
            return ChangeReading::Points;
        }
        type SideReading = Result<((f64, f64), Option<CheckBounds>), EvidenceGap>;
        let interval = |score: f64, evidence: Evidence, side: &ReportSide| -> SideReading {
            match evidence.gap() {
                None => Ok(((score, score), None)),
                Some(EvidenceGap::QualitySampled) => {
                    let interval = side.score_bounds().and_then(|bounds| {
                        let interval = match dimension {
                            None => bounds.overall_score,
                            Some(dimension) => bounds
                                .dimension_scores
                                .get(&dimension.to_string())
                                .copied()
                                .flatten(),
                        };
                        check_bounds(bounds, interval)
                    });
                    match interval {
                        Some(bounds) => Ok((
                            (rounded_2(bounds.lower), rounded_2(bounds.upper)),
                            Some(bounds),
                        )),
                        None => Err(EvidenceGap::QualitySampled),
                    }
                }
                Some(gap) => Err(gap),
            }
        };
        let (Some(a_score), Some(b_score)) = (change.a, change.b) else {
            return ChangeReading::Points;
        };
        let b = interval(b_score, change.evidence.b, sides.b);
        let a = interval(a_score, change.evidence.a, sides.a);
        let (((b_lower, b_upper), b), ((a_lower, a_upper), a)) = match (b, a) {
            (Err(gap), _) | (_, Err(gap)) => return ChangeReading::Blocked(gap),
            (Ok(b), Ok(a)) => (b, a),
        };
        if a.is_none() && b.is_none() {
            return ChangeReading::Points;
        }
        ChangeReading::Bounded(BoundedChange {
            lower: rounded_2(b_lower - a_upper),
            upper: rounded_2(b_upper - a_lower),
            a,
            b,
        })
    }

    /// One check per named column, in name order, then one per other column
    /// both reports profiled, in the baseline's order. A column only the
    /// evaluated report has gets no rule unless the policy names it.
    fn null_increase_checks(
        &self,
        delta: &ReportDelta,
        baseline: &ReportSide,
        current: &ReportSide,
    ) -> Vec<Check> {
        let sides = Sides {
            a: columns_by_name(baseline),
            b: columns_by_name(current),
        };
        let mut checks = Vec::new();
        for (column, points) in &self.max_null_percentage_increase {
            checks
                .push(self.null_increase_check(delta, baseline, current, &sides, column, *points));
        }
        if let Some(points) = self.max_null_percentage_increase_any {
            let wildcard = wildcard_columns(delta, baseline, current, &sides);
            if wildcard.is_empty() {
                checks.push(self.no_shared_columns_check(
                    CheckCode::MaxNullPercentageIncrease,
                    Expectation::ChangeAtMost {
                        value: MetricValue::Percentage(points),
                    },
                    baseline,
                    current,
                ));
            }
            for column in wildcard {
                if !self.max_null_percentage_increase.contains_key(column) {
                    checks.push(
                        self.null_increase_check(delta, baseline, current, &sides, column, points),
                    );
                }
            }
        }
        checks
    }

    /// How far a column's null percentage may rise above the baseline's.
    /// Null counts accumulate over every scanned row, so each side's scan
    /// coverage is its evidence, and only the null-token definition can make
    /// the same data count differently. A column's own rule does not depend on
    /// the rest of the column set.
    fn null_increase_check(
        &self,
        delta: &ReportDelta,
        baseline: &ReportSide,
        current: &ReportSide,
        sides: &Sides<HashMap<&str, &ColumnSide>>,
        column: &str,
        points: f64,
    ) -> Check {
        let subject = "this column's null percentage";
        let evidence = Sides {
            a: delta.reports.a.evidence,
            b: delta.reports.b.evidence,
        };
        let b = sides.b.get(column).copied();
        let null_pct_b = b.and_then(|side| side.null_pct);
        let mut check = Check {
            code: CheckCode::MaxNullPercentageIncrease,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::ChangeAtMost {
                value: MetricValue::Percentage(points),
            },
            observed: null_pct_b.map(MetricValue::Percentage),
            scope: self.scope,
            evidence: evidence.b,
            bounds: None,
            baseline: Some(baseline_reading(None, evidence.a, None)),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(b) = b else {
            let exact_a = sides.a.get(column).copied();
            check.baseline = Some(baseline_reading(
                exact_a.and_then(|side| side.null_pct),
                evidence.a,
                None,
            ));
            return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
        };
        let (a, baseline_name) = match find_baseline_column(baseline, &sides.a, current, column) {
            BaselineColumnMatch::Exact(col) => (col, column),
            BaselineColumnMatch::Trimmed { column: col, name } => {
                check.baseline_column = Some(name.to_string());
                (col, name)
            }
            BaselineColumnMatch::Ambiguous(candidates) => {
                return ambiguous_baseline_check(check, candidates);
            }
            BaselineColumnMatch::Missing => {
                return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
            }
        };
        let null_pct_a = a.null_pct;
        let null_pct_b = b.null_pct;
        let struct_ok = baseline.struct_parent_nulls_comparable(baseline_name, current, column);
        let tokens_ok = delta.paired_column_null_tokens_comparable(baseline_name, column);
        let nulls_comparable = struct_ok && tokens_ok;
        let null_pct_delta = null_pct_a
            .zip(null_pct_b)
            .filter(|_| nulls_comparable)
            .map(|(a, b)| rounded_2(b - a));
        check.baseline = Some(baseline_reading(null_pct_a, evidence.a, null_pct_delta));
        let reason = if null_pct_b.is_none() {
            Some(NotEvaluated::NotAssessed)
        } else if null_pct_a.is_none() {
            Some(NotEvaluated::NotInBaseline)
        } else if !struct_ok {
            Some(struct_parent_nulls_gap())
        } else if !tokens_ok {
            Some(null_tokens_gap())
        } else {
            None
        };
        if let Some(reason) = reason {
            return not_evaluated_change(check, reason, subject);
        }
        let change_points =
            null_pct_delta.expect("a delta has a change whenever both sides have a value");
        check.status = self.decide_change(&evidence, change_points <= rounded_2(points));
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.into(),
            CheckStatus::Passed => {
                format!("{subject} rose no more than allowed above the baseline")
            }
            CheckStatus::Failed => format!("{subject} rose more than allowed above the baseline"),
            CheckStatus::NotEvaluated(_) => evidence_message(subject),
        };
        check
    }

    /// One check per named column, in name order, then one per other column
    /// both reports profiled, in the baseline's order, as for
    /// [`null_increase_checks`](Self::null_increase_checks).
    fn null_count_increase_checks(
        &self,
        delta: &ReportDelta,
        baseline: &ReportSide,
        current: &ReportSide,
    ) -> Vec<Check> {
        if self.max_null_count_increase.is_empty() && self.max_null_count_increase_any.is_none() {
            return Vec::new();
        }
        let sides = Sides {
            a: columns_by_name(baseline),
            b: columns_by_name(current),
        };
        let mut checks = Vec::new();
        for (column, nulls) in &self.max_null_count_increase {
            checks.push(
                self.null_count_increase_check(delta, baseline, current, &sides, column, *nulls),
            );
        }
        if let Some(nulls) = self.max_null_count_increase_any {
            let wildcard = wildcard_columns(delta, baseline, current, &sides);
            if wildcard.is_empty() {
                checks.push(self.no_shared_columns_check(
                    CheckCode::MaxNullCountIncrease,
                    Expectation::ChangeAtMost {
                        value: MetricValue::Count(nulls),
                    },
                    baseline,
                    current,
                ));
            }
            for column in wildcard {
                if !self.max_null_count_increase.contains_key(column) {
                    checks.push(self.null_count_increase_check(
                        delta, baseline, current, &sides, column, nulls,
                    ));
                }
            }
        }
        checks
    }

    /// How many nulls a column may gain over the baseline's (#1346). The
    /// change is `null_count - baseline null_count`, a whole number, so it
    /// is decided exactly at any row count, where the percentage rule
    /// compares changes rounded to two decimals. Evidence and definitions are
    /// read as for [`null_increase_check`](Self::null_increase_check). A
    /// column with no values read has a null count of zero, as for
    /// [`max_null_count`](Self::max_null_count).
    fn null_count_increase_check(
        &self,
        delta: &ReportDelta,
        baseline: &ReportSide,
        current: &ReportSide,
        sides: &Sides<HashMap<&str, &ColumnSide>>,
        column: &str,
        nulls: usize,
    ) -> Check {
        let subject = "this column's null count";
        let null_count =
            |side: Option<&ColumnSide>| side.and_then(|side| side.counts).map(|(_, n)| n);
        let b = sides.b.get(column).copied();
        let count_b = null_count(b);
        let evidence = Sides {
            a: delta.reports.a.evidence,
            b: delta.reports.b.evidence,
        };
        let mut check = Check {
            code: CheckCode::MaxNullCountIncrease,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::ChangeAtMost {
                value: MetricValue::Count(nulls),
            },
            observed: count_b.map(MetricValue::Count),
            scope: self.scope,
            evidence: evidence.b,
            bounds: None,
            baseline: Some(BaselineReading {
                observed: None,
                evidence: evidence.a,
                change: None,
                bounds: None,
            }),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(_b) = b else {
            let count_a = null_count(sides.a.get(column).copied());
            check.baseline = Some(BaselineReading {
                observed: count_a.map(MetricValue::Count),
                evidence: evidence.a,
                change: None,
                bounds: None,
            });
            return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
        };
        let (a, baseline_name) = match find_baseline_column(baseline, &sides.a, current, column) {
            BaselineColumnMatch::Exact(col) => (col, column),
            BaselineColumnMatch::Trimmed { column: col, name } => {
                check.baseline_column = Some(name.to_string());
                (col, name)
            }
            BaselineColumnMatch::Ambiguous(candidates) => {
                return ambiguous_baseline_check(check, candidates);
            }
            BaselineColumnMatch::Missing => {
                return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
            }
        };
        let count_a = null_count(Some(a));
        let struct_ok = baseline.struct_parent_nulls_comparable(baseline_name, current, column);
        let tokens_ok = delta.paired_column_null_tokens_comparable(baseline_name, column);
        let nulls_comparable = struct_ok && tokens_ok;
        let change = count_a
            .zip(count_b)
            .filter(|_| nulls_comparable)
            .map(|(a, b)| count_change(a, b));
        check.baseline = Some(BaselineReading {
            observed: count_a.map(MetricValue::Count),
            evidence: evidence.a,
            change: change.map(MetricValue::CountChange),
            bounds: None,
        });
        let reason = if count_b.is_none() {
            Some(NotEvaluated::NotAssessed)
        } else if count_a.is_none() {
            Some(NotEvaluated::NotInBaseline)
        } else if !struct_ok {
            Some(struct_parent_nulls_gap())
        } else if !tokens_ok {
            Some(null_tokens_gap())
        } else {
            None
        };
        if let Some(reason) = reason {
            return not_evaluated_change(check, reason, subject);
        }
        let (Some(count_a), Some(count_b)) = (count_a, count_b) else {
            unreachable!("a decided rule has a null count on both sides")
        };
        // Compared in whole numbers, never through a rounded or signed
        // difference: `b <= a + nulls`.
        let satisfied = count_b <= count_a.saturating_add(nulls);
        check.status = self.decide_change(&evidence, satisfied);
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.into(),
            CheckStatus::Passed => {
                format!("{subject} rose no more than allowed above the baseline")
            }
            CheckStatus::Failed => format!("{subject} rose more than allowed above the baseline"),
            CheckStatus::NotEvaluated(_) => evidence_message(subject),
        };
        check
    }

    /// How far the row count may fall or grow from the baseline's, in percent
    /// of the baseline's `rows_processed` (#1291).
    fn row_count_change_check(
        &self,
        delta: &ReportDelta,
        rule: RowCountRule,
        percent: f64,
    ) -> Check {
        let (a, b) = (&delta.reports.a, &delta.reports.b);
        // A baseline that read no rows has no count to take a share of.
        let counts = a
            .rows_processed
            .filter(|&rows| rows > 0)
            .zip(b.rows_processed);
        let change = counts.map(|(a, b)| displayed_count_change(a, b));
        let (code, expected) = rule.requirement(percent);
        let check = Check {
            code,
            column: None,
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected,
            observed: b.rows_processed.map(MetricValue::Count),
            scope: self.scope,
            evidence: b.evidence,
            bounds: None,
            baseline: Some(BaselineReading {
                observed: a.rows_processed.map(MetricValue::Count),
                evidence: a.evidence,
                change: change.map(MetricValue::Percentage),
                bounds: None,
            }),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let subject = "the row count";
        // Rows are counted the same way whatever the columns are, so a
        // changed column set does not redefine the count (#1459): a file
        // wiped to a blank line or republished under a new header still has
        // its drop decided. `baseline.schema` names the columns that differ.
        let Some((before, after)) = counts else {
            return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
        };
        let (difference, verb) = match rule {
            RowCountRule::Drop => (before.saturating_sub(after), "fell"),
            RowCountRule::Growth => (after.saturating_sub(before), "grew"),
        };
        let satisfied = count_change_within_limit(difference as u128, before as u128, percent);
        let mut check = check;
        // A count cannot fall by more than all of it, so a drop allowance of
        // 100% holds whatever a scan did not read.
        check.status = if rule == RowCountRule::Drop && percent == PERCENTAGE_MAX {
            CheckStatus::Passed
        } else {
            self.decide_row_count_change(
                rule,
                &Sides {
                    a: a.evidence,
                    b: b.evidence,
                },
                satisfied,
            )
        };
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.into(),
            CheckStatus::Passed => {
                format!("{subject} {verb} no more than allowed from the baseline")
            }
            CheckStatus::Failed => format!("{subject} {verb} more than allowed from the baseline"),
            CheckStatus::NotEvaluated(_) => format!(
                "{subject} {verb} {} than allowed from the baseline, and the rows a scan did not \
                 read may reverse that",
                if satisfied { "no more" } else { "more" }
            ),
        };
        check.explain_rounded_failure(change.is_some_and(|shown| match rule {
            RowCountRule::Drop => shown >= -percent,
            RowCountRule::Growth => shown <= percent,
        }));
        check
    }

    /// Decide a row count change. Each scan read a lower bound of its
    /// source's rows, so a gap on one side can move the true change one way
    /// only: more unread rows in this report make the change larger, more in
    /// the baseline make it smaller. An outcome the unread rows could not
    /// reverse stands; the other is unevaluated, naming the gap of the side
    /// whose unread rows could reverse it. With both sides incomplete, either
    /// outcome can be reversed.
    fn decide_row_count_change(
        &self,
        rule: RowCountRule,
        evidence: &Sides<Evidence>,
        satisfied: bool,
    ) -> CheckStatus {
        let outcome = if satisfied {
            CheckStatus::Passed
        } else {
            CheckStatus::Failed
        };
        if self.scope == PolicyScope::Observed {
            return outcome;
        }
        // A larger true change reverses a drop rule's failure and a growth
        // rule's pass; a smaller one the opposite.
        let larger_reverses = match rule {
            RowCountRule::Drop => !satisfied,
            RowCountRule::Growth => satisfied,
        };
        let gap = if larger_reverses {
            evidence.b.gap()
        } else {
            evidence.a.gap()
        };
        match gap {
            Some(gap) => CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
            None => outcome,
        }
    }

    /// One check per named column, in name order, then one per other column
    /// both reports profiled, in the baseline's order, as for
    /// [`null_increase_checks`](Self::null_increase_checks).
    fn distinct_drop_checks(
        &self,
        delta: &ReportDelta,
        baseline: &ReportSide,
        current: &ReportSide,
    ) -> Vec<Check> {
        if self.max_distinct_drop.is_empty() && self.max_distinct_drop_any.is_none() {
            return Vec::new();
        }
        let sides = Sides {
            a: columns_by_name(baseline),
            b: columns_by_name(current),
        };
        // A distinct count reads no sampled score, so the overall score's
        // sample stands in for `part_of_source`, which its rule never reads.
        let facts = RunFacts::of(
            &Sides {
                a: baseline,
                b: current,
            },
            None,
        );
        let mut checks = Vec::new();
        for (column, percent) in &self.max_distinct_drop {
            checks.push(
                self.distinct_drop_check(
                    delta, baseline, current, &sides, &facts, column, *percent,
                ),
            );
        }
        if let Some(percent) = self.max_distinct_drop_any {
            let wildcard = wildcard_columns(delta, baseline, current, &sides);
            if wildcard.is_empty() {
                checks.push(self.no_shared_columns_check(
                    CheckCode::MaxDistinctDrop,
                    distinct_drop_expectation(percent),
                    baseline,
                    current,
                ));
            }
            for column in wildcard {
                if !self.max_distinct_drop.contains_key(column) {
                    checks.push(self.distinct_drop_check(
                        delta, baseline, current, &sides, &facts, column, percent,
                    ));
                }
            }
        }
        checks
    }

    /// How far a column's distinct count may fall below the baseline's, in
    /// percent of the baseline's count (#1026). Distinct counts accumulate
    /// over every scanned row, so each side's scan coverage is its evidence.
    /// A count that fell with the rows is not a collapse: the check fails
    /// only when the distinct share of non-null values fell by more than the
    /// allowance too. Both changes are compared using the exact counts.
    #[allow(clippy::too_many_arguments)]
    fn distinct_drop_check(
        &self,
        delta: &ReportDelta,
        baseline: &ReportSide,
        current: &ReportSide,
        sides: &Sides<HashMap<&str, &ColumnSide>>,
        facts: &RunFacts,
        column: &str,
        percent: f64,
    ) -> Check {
        let subject = "this column's distinct count";
        let counted = |reading: Option<DistinctReading>| {
            reading.and_then(|reading| reading.non_null.filter(|&n| n > 0).and(reading.count))
        };
        let b = sides.b.get(column).copied().map(DistinctReading::of);
        let count_b = counted(b);
        let evidence = Sides {
            a: delta.reports.a.evidence,
            b: delta.reports.b.evidence,
        };
        let mut check = Check {
            code: CheckCode::MaxDistinctDrop,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: distinct_drop_expectation(percent),
            observed: count_b.map(MetricValue::Count),
            scope: self.scope,
            evidence: evidence.b,
            bounds: None,
            baseline: Some(BaselineReading {
                observed: None,
                evidence: evidence.a,
                change: None,
                bounds: None,
            }),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(b) = b else {
            let exact_a = sides.a.get(column).copied().map(DistinctReading::of);
            check.baseline = Some(BaselineReading {
                observed: counted(exact_a).map(MetricValue::Count),
                evidence: evidence.a,
                change: None,
                bounds: None,
            });
            return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
        };
        let (baseline_col, baseline_name) =
            match find_baseline_column(baseline, &sides.a, current, column) {
                BaselineColumnMatch::Exact(col) => (col, column),
                BaselineColumnMatch::Trimmed { column: col, name } => {
                    check.baseline_column = Some(name.to_string());
                    (col, name)
                }
                BaselineColumnMatch::Ambiguous(candidates) => {
                    return ambiguous_baseline_check(check, candidates);
                }
                BaselineColumnMatch::Missing => {
                    return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
                }
            };
        let a = Some(DistinctReading::of(baseline_col));
        let b = Some(b);
        let count_a = counted(a);
        let struct_ok = baseline.struct_parent_nulls_comparable(baseline_name, current, column);
        let tokens_ok = delta.paired_column_null_tokens_comparable(baseline_name, column);
        let nulls_comparable = struct_ok && tokens_ok;
        let count_change = count_a
            .zip(count_b)
            .filter(|&(a, _)| nulls_comparable && a > 0)
            .map(|(a, b)| displayed_count_change(a, b));
        check.baseline = Some(BaselineReading {
            observed: count_a.map(MetricValue::Count),
            evidence: evidence.a,
            change: count_change.map(MetricValue::Percentage),
            bounds: None,
        });
        let exact = |reading: Option<DistinctReading>| {
            reading.is_some_and(|reading| reading.approximate == Some(false))
        };
        let reason = if !struct_ok {
            Some(struct_parent_nulls_gap())
        } else if !tokens_ok {
            Some(null_tokens_gap())
        } else if count_b.is_none() {
            Some(NotEvaluated::NotAssessed)
        } else if count_a.is_none() {
            Some(NotEvaluated::NotInBaseline)
        } else if !exact(a) || !exact(b) {
            Some(NotEvaluated::ApproximateCount)
        } else {
            definition_gap(
                delta.metric_semantics.a.as_ref(),
                delta.metric_semantics.b.as_ref(),
                true,
                [Definition::JsonNumberReading]
                    .iter()
                    .filter(|definition| definition.reaches(facts)),
            )
        };
        if let Some(reason) = reason {
            let mut check = not_evaluated_change(check, reason, subject);
            // A nested column holds values but has no distinct count.
            if nulls_comparable
                && count_b.is_none()
                && b.is_some_and(|b| b.count.is_none() && b.non_null.is_some_and(|n| n > 0))
            {
                check.message = "the report counted no distinct values for this column".into();
            }
            return check;
        }
        let (Some(a), Some(b), Some(before), Some(after)) = (a, b, count_a, count_b) else {
            unreachable!("a counted column has a reading and count on both sides")
        };
        let count_held = count_change_within_limit(
            before.saturating_sub(after) as u128,
            before as u128,
            percent,
        );
        let share_held = || {
            // Put both shares over the same denominator. It cancels out
            // when taking the relative drop, leaving just the cross-products.
            let before = before as u128 * b.non_null.expect("counted") as u128;
            let after = after as u128 * a.non_null.expect("counted") as u128;
            count_change_within_limit(before.saturating_sub(after), before, percent)
        };
        check.status = self.decide_change(&evidence, count_held || share_held());
        check.message = match check.status {
            CheckStatus::Passed if count_held => {
                format!("{subject} fell no more than allowed from the baseline")
            }
            CheckStatus::NotApplicable => NO_BASELINE.into(),
            CheckStatus::Passed => format!(
                "{subject} fell more than allowed from the baseline, and its distinct share of \
                 non-null values fell no more than allowed, so the drop follows fewer values"
            ),
            CheckStatus::Failed => format!(
                "{subject} and its distinct share of non-null values both fell more than allowed \
                 from the baseline"
            ),
            CheckStatus::NotEvaluated(_) => evidence_message(subject),
        };
        check.explain_rounded_failure(count_change.is_some_and(|shown| shown >= -percent));
        check
    }

    /// One check per named column, in name order. The columns are indexed once.
    fn mean_change_checks(&self, delta: &ReportDelta, sides: &Sides<&ReportSide>) -> Vec<Check> {
        if self.max_mean_change.is_empty() {
            return Vec::new();
        }
        let columns = Sides {
            a: columns_by_name(sides.a),
            b: columns_by_name(sides.b),
        };
        let facts = RunFacts::of(sides, None);
        self.max_mean_change
            .iter()
            .map(|(column, percent)| {
                self.mean_change_check(delta, sides, &columns, &facts, column, *percent)
            })
            .collect()
    }

    /// How far a numeric column's mean may move from the baseline's, in
    /// percent of its magnitude (#1703). A mean covers every scanned row, so
    /// each side's scan coverage is its evidence, and rows a scan did not read
    /// could move it either way.
    fn mean_change_check(
        &self,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
        columns: &Sides<HashMap<&str, &ColumnSide>>,
        facts: &RunFacts,
        column: &str,
        percent: f64,
    ) -> Check {
        let subject = "this column's mean";
        let mean_of = |side: &ColumnSide| side.numeric_stats.as_ref().and_then(|stats| stats.mean);
        let b = columns.b.get(column).copied();
        let after = b.and_then(mean_of);
        let evidence = Sides {
            a: delta.reports.a.evidence,
            b: delta.reports.b.evidence,
        };
        let baseline_reading = |mean: Option<f64>, change: Option<f64>| {
            Some(BaselineReading {
                observed: mean.map(MetricValue::Value),
                evidence: evidence.a,
                change: change.map(MetricValue::Percentage),
                bounds: None,
            })
        };
        let mut check = Check {
            code: CheckCode::MaxMeanChange,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: mean_change_expectation(percent),
            observed: after.map(MetricValue::Value),
            scope: self.scope,
            evidence: evidence.b,
            bounds: None,
            baseline: baseline_reading(None, None),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        let Some(b) = b else {
            let before = columns.a.get(column).copied().and_then(mean_of);
            check.baseline = baseline_reading(before, None);
            return not_evaluated_change(check, NotEvaluated::ColumnNotProfiled, subject);
        };
        let (a, baseline_name) = match find_baseline_column(sides.a, &columns.a, sides.b, column) {
            BaselineColumnMatch::Exact(side) => (side, column),
            BaselineColumnMatch::Trimmed { column: side, name } => {
                check.baseline_column = Some(name.to_string());
                (side, name)
            }
            BaselineColumnMatch::Ambiguous(candidates) => {
                return ambiguous_baseline_check(check, candidates);
            }
            BaselineColumnMatch::Missing => {
                return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
            }
        };
        let before = mean_of(a);
        let struct_ok = sides
            .a
            .struct_parent_nulls_comparable(baseline_name, sides.b, column);
        let tokens_ok = delta.paired_column_null_tokens_comparable(baseline_name, column);
        let change = before
            .zip(after)
            .filter(|_| struct_ok && tokens_ok)
            .and_then(|(before, after)| rel_pct_of(before, after - before));
        check.baseline = baseline_reading(before, change);
        if !struct_ok {
            return not_evaluated_change(check, struct_parent_nulls_gap(), subject);
        }
        if !tokens_ok {
            return not_evaluated_change(check, null_tokens_gap(), subject);
        }
        let Some(after) = after else {
            let mut check = not_evaluated_change(check, NotEvaluated::NotAssessed, subject);
            if b.counts.is_some_and(|(total, nulls)| nulls < total) {
                check.message = match &b.data_type {
                    Some(DataType::Integer | DataType::Float) => {
                        "the report recorded no mean for this column".into()
                    }
                    Some(data_type) => {
                        format!(
                            "this column is typed as {}, so it has no mean",
                            data_type.name()
                        )
                    }
                    None => "the report recorded no mean for this column".into(),
                };
            }
            return check;
        };
        let Some(before) = before else {
            return not_evaluated_change(check, NotEvaluated::NotInBaseline, subject);
        };
        for (side, invalid) in [
            ("this report", b.invalid_count),
            ("the baseline", a.invalid_count),
        ] {
            if invalid != Some(0) {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::NotAssessed);
                check.message = mean_exclusions_message(side, invalid);
                return check;
            }
        }
        // A JSON number its `f64` does not hold moved a mean when its reading
        // changed (#1317).
        if let Some(reason) = definition_gap(
            delta.metric_semantics.a.as_ref(),
            delta.metric_semantics.b.as_ref(),
            true,
            [Definition::JsonNumberReading]
                .iter()
                .filter(|definition| definition.reaches(facts)),
        ) {
            return not_evaluated_change(check, reason, subject);
        }
        if before == 0.0 && after != 0.0 {
            return not_evaluated_change(check, NotEvaluated::ZeroBaseline, subject);
        }
        let held = relative_change_within(before, after, percent);
        check.status = self.decide_change(&evidence, held);
        check.message = match check.status {
            CheckStatus::NotApplicable => NO_BASELINE.into(),
            CheckStatus::Passed => {
                format!("{subject} moved no more than allowed from the baseline")
            }
            CheckStatus::Failed => {
                let direction = if after < before { "fell" } else { "rose" };
                format!("{subject} {direction} more than allowed from the baseline")
            }
            CheckStatus::NotEvaluated(_) => evidence_message(subject),
        };
        check.explain_rounded_failure(change.is_some_and(|shown| shown.abs() <= percent));
        check
    }

    /// Whether the side without `column` shows its source lacks it: the
    /// side's selection included the column, so it was not in what the side
    /// read, and the side's column set covers the whole source. Under
    /// [`PolicyScope::Observed`] the question is about what was read, so a
    /// column set covering part of the source still decides. `unselected` is
    /// the reason when the selection left the column out.
    fn absence_status(
        &self,
        lacking: &ReportSide,
        column: &str,
        unselected: NotEvaluated,
    ) -> CheckStatus {
        match lacking.column_selection() {
            None => CheckStatus::NotEvaluated(NotEvaluated::SettingUnrecorded {
                setting: "columns".to_string(),
            }),
            Some(selection) if !selection.includes(column) => CheckStatus::NotEvaluated(unselected),
            Some(_) => match (self.scope, lacking.schema_evidence().gap()) {
                (PolicyScope::FullSource, Some(gap)) => {
                    CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
                }
                _ => CheckStatus::Failed,
            },
        }
    }

    fn require_column_check(
        &self,
        current: &ReportSide,
        current_names: &HashSet<&str>,
        column: &str,
    ) -> Check {
        let status = if current_names.contains(column) {
            CheckStatus::Passed
        } else {
            self.absence_status(current, column, NotEvaluated::ColumnNotProfiled)
        };
        let message = match &status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "the required column was profiled",
            CheckStatus::Failed => "the required column is not in the source the report read",
            CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled) => {
                "the run's column selection left the required column out"
            }
            CheckStatus::NotEvaluated(NotEvaluated::SettingUnrecorded { .. }) => {
                "the report does not record which columns it selected, so a missing column \
                 cannot be shown to be absent from the source"
            }
            CheckStatus::NotEvaluated(_) => {
                "the required column is not in the records read, and the records that were not \
                 read may hold it"
            }
        };
        self.column_check(
            CheckCode::RequireColumn,
            column,
            Expectation::Present,
            current,
            None,
            status,
            message,
        )
    }

    fn exact_column_present_check(
        &self,
        current: &ReportSide,
        current_names: &HashSet<&str>,
        column: &str,
    ) -> Check {
        let status = if current_names.contains(column) {
            CheckStatus::Passed
        } else {
            self.absence_status(current, column, NotEvaluated::ColumnNotProfiled)
        };
        let message = match &status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "the declared column was profiled",
            CheckStatus::Failed => "the declared column is not in the source the report read",
            CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled) => {
                "the run's column selection left the declared column out"
            }
            CheckStatus::NotEvaluated(NotEvaluated::SettingUnrecorded { .. }) => {
                "the report does not record which columns it selected, so a missing column \
                 cannot be shown to be absent from the source"
            }
            CheckStatus::NotEvaluated(_) => {
                "the declared column is not in the records read, and the records that were not \
                 read may hold it"
            }
        };
        self.column_check(
            CheckCode::ExactColumns,
            column,
            Expectation::Present,
            current,
            None,
            status,
            message,
        )
    }

    /// The `exact_columns` statement about source columns the report did not
    /// profile: never decided under `FullSource`, since nothing profiled shows
    /// whether an extra column exists outside what was read.
    fn unprofiled_exact_columns_check(&self, current: &ReportSide, reason: NotEvaluated) -> Check {
        let message = match &reason {
            NotEvaluated::ColumnNotProfiled => {
                "the run profiled a column selection, which may have left out a source column \
                 not in exact_columns"
            }
            NotEvaluated::SettingUnrecorded { .. } => {
                "the report does not record which columns it selected, so its columns may not \
                 be all of its source's"
            }
            _ => {
                "the report read part of its source, and the records it did not read may hold \
                 a column not in exact_columns"
            }
        };
        Check {
            column: None,
            ..self.column_check(
                CheckCode::ExactColumns,
                "",
                Expectation::Absent,
                current,
                None,
                CheckStatus::NotEvaluated(reason),
                message,
            )
        }
    }

    fn forbid_removed_check(
        &self,
        baseline: &ReportSide,
        current: &ReportSide,
        current_names: &HashSet<&str>,
        column: &str,
    ) -> Check {
        let status = if current_names.contains(column) {
            CheckStatus::Passed
        } else {
            self.absence_status(
                current,
                column,
                NotEvaluated::SettingChanged {
                    setting: "columns".to_string(),
                },
            )
        };
        let message = match &status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "the column the baseline profiled is still profiled",
            CheckStatus::Failed => {
                "a column the baseline profiled is not in the source the report read"
            }
            CheckStatus::NotEvaluated(NotEvaluated::SettingChanged { .. }) => {
                "the report's column selection left out a column the baseline profiled"
            }
            CheckStatus::NotEvaluated(NotEvaluated::SettingUnrecorded { .. }) => {
                "the report does not record which columns it selected, so a column the baseline \
                 profiled cannot be shown to be absent from its source"
            }
            CheckStatus::NotEvaluated(_) => {
                "a column the baseline profiled is not in the records the report read, and the \
                 records that were not read may hold it"
            }
        };
        self.column_check(
            CheckCode::ForbidRemovedColumn,
            column,
            Expectation::Present,
            current,
            Some(baseline),
            status,
            message,
        )
    }

    fn forbid_added_check(
        &self,
        baseline: &ReportSide,
        current: &ReportSide,
        baseline_names: &HashSet<&str>,
        column: &str,
    ) -> Check {
        let status = if baseline_names.contains(column) {
            CheckStatus::Passed
        } else {
            self.absence_status(
                baseline,
                column,
                NotEvaluated::SettingChanged {
                    setting: "columns".to_string(),
                },
            )
        };
        let message = match &status {
            CheckStatus::NotApplicable => NO_BASELINE,
            CheckStatus::Passed => "the column is one the baseline profiled",
            CheckStatus::Failed => {
                "the report profiled a column the baseline's source did not have"
            }
            CheckStatus::NotEvaluated(NotEvaluated::SettingChanged { .. }) => {
                "the baseline's column selection left this column out"
            }
            CheckStatus::NotEvaluated(NotEvaluated::SettingUnrecorded { .. }) => {
                "the baseline does not record which columns it selected, so this column cannot be \
                 shown to be new"
            }
            CheckStatus::NotEvaluated(_) => {
                "this column is not in the records the baseline read, and the records it did not \
                 read may hold it"
            }
        };
        self.column_check(
            CheckCode::ForbidAddedColumn,
            column,
            Expectation::InBaseline,
            current,
            Some(baseline),
            status,
            message,
        )
    }

    /// The closed-schema rule's statement about the source columns the report
    /// did not profile: never decided, since nothing profiled shows them.
    fn unprofiled_columns_check(
        &self,
        baseline: &ReportSide,
        current: &ReportSide,
        reason: NotEvaluated,
    ) -> Check {
        let message = match &reason {
            NotEvaluated::ColumnNotProfiled => {
                "the run profiled a column selection, which may have left out a source column \
                 the baseline lacked"
            }
            NotEvaluated::SettingUnrecorded { .. } => {
                "the report does not record which columns it selected, so its columns may not \
                 be all of its source's"
            }
            _ => {
                "the report read part of its source, and the records it did not read may hold \
                 a column the baseline lacked"
            }
        };
        self.unnamed_column_check(
            CheckCode::ForbidAddedColumn,
            Expectation::InBaseline,
            baseline,
            current,
            CheckStatus::NotEvaluated(reason),
            message,
        )
    }

    /// The check of a change rule over every shared column when the two
    /// reports share none.
    fn no_shared_columns_check(
        &self,
        code: CheckCode,
        expected: Expectation,
        baseline: &ReportSide,
        current: &ReportSide,
    ) -> Check {
        let gap = current
            .schema_evidence()
            .gap()
            .or(baseline.schema_evidence().gap())
            .filter(|_| self.scope == PolicyScope::FullSource);
        let (reason, message) = match gap {
            Some(gap) => (
                NotEvaluated::EvidenceIncomplete { gap },
                "the two reports share no column, and a part of a source that was not read may \
                 hold one",
            ),
            None if current.columns().is_empty() => (
                NotEvaluated::NotAssessed,
                "the report has no columns, so this rule had nothing to look at",
            ),
            None => (
                NotEvaluated::NotInBaseline,
                "the baseline shares no column with the report, so this rule had nothing to \
                 compare",
            ),
        };
        self.unnamed_column_check(
            code,
            expected,
            baseline,
            current,
            CheckStatus::NotEvaluated(reason),
            message,
        )
    }

    /// A check about a column set that names no column.
    fn unnamed_column_check(
        &self,
        code: CheckCode,
        expected: Expectation,
        baseline: &ReportSide,
        current: &ReportSide,
        status: CheckStatus,
        message: &str,
    ) -> Check {
        Check {
            column: None,
            ..self.column_check(code, "", expected, current, Some(baseline), status, message)
        }
    }

    /// A rule about which columns a report has. Its evidence is the column
    /// set's coverage of each side's source, not a number's.
    #[allow(clippy::too_many_arguments)]
    fn column_check(
        &self,
        code: CheckCode,
        column: &str,
        expected: Expectation,
        current: &ReportSide,
        baseline: Option<&ReportSide>,
        status: CheckStatus,
        message: &str,
    ) -> Check {
        Check {
            code,
            column: Some(column.to_string()),
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected,
            observed: None,
            scope: self.scope,
            evidence: current.schema_evidence(),
            bounds: None,
            baseline: baseline.map(|baseline| BaselineReading {
                observed: None,
                evidence: baseline.schema_evidence(),
                change: None,
                bounds: None,
            }),
            status,
            message: message.to_string(),
        }
    }

    /// Decide a change between two averages or ratios. Under
    /// [`PolicyScope::FullSource`] a side computed over part of its source
    /// bounds nothing about the rest, so either side's gap leaves the rule
    /// unevaluated, the evaluated report's named first.
    fn decide_change(&self, evidence: &Sides<Evidence>, satisfied: bool) -> CheckStatus {
        match (self.scope, evidence.b.gap().or(evidence.a.gap())) {
            (PolicyScope::FullSource, Some(gap)) => {
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap })
            }
            _ if satisfied => CheckStatus::Passed,
            _ => CheckStatus::Failed,
        }
    }
}

/// The schema changes between the two sides, at most one per column, in the
/// delta's column order: the baseline's columns, then the added ones. A
/// change is reported only where both sides recorded what it reads; a flat
/// summary without a column's counts reports neither change for it, and one
/// without its type no type change. Column order is not compared, since no
/// rule reads it.
fn schema_diagnostics(
    baseline: &ReportSide,
    current: &ReportSide,
    delta: &ReportDelta,
) -> Vec<Diagnostic> {
    let diagnostic = |code, column: &str, data_type, message: &str| Diagnostic {
        code,
        column: column.to_string(),
        data_type,
        setting: None,
        message: message.to_string(),
    };
    // Whether each side's identifier hint names the column, `None` when the
    // side did not record its hints.
    let identified = |side: &ReportSide, column: &str| {
        side.identifier_order()
            .map(|names| names.iter().any(|name| name == column))
    };
    // Built once, so a wide schema is not rescanned per column.
    fn names(names: &[String]) -> HashSet<&str> {
        names.iter().map(String::as_str).collect()
    }
    fn by_name(side: &ReportSide) -> HashMap<&str, &ColumnSide> {
        side.columns()
            .iter()
            .map(|column| (column.name.as_str(), column))
            .collect()
    }
    let (added, removed) = (names(&delta.schema.added), names(&delta.schema.removed));
    let (baseline_columns, current_columns) = (by_name(baseline), by_name(current));
    delta
        .columns
        .iter()
        .filter_map(|change| {
            let column = change.name.as_str();
            // The side without the column decides whether its source lacks
            // it: a selection that includes the column would have profiled it
            // or refused to run, so the column is not in what that side read.
            let unselected = |side: &ReportSide| match side.column_selection() {
                Some(selection) if selection.includes(column) => None,
                Some(_) => Some(SettingDifference::SettingChanged {
                    setting: "columns".to_string(),
                }),
                None => Some(SettingDifference::SettingUnrecorded {
                    setting: "columns".to_string(),
                }),
            };
            if added.contains(column) {
                let setting = unselected(baseline);
                let message = match setting {
                    None => {
                        "the report profiled a column the baseline did not find in its source, \
                         so the baseline has nothing to measure its change from"
                    }
                    Some(_) => {
                        "the report profiled a column the baseline has no profile for, and the \
                         baseline's column selection is not shown to include it"
                    }
                };
                return Some(Diagnostic {
                    setting,
                    ..diagnostic(DiagnosticCode::ColumnAdded, column, None, message)
                });
            }
            if removed.contains(column) {
                let setting = unselected(current);
                let message = match setting {
                    None => "the baseline profiled a column the report did not find in its source",
                    Some(_) => {
                        "the baseline profiled a column the report has no profile for, and the \
                         report's column selection is not shown to include it"
                    }
                };
                return Some(Diagnostic {
                    setting,
                    ..diagnostic(DiagnosticCode::ColumnRemoved, column, None, message)
                });
            }
            let (a, b) = (
                *baseline_columns.get(column)?,
                *current_columns.get(column)?,
            );
            let column_nulls_comparable = !delta.incomparable_struct_null_columns.contains(column)
                && delta.column_null_tokens_comparable(column);
            if !column_nulls_comparable {
                return None;
            }
            if a.populated()? && b.all_null()? {
                return Some(diagnostic(
                    DiagnosticCode::ColumnAllNull,
                    column,
                    None,
                    "this column held values in the baseline, and every value read for it in \
                     the report is null",
                ));
            }
            match (&a.data_type, &b.data_type) {
                (Some(type_a), Some(type_b))
                    if type_a != type_b && a.populated()? && b.populated()? =>
                {
                    let mut retyped = diagnostic(
                        DiagnosticCode::ColumnTypeChanged,
                        column,
                        Some(Sides {
                            a: type_a.clone(),
                            b: type_b.clone(),
                        }),
                        "this column holds values on both sides, and its inferred type differs",
                    );
                    // Only the identifier hint gives a column the identifier
                    // type, so the hint can explain a change only to or from
                    // it.
                    if *type_a == DataType::Identifier || *type_b == DataType::Identifier {
                        let setting = "identifier_columns".to_string();
                        retyped.setting =
                            match (identified(baseline, column), identified(current, column)) {
                                (Some(a), Some(b)) if a == b => None,
                                (Some(_), Some(_)) => {
                                    Some(SettingDifference::SettingChanged { setting })
                                }
                                _ => Some(SettingDifference::SettingUnrecorded { setting }),
                            };
                        if retyped.setting.is_some() {
                            retyped.message = "this column holds values on both sides, and its \
                                               inferred type differs; the identifier hint, \
                                               which sets the type, is not shown to be the \
                                               same on both sides"
                                .to_string();
                        }
                    }
                    Some(retyped)
                }
                _ => None,
            }
        })
        .collect()
}

/// A delta's columns by name, built once per evaluation so a rule over every
/// shared column does not rescan the schema for each one.
/// Which way a row count rule bounds the change from the baseline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowCountRule {
    Drop,
    Growth,
}

impl RowCountRule {
    fn requirement(self, percent: f64) -> (CheckCode, Expectation) {
        match self {
            // `0.0 - percent`, not `-percent`: a permitted drop of zero
            // serializes as 0.0 rather than -0.0.
            RowCountRule::Drop => (
                CheckCode::MaxRowCountDrop,
                Expectation::RelativeChangeAtLeast {
                    value: relative_count_limit(0.0 - percent),
                },
            ),
            RowCountRule::Growth => (
                CheckCode::MaxRowCountGrowth,
                Expectation::RelativeChangeAtMost {
                    value: relative_count_limit(percent),
                },
            ),
        }
    }
}

fn score_drop_expectation(points: f64) -> Expectation {
    // Subtract from zero so a zero limit serializes as 0.0.
    Expectation::ChangeAtLeast {
        value: MetricValue::Percentage(0.0 - points),
    }
}

fn distinct_drop_expectation(percent: f64) -> Expectation {
    Expectation::RelativeChangeAtLeast {
        value: relative_count_limit(0.0 - percent),
    }
}

fn mean_change_expectation(percent: f64) -> Expectation {
    Expectation::RelativeChangeWithin {
        value: relative_count_limit(normalize_zero(percent)),
    }
}

/// Why a mean that left values out is not compared: they could move it either
/// way.
fn mean_exclusions_message(side: &str, invalid: Option<usize>) -> String {
    match invalid {
        Some(1) => format!(
            "1 non-null value of this column is not a finite number in {side}, so its mean \
             leaves that value out"
        ),
        Some(count) => format!(
            "{count} non-null values of this column are not finite numbers in {side}, so its \
             mean leaves them out"
        ),
        None => format!(
            "{side} did not record an invalid-value count for this column, so its mean may leave \
             values out"
        ),
    }
}

/// Keep the usual percentage representation when it already holds the
/// threshold. A more precise limit still serializes as a number.
fn relative_count_limit(percent: f64) -> MetricValue {
    if rounded_2(percent) == percent {
        MetricValue::Percentage(percent)
    } else {
        MetricValue::Value(percent)
    }
}

/// What the distinct drop rule reads about one column on one side.
#[derive(Debug, Clone, Copy)]
struct DistinctReading {
    /// Distinct non-null values, `None` when not counted or not recorded.
    count: Option<usize>,
    /// Whether the count is an estimate, `None` when not recorded.
    approximate: Option<bool>,
    /// Non-null values read, `None` when the counts were not recorded.
    non_null: Option<usize>,
}

impl DistinctReading {
    fn of(column: &ColumnSide) -> Self {
        Self {
            count: column.unique_count,
            approximate: column.unique_count_is_approximate,
            non_null: column
                .counts
                .map(|(total, nulls)| total.saturating_sub(nulls)),
        }
    }
}

/// `b - a` as a signed whole number, saturating at the ends of `i64`, which
/// no count of rows read reaches.
pub(crate) fn count_change(a: usize, b: usize) -> i64 {
    let change = b as i128 - a as i128;
    i64::try_from(change).unwrap_or(if change < 0 { i64::MIN } else { i64::MAX })
}

/// Each side's columns by name. A side holds the first column of each name.
/// The columns a wildcard baseline rule reads: the columns both reports
/// share, then each current-only column whose trimmed name matches a baseline
/// column (#1631). An ambiguous match is included, so the rule reports it as
/// not evaluated instead of leaving the column out without a word.
fn wildcard_columns<'d>(
    delta: &'d ReportDelta,
    baseline: &ReportSide,
    current: &ReportSide,
    sides: &Sides<HashMap<&str, &ColumnSide>>,
) -> Vec<&'d String> {
    let mut columns: Vec<&String> = delta.schema.common.iter().collect();
    columns.extend(delta.schema.added.iter().filter(|added| {
        match find_baseline_column(baseline, &sides.a, current, added) {
            BaselineColumnMatch::Trimmed { name, .. } => {
                delta.schema.removed.iter().any(|removed| removed == name)
            }
            BaselineColumnMatch::Ambiguous(_) => true,
            BaselineColumnMatch::Exact(_) | BaselineColumnMatch::Missing => false,
        }
    }));
    columns
}

fn columns_by_name(side: &ReportSide) -> HashMap<&str, &ColumnSide> {
    side.columns()
        .iter()
        .map(|column| (column.name.as_str(), column))
        .collect()
}

/// How a per-column baseline rule resolves a current column name against the
/// baseline's columns (#1631).
pub(crate) enum BaselineColumnMatch<'a> {
    /// Exact name match in the baseline.
    Exact(&'a ColumnSide),
    /// No exact match, and exactly one baseline column matches after
    /// `str::trim`.
    Trimmed {
        column: &'a ColumnSide,
        name: &'a str,
    },
    /// Trimming would pair a column more than once, or a side did not
    /// profile every column of its source, so an exact or competing name
    /// may be hidden there.
    Ambiguous(String),
    /// Neither an exact match nor a trimmed match exists in the baseline.
    Missing,
}

/// Find the baseline column for `column`: exact name first, otherwise the
/// trimmed name must be unique on both sides, and both sides must list every
/// column of their source (#1643).
pub(crate) fn find_baseline_column<'a>(
    baseline: &'a ReportSide,
    baseline_by_name: &HashMap<&'a str, &'a ColumnSide>,
    current: &ReportSide,
    column: &str,
) -> BaselineColumnMatch<'a> {
    if let Some(exact) = baseline_by_name.get(column).copied() {
        return BaselineColumnMatch::Exact(exact);
    }
    let target = column.trim();
    let mut matches = baseline
        .columns()
        .iter()
        .filter(|c| c.name.trim() == target);
    let Some(candidate) = matches.next() else {
        return BaselineColumnMatch::Missing;
    };
    let mut conflicts = Vec::new();
    if matches.next().is_some() {
        conflicts.push(ambiguous_names(
            "baseline",
            baseline
                .columns()
                .iter()
                .map(|c| c.name.as_str())
                .filter(|name| name.trim() == target),
        ));
    }
    // Distinct names: the same name reached twice (a raw profile list) is one
    // column, while " d" and "d " stay two.
    let names: std::collections::BTreeSet<_> = current
        .columns()
        .iter()
        .map(|c| c.name.as_str())
        .filter(|name| name.trim() == target)
        .collect();
    if names.len() > 1 {
        conflicts.push(ambiguous_names("current report", names.into_iter()));
    }
    if !conflicts.is_empty() {
        return BaselineColumnMatch::Ambiguous(conflicts.join(". "));
    }
    // A projection or a partial schema can hide the exact name, or a
    // competing one, so only exact names pair then. The name that may be
    // hidden is the other side's: the current column's in the baseline, the
    // baseline column's in the current report.
    for (side, report, hidden) in [
        ("baseline", baseline, column),
        ("current report", current, candidate.name.as_str()),
    ] {
        if unenumerated_columns(report).is_some() {
            return BaselineColumnMatch::Ambiguous(format!(
                "the {side} did not profile every column of its source, so a column named \
                 {hidden:?} may exist there; only an exact name pairs"
            ));
        }
    }
    BaselineColumnMatch::Trimmed {
        column: candidate,
        name: &candidate.name,
    }
}

fn ambiguous_names<'a>(side: &str, names: impl Iterator<Item = &'a str>) -> String {
    let mut names: Vec<_> = names.collect();
    names.sort_unstable();
    let list = names
        .iter()
        .map(|name| format!("{name:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("the {side} has multiple columns whose names match after trimming whitespace: {list}")
}

fn ambiguous_baseline_check(mut check: Check, message: String) -> Check {
    check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
    check.message = message;
    check
}

/// Whether two paired columns have comparable fingerprints, and if so whether
/// they differ.
fn pair_fingerprint_changed(
    delta: &ReportDelta,
    sides: &Sides<&ReportSide>,
    baseline_name: &str,
    current_name: &str,
    a: &ColumnSide,
    b: &ColumnSide,
) -> Option<bool> {
    let definition_a = fingerprint_definition(delta.metric_semantics.a.as_ref());
    let definition_b = fingerprint_definition(delta.metric_semantics.b.as_ref());
    let comparable = definition_a.is_some()
        && definition_a == definition_b
        && fingerprint_date_forms_comparable(sides, a, b)
        && sides
            .a
            .struct_parent_nulls_comparable(baseline_name, sides.b, current_name)
        && delta.paired_column_null_tokens_comparable(baseline_name, current_name);
    comparable
        .then(|| {
            let a = a.fingerprint.as_ref()?;
            let b = b.fingerprint.as_ref()?;
            Some(a != b)
        })
        .flatten()
}

/// An unrecorded grammar keeps the fingerprints incomparable. With two
/// recorded grammars, only cells they may read differently block comparison.
fn fingerprint_date_forms_comparable(
    sides: &Sides<&ReportSide>,
    a: &ColumnSide,
    b: &ColumnSide,
) -> bool {
    let (left, right) = (sides.a.date_forms(), sides.b.date_forms());
    if left.is_none() || right.is_none() {
        return false;
    }
    if left == right {
        return true;
    }
    let change = date_forms_change(left, right);
    !a.may_reclassify_date_forms(change) && !b.may_reclassify_date_forms(change)
}

/// Display the relative change to two decimals. Subtract the counts first
/// so conversion to `f64` cannot erase their difference.
fn displayed_count_change(before: usize, after: usize) -> f64 {
    let magnitude = rounded_2(before.abs_diff(after) as f64 / before as f64 * 100.0);
    if after < before {
        -magnitude
    } else {
        magnitude
    }
}

/// Compare `difference * 100 <= baseline * percent` exactly, including when
/// the integers are cross-products of two counts. Policy validation has
/// already checked that the limit is finite and nonnegative.
fn count_change_within_limit(difference: u128, baseline: u128, percent: f64) -> bool {
    if difference == 0 || percent == 0.0 {
        return difference == 0;
    }
    let change =
        NormalizedDecimal::parse(&format!("{difference}e2")).expect("integer with exponent");
    let limit = NormalizedDecimal::parse(&format!("{percent:e}")).expect("finite percentage");
    change.cmp(&limit.times_count(baseline)).is_le()
}

/// Compare `|after - before| * 100 <= |before| * percent` exactly, on the
/// shortest decimal form of each number, so 0.1 to 0.09 is 10% and not the
/// little more its `f64` difference makes. Policy validation has already
/// checked that the limit is finite and nonnegative.
fn relative_change_within(before: f64, after: f64, percent: f64) -> bool {
    if before == after {
        return true;
    }
    if before == 0.0 || percent == 0.0 {
        return false;
    }
    let decimal = |value: f64| NormalizedDecimal::parse(&format!("{value:e}"));
    let (before, after, percent) = (
        decimal(before.abs()).expect("finite mean"),
        // Mirrored with the baseline's sign, which leaves the distance as is.
        decimal(if before < 0.0 { -after } else { after }).expect("finite mean"),
        decimal(percent).expect("finite percentage"),
    );
    let mut difference = after.minus(&before).expect("two finite numbers");
    difference.negative = false;
    difference.msb_exp += 2;
    difference.cmp(&percent.times(&before)).is_le()
}

/// `message`, followed when `estimated` by what would make the report's
/// duplicate-row count exact: the setting, the limit the count was made
/// under, and a value that covers every row it was made over (#1292).
fn with_exact_count_hint(message: &str, report: &ProfileReport, estimated: bool) -> String {
    let uniqueness = report
        .quality
        .as_ref()
        .and_then(|quality| quality.metrics.uniqueness.as_ref())
        .filter(|uniqueness| estimated && uniqueness.duplicate_rows_approximate);
    let Some(uniqueness) = uniqueness else {
        return message.to_string();
    };
    let rows = uniqueness.rows_checked;
    match uniqueness.duplicate_rows_exact_limit {
        Some(limit) => format!(
            "{message}. It was counted under a duplicate_rows_exact_limit of {limit} distinct \
             rows; a limit of {rows}, the rows checked, counts every row exactly"
        ),
        None => format!(
            "{message}. A duplicate_rows_exact_limit of {rows}, the rows checked, counts every \
             row exactly"
        ),
    }
}

/// The message of a `forbid_finding` check whose rule could not look.
const FINDING_NOT_EVALUATED: &str =
    "the finding's rule could not look at the whole report, and found no finding";

/// What a finding is about, which decides how far a partial scan answers a
/// `forbid_finding` check under [`PolicyScope::FullSource`].
///
/// Exhaustive on purpose: a new findings code has to say which it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FindingReach {
    /// How the source was read: the scan itself, the delimiter detection over
    /// its first records, or the shape of a JSON document. Decided whatever
    /// part of the source was read.
    Read,
    /// Something rows witness, which more rows cannot retract: duplicates, a
    /// repeated key, a skipped or ragged record. A finding
    /// fails a partial scan; its absence passes only a complete one.
    Witness,
    /// A date finding, which more rows can retract by changing the slash-date order.
    DateWitness,
    /// A share of a column's values, which more rows can move either way.
    /// Decided only on a complete scan.
    Share,
}

impl FindingReach {
    fn of(code: FindingCode) -> Self {
        match code {
            FindingCode::PartialScan
            | FindingCode::DelimiterAmbiguous
            | FindingCode::HeaderNotSplit
            | FindingCode::NestedRecords => Self::Read,
            FindingCode::FutureDates | FindingCode::TemporalOrderViolations => Self::DateWitness,
            FindingCode::DuplicateRows
            | FindingCode::KeyDuplicates
            | FindingCode::RaggedRows
            | FindingCode::RecordsSkipped
            | FindingCode::UnterminatedQuote => Self::Witness,
            FindingCode::AllNull
            | FindingCode::AmbiguousDotGrouping
            | FindingCode::NumericDates
            | FindingCode::ConstantColumn
            | FindingCode::LocaleNumbers
            | FindingCode::MixedTypes
            | FindingCode::NullHeavy
            | FindingCode::SensitivePattern => Self::Share,
        }
    }
}

/// Why a side's profiled columns may not be all of its source's columns, or
/// `None` when they are: every column was selected and the column set covers
/// the source. The selection is named ahead of the coverage, since a
/// projection leaves columns out however much of the source was read.
fn unenumerated_columns(side: &ReportSide) -> Option<NotEvaluated> {
    match side.column_selection() {
        None => Some(NotEvaluated::SettingUnrecorded {
            setting: "columns".to_string(),
        }),
        Some(ColumnSelection::All) => side
            .schema_evidence()
            .gap()
            .map(|gap| NotEvaluated::EvidenceIncomplete { gap }),
        Some(_) => Some(NotEvaluated::ColumnNotProfiled),
    }
}

fn column_names(side: &ReportSide) -> HashSet<&str> {
    side.columns()
        .iter()
        .map(|column| column.name.as_str())
        .collect()
}

fn baseline_reading(
    observed: Option<f64>,
    evidence: Evidence,
    change: Option<f64>,
) -> BaselineReading {
    BaselineReading {
        observed: observed.map(MetricValue::Percentage),
        evidence,
        change: change.map(MetricValue::Percentage),
        bounds: None,
    }
}

/// Why a column both sides profiled has no comparable fingerprints, when
/// `pair_fingerprint_changed` left the comparison undecided.
fn fingerprint_gap(
    delta: &ReportDelta,
    sides: &Sides<&ReportSide>,
    baseline_name: &str,
    current_name: &str,
    a: &ColumnSide,
    b: &ColumnSide,
) -> NotEvaluated {
    let definition_a = fingerprint_definition(delta.metric_semantics.a.as_ref());
    let definition_b = fingerprint_definition(delta.metric_semantics.b.as_ref());
    let not_comparable = |definition: &str| NotEvaluated::DefinitionNotComparable {
        definition: definition.to_string(),
    };
    if !sides
        .a
        .struct_parent_nulls_comparable(baseline_name, sides.b, current_name)
    {
        struct_parent_nulls_gap()
    } else if !delta.paired_column_null_tokens_comparable(baseline_name, current_name) {
        null_tokens_gap()
    } else if definition_a.zip(definition_b).is_some_and(|(a, b)| a != b) {
        not_comparable("column_fingerprint")
    } else if definition_a.is_some() && !fingerprint_date_forms_comparable(sides, a, b) {
        not_comparable("date_forms")
    } else if a.fingerprint.is_none() || b.fingerprint.is_none() {
        NotEvaluated::FingerprintUnavailable {
            baseline_cause: a
                .fingerprint
                .is_none()
                .then(|| sides.a.fingerprint_absence(a)),
            current_cause: b
                .fingerprint
                .is_none()
                .then(|| sides.b.fingerprint_absence(b)),
        }
    } else {
        not_comparable("column_fingerprint")
    }
}

fn struct_parent_nulls_gap() -> NotEvaluated {
    NotEvaluated::DefinitionNotComparable {
        definition: "struct_parent_nulls".to_string(),
    }
}

pub(crate) fn null_tokens_gap() -> NotEvaluated {
    NotEvaluated::DefinitionNotComparable {
        definition: "null_tokens".to_string(),
    }
}

/// The characters of a value a check message quotes. The evidence keeps it whole.
const MESSAGE_VALUE_CHARS: usize = 80;

/// The canonical values an `allowed_values` rule accepts, under both readings
/// of an ambiguous slash date: the column decides which one applies (#1067).
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct AllowedValues {
    day_first: BTreeSet<String>,
    month_first: BTreeSet<String>,
    /// With every digit of a long literal, which a decimal column keeps and
    /// every other column reads as the nearest float.
    exact: BTreeSet<String>,
}

impl AllowedValues {
    pub(crate) fn insert_text(&mut self, raw: &str) {
        use dataprof_metrics::stats::canonical_value;
        self.day_first
            .insert(canonical_value::canonicalize_present_text(raw));
        self.month_first
            .insert(canonical_value::canonicalize_present_text_month_first(raw));
        self.exact
            .insert(canonical_value::canonicalize_exact_text(raw));
    }

    pub(crate) fn insert_canonical(&mut self, value: String) {
        self.day_first.insert(value.clone());
        self.month_first.insert(value.clone());
        self.exact.insert(value);
    }

    /// The distinct values under the reading that leaves more of them.
    fn len(&self) -> usize {
        self.day_first
            .len()
            .max(self.month_first.len())
            .max(self.exact.len())
    }

    /// A column can hold decimals without declaring them (a pandas `object`
    /// column), so an exact number is allowed in any column.
    fn contains(&self, value: &str, order: Option<SlashDateOrder>, decimal: bool) -> bool {
        self.read_in(order, decimal).contains(value)
            || (!reads_as_date(value) && self.exact.contains(value))
    }

    fn read_in(&self, order: Option<SlashDateOrder>, decimal: bool) -> &BTreeSet<String> {
        if decimal {
            &self.exact
        } else if order == Some(SlashDateOrder::MonthFirst) {
            &self.month_first
        } else {
            &self.day_first
        }
    }
}

/// Whether one side reads ambiguous slash dates month first and the other day
/// first only by default, so the same cell can carry a different value.
pub(crate) fn slash_readings_conflict(
    a: Option<SlashDateOrder>,
    b: Option<SlashDateOrder>,
) -> bool {
    use SlashDateOrder::{AssumedDayFirst, Mixed, MonthFirst};
    matches!(
        (a, b),
        (Some(MonthFirst), Some(AssumedDayFirst | Mixed))
            | (Some(AssumedDayFirst | Mixed), Some(MonthFirst))
    )
}

/// Whether a canonical value is a date or timestamp.
pub(crate) fn reads_as_date(value: &str) -> bool {
    value
        .get(..10)
        .is_some_and(|day| chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").is_ok())
}

/// Drop the dates, whose reading is not settled, and say whether nothing is left.
fn drop_dates(values: &mut Vec<&dataprof_core::ValueCountItem>) -> bool {
    values.retain(|item| !reads_as_date(&item.value));
    values.is_empty()
}

/// Format up to five unexpected or new values with their row counts for a
/// failed `allowed_values` or `forbid_new_values` check message (#1067).
fn format_unexpected_values_message(
    adjective: &str,
    where_text: &str,
    distinct_unexpected: usize,
    samples: &[dataprof_core::ValueCountItem],
) -> String {
    let noun = if distinct_unexpected == 1 {
        "value"
    } else {
        "values"
    };
    let listed = samples
        .iter()
        .map(
            |item| match item.value.char_indices().nth(MESSAGE_VALUE_CHARS) {
                Some((end, _)) => format!("{:?}... ({})", &item.value[..end], item.count),
                None => format!("{:?} ({})", item.value, item.count),
            },
        )
        .collect::<Vec<_>>()
        .join(", ");
    if distinct_unexpected > samples.len() {
        format!(
            "{distinct_unexpected} {adjective} {noun} {where_text} (showing {}): {listed}",
            samples.len()
        )
    } else {
        format!("{distinct_unexpected} {adjective} {noun} {where_text}: {listed}")
    }
}

/// Leave a rule about change unevaluated, with a fixed sentence naming why.
fn not_evaluated_change(mut check: Check, reason: NotEvaluated, subject: &str) -> Check {
    check.message = match &reason {
        NotEvaluated::NotAssessed if check.column.is_some() => {
            "no values were read for this column".to_string()
        }
        NotEvaluated::NotAssessed => format!("{subject} was not assessed in this report"),
        NotEvaluated::ColumnNotProfiled => "this column has no profile in the report".to_string(),
        NotEvaluated::NotInBaseline => format!("the baseline carries no value for {subject}"),
        NotEvaluated::ApproximateCount => format!(
            "{subject} is an estimate on at least one side, or not recorded as exact, and an \
             estimate falling is not a column collapsing"
        ),
        NotEvaluated::ZeroBaseline => {
            format!("{subject} was 0 in the baseline, so a change from it has no size in percent")
        }
        NotEvaluated::SchemaChanged => format!(
            "the two reports profiled different columns, so {subject} has a different subject \
             on each side"
        ),
        NotEvaluated::DimensionsChanged => {
            format!("{subject} averages a different set of assessed dimensions on each side")
        }
        NotEvaluated::DefinitionNotComparable { .. } => format!(
            "a measurement definition {subject} depends on is not recorded identically in both \
             reports"
        ),
        NotEvaluated::FingerprintUnavailable {
            baseline_cause,
            current_cause,
        } => match (baseline_cause, current_cause) {
            (Some(a), Some(b)) => format!(
                "the baseline fingerprint is unavailable because {a}. The current fingerprint is unavailable because {b}"
            ),
            (Some(a), None) => format!("the baseline fingerprint is unavailable because {a}"),
            (None, Some(b)) => format!("the current fingerprint is unavailable because {b}"),
            (None, None) => "a fingerprint is unavailable".into(),
        },
        NotEvaluated::SettingChanged { .. } => format!(
            "a setting that moves {subject} on unchanged data differs between the two reports"
        ),
        NotEvaluated::SettingUnrecorded { .. } => format!(
            "a setting that moves {subject} on unchanged data is not recorded in both reports"
        ),
        NotEvaluated::QualityUnavailable { .. } => {
            "the report carries no quality assessment".to_string()
        }
        NotEvaluated::EvidenceIncomplete { .. } => evidence_message(subject),
        // Only a `forbid_finding` check, which is not a rule about change,
        // carries this reason.
        NotEvaluated::FindingNotEvaluated { .. } => FINDING_NOT_EVALUATED.to_string(),
        NotEvaluated::GroupsUnavailable { state } => groups_unavailable_message(state),
        NotEvaluated::GroupKeyConflict => {
            "two policy entries name this group under this report's key reading".to_string()
        }
        NotEvaluated::SlashOrderConflict => {
            format!("{subject} reads ambiguous slash dates in opposite orders")
        }
    };
    check.status = CheckStatus::NotEvaluated(reason);
    check
}

fn evidence_message(subject: &str) -> String {
    format!(
        "{subject} was computed over part of the source on at least one side, which bounds \
         nothing about the rest"
    )
}

/// A recorded measurement definition a rule about change depends on.
#[derive(Debug, Clone, Copy)]
enum Definition {
    /// The text values counted as null, behind every null count and so every
    /// score.
    NullTokens,
    /// What a pattern match counts, behind the validity score.
    PatternMatchCount,
    /// What the range and sign rules count, behind the accuracy score.
    RangeRuleCount,
    /// What key uniqueness divides by, behind the uniqueness score.
    KeyUniquenessUnits,
    /// Which column key uniqueness may measure, behind the uniqueness score.
    KeyColumnSource,
    /// How values meet outlier fences and rule bounds, behind the accuracy
    /// score.
    AccuracyComparison,
    /// How a JSON number its `f64` does not hold is read, behind the
    /// consistency, precision, uniqueness and accuracy scores.
    JsonNumberReading,
    /// How a sampled score estimates the score over every scanned value,
    /// behind the consistency, accuracy, timeliness, validity and precision
    /// scores.
    SampledScoreEstimator,
    /// Which text forms read as dates, behind the consistency and timeliness
    /// scores.
    DateForms,
    /// Which values a column is typed and scored from, and which dimensions
    /// carry `score_bounds` intervals (#788): consistency, accuracy,
    /// precision, timeliness and validity.
    ValueFacts,
    /// Which columns timeliness checks for stale dates (declared
    /// `temporal_columns` only) and where unparseable dates on inferred
    /// `Date` columns are scored (consistency): timeliness and consistency.
    TimelinessStaleness,
    /// How precision reads decimal scale (literal fractional digits) and
    /// whether it is scored (diagnostic-only, excluded from `overall_score`).
    PrecisionScoring,
    /// Which components participate in the accuracy score (rules only;
    /// outliers reported as unscored diagnostics).
    AccuracyScoring,
    /// Which components participate in the completeness score (cell share only;
    /// `incomplete_rows` reported as an unscored diagnostic).
    CompletenessScoring,
    /// How consistency scores a column with mixed slash-date order (#1451).
    SlashDateConsistency,
    /// What timeliness compares in a start/end pair (#1471).
    TemporalPairOrder,
    /// Which values consistency checks for mixed decimal separators (#1552).
    DecimalSeparatorValues,
}

impl Definition {
    fn key(self) -> &'static str {
        match self {
            Self::NullTokens => "null_tokens",
            Self::PatternMatchCount => "pattern_match_count",
            Self::RangeRuleCount => "range_rule_count",
            Self::KeyUniquenessUnits => "key_uniqueness_units",
            Self::KeyColumnSource => "key_column_source",
            Self::AccuracyComparison => "accuracy_comparison",
            Self::JsonNumberReading => "json_number_reading",
            Self::SampledScoreEstimator => "sampled_score_estimator",
            Self::DateForms => "date_forms",
            Self::ValueFacts => "value_facts",
            Self::TimelinessStaleness => "timeliness_staleness",
            Self::PrecisionScoring => "precision_scoring",
            Self::AccuracyScoring => "accuracy_scoring",
            Self::CompletenessScoring => "completeness_scoring",
            Self::SlashDateConsistency => "slash_date_consistency",
            Self::TemporalPairOrder => "temporal_pair_order",
            Self::DecimalSeparatorValues => "decimal_separator_values",
        }
    }

    /// Whether a change of this definition can move the number a rule reads
    /// on either of two runs (#1317). One that cannot leaves both numbers as
    /// the other definition computes them, so the rule needs no record of
    /// it.
    fn reaches(self, facts: &RunFacts) -> bool {
        match self {
            Self::SampledScoreEstimator => facts.part_of_source,
            Self::JsonNumberReading => facts.json_numbers,
            Self::DateForms => facts.changed_datetimes,
            Self::DecimalSeparatorValues => facts.separators_in_text,
            Self::ValueFacts => {
                facts.retyped_columns
                    || facts.sampled_consistency_precision
                    || facts.sampled_accuracy_rules
                    || facts.timeliness_changed
                    || facts.shrunk_score_bounds
            }
            Self::NullTokens
            | Self::PatternMatchCount
            | Self::RangeRuleCount
            | Self::KeyUniquenessUnits
            | Self::KeyColumnSource
            | Self::AccuracyComparison
            | Self::TimelinessStaleness
            | Self::PrecisionScoring
            | Self::AccuracyScoring
            | Self::CompletenessScoring
            | Self::SlashDateConsistency
            | Self::TemporalPairOrder => true,
        }
    }

    /// Whether both sides recorded the definition, with the same value.
    fn same(self, a: &MetricSemantics, b: &MetricSemantics, null_tokens_comparable: bool) -> bool {
        fn agree<T: PartialEq>(a: &Option<T>, b: &Option<T>) -> bool {
            a.is_some() && a == b
        }
        match self {
            Self::NullTokens => null_tokens_comparable,
            Self::PatternMatchCount => agree(&a.pattern_match_count, &b.pattern_match_count),
            Self::RangeRuleCount => agree(&a.range_rule_count, &b.range_rule_count),
            Self::KeyUniquenessUnits => agree(&a.key_uniqueness_units, &b.key_uniqueness_units),
            Self::KeyColumnSource => agree(&a.key_column_source, &b.key_column_source),
            Self::AccuracyComparison => agree(&a.accuracy_comparison, &b.accuracy_comparison),
            Self::JsonNumberReading => agree(&a.json_number_reading, &b.json_number_reading),
            Self::SampledScoreEstimator => {
                agree(&a.sampled_score_estimator, &b.sampled_score_estimator)
            }
            Self::DateForms => agree(&a.date_forms, &b.date_forms),
            Self::ValueFacts => agree(&a.value_facts, &b.value_facts),
            Self::TimelinessStaleness => agree(&a.timeliness_staleness, &b.timeliness_staleness),
            Self::PrecisionScoring => agree(&a.precision_scoring, &b.precision_scoring),
            Self::AccuracyScoring => agree(&a.accuracy_scoring, &b.accuracy_scoring),
            Self::CompletenessScoring => agree(&a.completeness_scoring, &b.completeness_scoring),
            Self::SlashDateConsistency => {
                agree(&a.slash_date_consistency, &b.slash_date_consistency)
            }
            Self::TemporalPairOrder => agree(&a.temporal_pair_order, &b.temporal_pair_order),
            Self::DecimalSeparatorValues => {
                agree(&a.decimal_separator_values, &b.decimal_separator_values)
            }
        }
    }
}

/// What two runs recorded about the facts some definitions move a number
/// through (#1317). Each is true when either side may meet it, and when a
/// side did not record it.
struct RunFacts {
    /// The score was computed over a sample of the values the scan read: a
    /// score over every value read is the same under either
    /// `sampled_score_estimator`, however much of the source the scan read.
    part_of_source: bool,
    /// The source may hold a JSON number, which `json_number_reading` reads.
    json_numbers: bool,
    /// A scored column may hold a datetime that one side's `date_forms`
    /// reads as a date and the other's as text.
    changed_datetimes: bool,
    /// A side that checked every value for mixed decimal separators counted
    /// a failure, which may be punctuation.
    separators_in_text: bool,
    /// A column may have been typed otherwise than `value_facts` types it:
    /// from a sample of its values, or as digit codes for one zero-padded
    /// value.
    retyped_columns: bool,
    /// The legacy side may have scored consistency or precision from a sample.
    sampled_consistency_precision: bool,
    /// The legacy side may have scored accuracy range/sign rules from a sample.
    sampled_accuracy_rules: bool,
    /// The legacy side may have used a sample, the old date reader, or pairs
    /// without row alignment and null handling.
    timeliness_changed: bool,
    /// The legacy side may have used different bounds for sampled validity.
    shrunk_score_bounds: bool,
}

impl RunFacts {
    /// The facts of two sides, for the score of `dimension`, the overall one
    /// for `None`.
    fn of(sides: &Sides<&ReportSide>, dimension: Option<QualityDimension>) -> Self {
        Self {
            part_of_source: !(sides.a.sample_evidence(dimension).is_complete()
                && sides.b.sample_evidence(dimension).is_complete()),
            json_numbers: sides.a.may_read_json_numbers() || sides.b.may_read_json_numbers(),
            changed_datetimes: {
                let change = date_forms_change(sides.a.date_forms(), sides.b.date_forms());
                sides.a.may_hold_changed_datetimes(change)
                    || sides.b.may_hold_changed_datetimes(change)
            },
            separators_in_text: sides.a.may_count_separators_in_text()
                || sides.b.may_count_separators_in_text(),
            retyped_columns: sides.a.may_type_columns_otherwise()
                || sides.b.may_type_columns_otherwise(),
            sampled_consistency_precision: sides.a.may_sample_consistency_or_precision(dimension)
                || sides.b.may_sample_consistency_or_precision(dimension),
            sampled_accuracy_rules: sides.a.may_sample_accuracy_rules(dimension)
                || sides.b.may_sample_accuracy_rules(dimension),
            timeliness_changed: sides.a.may_move_timeliness(dimension)
                || sides.b.may_move_timeliness(dimension),
            shrunk_score_bounds: sides.a.may_move_score_bounds(dimension)
                || sides.b.may_move_score_bounds(dimension),
        }
    }
}

/// The definitions a score reads. Text length and the shape-moment estimator
/// feed no score.
fn score_definitions(dimension: Option<QualityDimension>) -> &'static [Definition] {
    match dimension {
        None => &[
            Definition::NullTokens,
            Definition::PatternMatchCount,
            Definition::RangeRuleCount,
            Definition::KeyUniquenessUnits,
            Definition::KeyColumnSource,
            Definition::AccuracyComparison,
            Definition::JsonNumberReading,
            Definition::SampledScoreEstimator,
            Definition::DateForms,
            Definition::ValueFacts,
            Definition::TimelinessStaleness,
            Definition::PrecisionScoring,
            Definition::AccuracyScoring,
            Definition::CompletenessScoring,
            Definition::SlashDateConsistency,
            Definition::TemporalPairOrder,
            Definition::DecimalSeparatorValues,
        ],
        Some(QualityDimension::Validity) => &[
            Definition::NullTokens,
            Definition::PatternMatchCount,
            Definition::SampledScoreEstimator,
            Definition::ValueFacts,
        ],
        Some(QualityDimension::Accuracy) => &[
            Definition::NullTokens,
            Definition::RangeRuleCount,
            Definition::AccuracyComparison,
            Definition::JsonNumberReading,
            Definition::SampledScoreEstimator,
            Definition::ValueFacts,
            Definition::AccuracyScoring,
        ],
        Some(QualityDimension::Uniqueness) => &[
            Definition::NullTokens,
            Definition::KeyUniquenessUnits,
            Definition::KeyColumnSource,
            Definition::JsonNumberReading,
        ],
        Some(QualityDimension::Consistency) => &[
            Definition::NullTokens,
            Definition::JsonNumberReading,
            Definition::SampledScoreEstimator,
            Definition::DateForms,
            Definition::ValueFacts,
            Definition::TimelinessStaleness,
            Definition::SlashDateConsistency,
            Definition::DecimalSeparatorValues,
        ],
        Some(QualityDimension::Precision) => &[
            Definition::NullTokens,
            Definition::JsonNumberReading,
            Definition::SampledScoreEstimator,
            Definition::ValueFacts,
            Definition::PrecisionScoring,
        ],
        Some(QualityDimension::Timeliness) => &[
            Definition::NullTokens,
            Definition::SampledScoreEstimator,
            Definition::DateForms,
            Definition::ValueFacts,
            Definition::TimelinessStaleness,
            Definition::TemporalPairOrder,
        ],
        Some(QualityDimension::Completeness) => {
            &[Definition::NullTokens, Definition::CompletenessScoring]
        }
    }
}

/// The first definition the two sides do not both record identically.
fn definition_gap<'d>(
    a: Option<&MetricSemantics>,
    b: Option<&MetricSemantics>,
    null_tokens_comparable: bool,
    mut definitions: impl Iterator<Item = &'d Definition>,
) -> Option<NotEvaluated> {
    definitions
        .find(|definition| {
            !a.zip(b)
                .is_some_and(|(a, b)| definition.same(a, b, null_tokens_comparable))
        })
        .map(|definition| NotEvaluated::DefinitionNotComparable {
            definition: definition.key().to_string(),
        })
}

/// Reads one hint list out of a report's recorded hints.
type HintColumns = fn(&RecordedHints) -> &Vec<String>;

/// How one setting compares across the two sides.
#[derive(Debug, Clone, Copy)]
enum Agreement {
    Same,
    Changed,
    Unrecorded,
}

fn agreement<T: PartialEq + ?Sized>(a: Option<&T>, b: Option<&T>) -> Agreement {
    match (a, b) {
        (Some(a), Some(b)) if a == b => Agreement::Same,
        (Some(_), Some(_)) => Agreement::Changed,
        _ => Agreement::Unrecorded,
    }
}

/// [`NotEvaluated::SettingChanged`] on `metric_packs` when one side ran
/// pattern detection and the other did not, and the score the rule reads
/// moved because of it. Validity scores the detected patterns, so a side
/// without the `patterns` pack assesses no validity, and its overall score
/// averages the other dimensions. The rule reads the packs only where that
/// shows: the validity score, and the overall score when validity is
/// assessed on one side only. No other score reads a pack: without
/// `quality` a side has no score at all, and `statistics` moves none.
///
/// Checked before the reasons that name the effect (`not_assessed`,
/// `not_in_baseline`, `dimensions_changed`), so the rule names the cause.
/// A side that did not record its packs (written before 0.14) leaves those
/// reasons to decide, as they did before: two sides that both assessed
/// validity both ran pattern detection, so the packs need no record there.
fn pack_gap(delta: &ReportDelta, dimension: Option<QualityDimension>) -> Option<NotEvaluated> {
    let packs = &delta.configuration.metric_packs;
    let patterns = |packs: &Vec<MetricPack>| packs.contains(&MetricPack::Patterns);
    let differ = packs.a.as_ref().map(patterns)? != packs.b.as_ref().map(patterns)?;
    let validity_moved = || {
        delta
            .dimensions
            .iter()
            .find(|change| change.dimension == QualityDimension::Validity)
            .is_some_and(|change| change.score.a.is_some() != change.score.b.is_some())
    };
    let reads = match dimension {
        Some(dimension) => dimension == QualityDimension::Validity,
        None => validity_moved(),
    };
    (differ && reads).then(|| NotEvaluated::SettingChanged {
        setting: "metric_packs".to_string(),
    })
}

/// The first setting a score reads that the two sides do not both record
/// identically. The overall score reads every setting. A dimension reads the
/// identifier hint, which retypes its columns and names the key uniqueness
/// reads, except completeness, which counts nulls whatever the type. Uniqueness
/// also reads `row_ignore_columns`, which decides which columns enter
/// `duplicate_rows` (reports without the field compare as ignoring nothing).
/// Accuracy also reads the positive hint, timeliness the temporal ones and its
/// clock, and validity the locale, which ranks the detected patterns it scores.
/// The clock and `row_ignore_columns` are read only when `score_reads` says the
/// score depends on their dimension (see [`score_reads`]): a side without a
/// timeliness score records no clock, and an average without uniqueness does
/// not move with the ignored columns.
fn setting_gap(
    configuration: &ConfigurationComparison,
    identifiers: &Sides<Option<&[String]>>,
    dimension: Option<QualityDimension>,
    clock_rule: TimelinessClockRule,
    score_reads: impl Fn(QualityDimension) -> bool,
) -> Option<NotEvaluated> {
    let hints = &configuration.semantic_hints;
    let reads = |dimensions: &[QualityDimension]| {
        dimension.is_none_or(|dimension| dimensions.contains(&dimension))
    };
    let hint = |columns: HintColumns| {
        agreement(hints.a.as_ref().map(columns), hints.b.as_ref().map(columns))
    };
    let recorded = |same: Option<bool>| match same {
        Some(true) => Agreement::Same,
        Some(false) => Agreement::Changed,
        None => Agreement::Unrecorded,
    };
    // Both sides record the pairs themselves from 0.14. A side written before
    // records only the columns the pairs named, not which pairs with which,
    // so there only two empty pair lists are known to agree.
    let pairs = match configuration.temporal_pairs.same {
        Some(same) => recorded(Some(same)),
        None => match hint(|hints| &hints.temporal_pair_columns) {
            Agreement::Same
                if hints
                    .a
                    .as_ref()
                    .is_some_and(|hints| !hints.temporal_pair_columns.is_empty()) =>
            {
                Agreement::Unrecorded
            }
            other => other,
        },
    };
    let settings = [
        (
            "score_weights",
            dimension.is_none(),
            recorded(configuration.score_weights.same),
        ),
        (
            "identifier_columns",
            dimension != Some(QualityDimension::Completeness),
            // In the order given: the first one present is the key.
            agreement(identifiers.a, identifiers.b),
        ),
        (
            "positive_columns",
            reads(&[QualityDimension::Accuracy]),
            hint(|hints| &hints.positive_columns),
        ),
        (
            "temporal_columns",
            reads(&[QualityDimension::Timeliness]),
            hint(|hints| &hints.temporal_columns),
        ),
        (
            "temporal_pairs",
            reads(&[QualityDimension::Timeliness]),
            pairs,
        ),
        (
            "pattern_locale",
            reads(&[QualityDimension::Validity]),
            recorded(configuration.pattern_locale.same),
        ),
        (
            "timeliness_clock",
            reads(&[QualityDimension::Timeliness]) && score_reads(QualityDimension::Timeliness),
            clock_agreement(
                clock_rule,
                configuration.timeliness_clock.a.as_ref(),
                configuration.timeliness_clock.b.as_ref(),
            ),
        ),
        (
            "row_ignore_columns",
            reads(&[QualityDimension::Uniqueness]) && score_reads(QualityDimension::Uniqueness),
            match &configuration.row_ignore_columns {
                Some(cmp) => recorded(cmp.same),
                None => Agreement::Same,
            },
        ),
    ];
    settings
        .into_iter()
        .filter(|(_, read, _)| *read)
        .find_map(|(setting, _, agreement)| match agreement {
            Agreement::Same => None,
            Agreement::Changed => Some(NotEvaluated::SettingChanged {
                setting: setting.to_string(),
            }),
            Agreement::Unrecorded => Some(NotEvaluated::SettingUnrecorded {
                setting: setting.to_string(),
            }),
        })
}

/// Whether the score a rule reads depends on the dimension `read`: both sides
/// carry that dimension's score and, for the overall score, it carries weight
/// in the average. A dimension weighted `0.0` still reports its score but
/// moves no average. The overall rule compares the weights before the other
/// settings, so the evaluated report's weight stands for both sides; an
/// unrecorded weight counts as one, and leaves the rule unevaluated on
/// `score_weights` first.
fn score_reads(
    delta: &ReportDelta,
    dimension: Option<QualityDimension>,
    read: QualityDimension,
) -> bool {
    let scored = delta
        .dimensions
        .iter()
        .find(|change| change.dimension == read)
        .is_some_and(|change| change.score.a.is_some() && change.score.b.is_some());
    let weighted = dimension.is_some()
        || delta
            .configuration
            .score_weights
            .b
            .as_ref()
            .is_none_or(|weights| weights.weight(read) > 0.0);
    scored && weighted
}

/// How the two recorded timeliness clocks compare under the policy's rule.
/// The time zone and the maximum age define what "today" and "stale" mean,
/// so they must match under either rule; the reference date may differ only
/// between two rolling clocks under [`TimelinessClockRule::Rolling`]. The
/// mode alone moves no score, so two clocks at the same date agree whichever
/// way each date was chosen.
fn clock_agreement(
    rule: TimelinessClockRule,
    a: Option<&TimelinessClock>,
    b: Option<&TimelinessClock>,
) -> Agreement {
    let (Some(a), Some(b)) = (a, b) else {
        return Agreement::Unrecorded;
    };
    let rolling = |clock: &TimelinessClock| clock.mode == TimelinessClockMode::Rolling;
    let date_free = rule == TimelinessClockRule::Rolling && rolling(a) && rolling(b);
    let same_basis = a.timezone == b.timezone && a.max_data_age_years == b.max_data_age_years;
    if same_basis && (date_free || a.reference_date == b.reference_date) {
        Agreement::Same
    } else {
        Agreement::Changed
    }
}

fn check_percentage(
    code: CheckCode,
    subject: Option<String>,
    value: f64,
) -> Result<(), PolicyError> {
    if value.is_finite() && (0.0..=PERCENTAGE_MAX).contains(&value) {
        return Ok(());
    }
    Err(PolicyError::ThresholdOutOfRange {
        code,
        subject,
        value,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueBoundKind {
    Min,
    Max,
}

pub(crate) use dataprof_core::serde_helpers::settled_rounded_4;

/// What to do about a bound that [`bound_reads_as_itself`] refuses. Its
/// shortest decimal form is the same `f64`, so it would be refused again.
pub(crate) const FEWER_DIGITS: &str = "give a bound with fewer digits";

/// Whether a value bound's shortest decimal form, the number the exact
/// comparison reads, is the bound itself. Only a whole number past `2^53`
/// can differ: `2^60` is exact as an `f64` but prints as
/// `1152921504606847000`. From `2^127` up no exact extreme reaches the
/// bound's magnitude, so the difference cannot change a verdict.
pub(crate) fn bound_reads_as_itself(value: f64) -> bool {
    if !value.is_finite() || value.fract() != 0.0 || value.abs() >= 2f64.powi(127) {
        return true;
    }
    cmp_decimal_to_f64(&(value as i128).to_string(), value) == Some(std::cmp::Ordering::Equal)
}

/// Turn `-0.0` into `+0.0` so serialized checks never emit `-0.0`.
pub(crate) fn normalize_zero(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

/// A finite decimal number in canonical normalized scientific form, so two
/// decimals of any width and scale compare exactly without rounding through
/// `f64` or overflowing `i128`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NormalizedDecimal {
    negative: bool,
    /// Significant ASCII digits with no leading or trailing `'0'`.
    /// Empty iff the value is zero (`negative == false`, `msb_exp == 0`).
    digits: Vec<u8>,
    /// Base-10 exponent of `digits[0]` (`floor(log10(|value|))`).
    msb_exp: i128,
}

impl NormalizedDecimal {
    /// Scale a shortest f64 decimal by a positive count or cross-product.
    /// Its significand has at most 17 digits. Multiplying one base-10 digit
    /// at a time keeps each product and carry in u64, even if the full
    /// product exceeds u128. The exponent stays separate.
    fn times_count(mut self, count: u128) -> Self {
        debug_assert!(count > 0 && !self.digits.is_empty() && self.digits.len() <= 17);
        let significand = self
            .digits
            .iter()
            .fold(0_u64, |value, &digit| value * 10 + u64::from(digit - b'0'));
        let mut carry = 0;
        let mut product = Vec::new();
        for digit in count.to_string().bytes().rev() {
            let value = u64::from(digit - b'0') * significand + carry;
            product.push(b'0' + (value % 10) as u8);
            carry = value / 10;
        }
        while carry > 0 {
            product.push(b'0' + (carry % 10) as u8);
            carry /= 10;
        }
        self.msb_exp += product.len() as i128 - self.digits.len() as i128;
        let first = product
            .iter()
            .position(|&digit| digit != b'0')
            .expect("nonzero product");
        self.digits = product.into_iter().skip(first).rev().collect();
        self
    }

    /// The product of two nonzero shortest `f64` decimals, the second
    /// positive. Its at most 17 digits are the count, and its exponent is
    /// added back.
    fn times(self, other: &Self) -> Self {
        let digits = other.digits.iter().fold(0_u128, |value, &digit| {
            value * 10 + u128::from(digit - b'0')
        });
        let mut product = self.times_count(digits);
        product.msb_exp += other.msb_exp - (other.digits.len() as i128 - 1);
        product
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let (negative, rest) = match text.as_bytes().first()? {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (mantissa, exponent) = match rest.find(['e', 'E']) {
            Some(pos) => {
                let exp_text = &rest[pos + 1..];
                if exp_text.is_empty()
                    || exp_text
                        .bytes()
                        .any(|b| !matches!(b, b'0'..=b'9' | b'+' | b'-'))
                {
                    return None;
                }
                let exp = exp_text.parse::<i128>().ok()?;
                (&rest[..pos], exp)
            }
            None => (rest, 0_i128),
        };
        let mut raw_digits = Vec::with_capacity(mantissa.len());
        let mut seen_dot = false;
        let mut frac_digits: i128 = 0;
        for byte in mantissa.bytes() {
            match byte {
                b'0'..=b'9' => {
                    raw_digits.push(byte);
                    if seen_dot {
                        frac_digits = frac_digits.checked_add(1)?;
                    }
                }
                b'.' if !seen_dot => seen_dot = true,
                _ => return None,
            }
        }
        if raw_digits.is_empty() {
            return None;
        }
        let Some(first_nz) = raw_digits.iter().position(|&b| b != b'0') else {
            return Some(Self {
                negative: false,
                digits: Vec::new(),
                msb_exp: 0,
            });
        };
        let last_nz = raw_digits
            .iter()
            .rposition(|&b| b != b'0')
            .expect("first_nz guarantees a non-zero digit");
        let digits = raw_digits[first_nz..=last_nz].to_vec();
        let leading_shift = (raw_digits.len() - 1 - first_nz) as i128;
        let msb_exp = exponent
            .checked_sub(frac_digits)?
            .checked_add(leading_shift)?;
        Some(Self {
            negative,
            digits,
            msb_exp,
        })
    }

    /// The number in full, in scientific notation when it has a long run of
    /// zeros on either end.
    pub(crate) fn shown(&self) -> String {
        let digits: String = self.digits.iter().map(|&digit| char::from(digit)).collect();
        let sign = if self.negative { "-" } else { "" };
        let Some(exponent) = i32::try_from(self.msb_exp)
            .ok()
            .filter(|exponent| (-4..40).contains(exponent))
        else {
            let (first, rest) = digits.split_at(1);
            let point = if rest.is_empty() { "" } else { "." };
            return format!("{sign}{first}{point}{rest}e{:+03}", self.msb_exp);
        };
        if digits.is_empty() {
            return "0".to_string();
        }
        if exponent < 0 {
            let zeros = "0".repeat((-exponent - 1) as usize);
            return format!("{sign}0.{zeros}{digits}");
        }
        let whole = exponent as usize + 1;
        if digits.len() <= whole {
            return format!("{sign}{digits:0<whole$}");
        }
        let (whole, fraction) = digits.split_at(whole);
        format!("{sign}{whole}.{fraction}")
    }

    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;

        match (self.digits.is_empty(), other.digits.is_empty()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if other.negative {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, true) => {
                if self.negative {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, false) => {
                if self.negative != other.negative {
                    return if self.negative {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    };
                }
                let magnitude = self
                    .msb_exp
                    .cmp(&other.msb_exp)
                    .then_with(|| self.digits.cmp(&other.digits));
                if self.negative {
                    magnitude.reverse()
                } else {
                    magnitude
                }
            }
        }
    }

    pub(crate) fn to_f64(&self) -> Option<f64> {
        if self.digits.is_empty() || self.msb_exp < -325 {
            return Some(0.0);
        }
        if self.msb_exp > 309 {
            return None;
        }
        let digits = std::str::from_utf8(&self.digits).ok()?;
        let lsb_exp = self.msb_exp.checked_sub(self.digits.len() as i128 - 1)?;
        let sign = if self.negative { "-" } else { "" };
        let value: f64 = format!("{sign}{digits}e{lsb_exp}").parse().ok()?;
        value
            .is_finite()
            .then_some(if value == 0.0 { 0.0 } else { value })
    }

    fn cmp_magnitude(&self, other: &Self) -> std::cmp::Ordering {
        match (self.digits.is_empty(), other.digits.is_empty()) {
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            (false, false) => self
                .msb_exp
                .cmp(&other.msb_exp)
                .then_with(|| self.digits.cmp(&other.digits)),
        }
    }

    /// `self - other` rounded once to `f64`, using exact digit-by-digit
    /// alignment so differences between values past `i128` alignment survive.
    pub(crate) fn minus_f64(&self, other: &Self) -> Option<f64> {
        if self.digits.is_empty() && other.digits.is_empty() {
            return Some(0.0);
        }
        if other.digits.is_empty() {
            return self.to_f64();
        }
        if self.digits.is_empty() {
            return other.to_f64().map(|v| if v == 0.0 { 0.0 } else { -v });
        }
        let Some((result_neg, sum, hi, lo)) = self.minus_operands(other) else {
            return Some(0.0);
        };
        if hi.msb_exp < -400 {
            return Some(0.0);
        }
        if sum && hi.msb_exp > 309 {
            return None;
        }
        combine_magnitudes(result_neg, sum, hi, lo)?.to_f64()
    }

    /// `self - other` in full, for two finite `f64` decimals, which never
    /// reach the digits [`combine_magnitudes`] cuts off.
    fn minus(&self, other: &Self) -> Option<Self> {
        if other.digits.is_empty() {
            return Some(self.clone());
        }
        if self.digits.is_empty() {
            let mut negated = other.clone();
            negated.negative = !other.negative;
            return Some(negated);
        }
        match self.minus_operands(other) {
            Some((result_neg, sum, hi, lo)) => combine_magnitudes(result_neg, sum, hi, lo),
            None => Self::parse("0"),
        }
    }

    /// The sign of `self - other` for two nonzero numbers, whether their
    /// magnitudes add up, and the larger magnitude before the smaller one.
    /// `None` when the numbers are equal.
    fn minus_operands<'a>(&'a self, other: &'a Self) -> Option<(bool, bool, &'a Self, &'a Self)> {
        use std::cmp::Ordering;

        let order = self.cmp_magnitude(other);
        if self.negative != other.negative {
            let (hi, lo) = if order.is_ge() {
                (self, other)
            } else {
                (other, self)
            };
            return Some((self.negative, true, hi, lo));
        }
        match order {
            Ordering::Equal => None,
            Ordering::Greater => Some((self.negative, false, self, other)),
            Ordering::Less => Some((!self.negative, false, other, self)),
        }
    }
}

fn digit_at(num: &NormalizedDecimal, num_lsb: i128, exp: i128) -> i8 {
    if exp > num.msb_exp || exp < num_lsb {
        return 0;
    }
    let offset = (num.msb_exp - exp) as usize;
    (num.digits[offset] - b'0') as i8
}

/// The sum or difference of two magnitudes, `hi` the larger. Digits more than
/// 800 places below the first are folded into one sticky digit.
fn combine_magnitudes(
    result_neg: bool,
    sum: bool,
    hi: &NormalizedDecimal,
    lo: &NormalizedDecimal,
) -> Option<NormalizedDecimal> {
    let hi_lsb = hi.msb_exp.checked_sub(hi.digits.len() as i128 - 1)?;
    let lo_lsb = lo.msb_exp.saturating_sub(lo.digits.len() as i128 - 1);
    let span_cap = hi.digits.len().max(lo.digits.len()).max(800) as i128;
    let cutoff_exp = hi_lsb
        .min(hi.msb_exp.saturating_sub(span_cap))
        .saturating_sub(2);
    let sticky = lo_lsb < cutoff_exp;
    let bot_exp = hi_lsb.min(lo_lsb).max(cutoff_exp);
    let align_bot = if sticky {
        bot_exp.saturating_sub(1)
    } else {
        bot_exp
    };
    let top_exp = hi.msb_exp.checked_add(i128::from(sum))?;
    let len = usize::try_from(top_exp.checked_sub(align_bot)? + 1).ok()?;
    let mut buf = vec![0_u8; len];
    let mut carry = 0_i8;
    for idx in (0..len).rev() {
        let exp = top_exp - idx as i128;
        let d_hi = digit_at(hi, hi_lsb, exp);
        let d_lo = if sticky && exp == align_bot {
            1
        } else {
            digit_at(lo, lo_lsb, exp)
        };
        if sum {
            let s = d_hi + d_lo + carry;
            buf[idx] = b'0' + (s % 10) as u8;
            carry = s / 10;
        } else {
            let mut d = d_hi - d_lo - carry;
            if d < 0 {
                d += 10;
                carry = 1;
            } else {
                carry = 0;
            }
            buf[idx] = b'0' + d as u8;
        }
    }
    debug_assert_eq!(carry, 0);
    let Some(start) = buf.iter().position(|&b| b != b'0') else {
        return NormalizedDecimal::parse("0");
    };
    let end = buf
        .iter()
        .rposition(|&b| b != b'0')
        .expect("start guarantees non-zero");
    Some(NormalizedDecimal {
        negative: result_neg,
        digits: buf[start..=end].to_vec(),
        msb_exp: top_exp.checked_sub(start as i128)?,
    })
}

/// Compare a canonical exact decimal string against a finite `f64` bound
/// without rounding the exact string through `f64`.
///
/// The `f64` bound is formatted as its shortest round-tripping decimal
/// (`format!("{bound:e}")`, matching JSON serialization and
/// `ParsedNumber::exact_value`), so a decimal column holding `0.10` or `99.99`
/// passes an equal bound written as `0.1` or `99.99`, while integers past
/// `2^53` (such as `9007199254740993` vs `9007199254740992.0`) and wide
/// decimals (such as `1000000000000000.01` vs `1000000000000000.0`) compare
/// strictly at full decimal precision.
pub(crate) fn cmp_decimal_to_f64(exact_text: &str, bound: f64) -> Option<std::cmp::Ordering> {
    debug_assert!(bound.is_finite());
    let left = NormalizedDecimal::parse(exact_text)?;
    let right = NormalizedDecimal::parse(&format!("{bound:e}"))?;
    Some(left.cmp(&right))
}

/// Quality first, then dimensions in their declared order, each at most once.
fn required_metrics_in_order(requested: &[RequiredMetric]) -> Vec<RequiredMetric> {
    let mut ordered = Vec::new();
    if requested.contains(&RequiredMetric::Quality) {
        ordered.push(RequiredMetric::Quality);
    }
    for dimension in QualityDimension::all() {
        if requested.contains(&RequiredMetric::Dimension(dimension)) {
            ordered.push(RequiredMetric::Dimension(dimension));
        }
    }
    ordered
}

fn verdict_of(checks: &[Check]) -> Verdict {
    if checks.iter().any(Check::is_violation) {
        Verdict::Fail
    } else if checks.iter().any(|check| check.not_evaluated().is_some()) {
        Verdict::Inconclusive
    } else {
        Verdict::Pass
    }
}

/// Fill in a check that had no quality assessment to read, naming the reason
/// the report recorded. Without that, "you did not ask for this" and "this
/// broke" reach a gate as the same absence.
fn unavailable_quality(mut check: Check, report: &ProfileReport) -> Check {
    let quality_status = quality_status_name(&report.quality_status).to_string();
    check.message = match &report.quality_status {
        QualityAnalysisStatus::NotRequested => {
            "quality metrics were not requested for this run".to_string()
        }
        QualityAnalysisStatus::NoData => {
            "quality was requested but no sample was available to measure".to_string()
        }
        QualityAnalysisStatus::WithheldByProjection => {
            "quality was withheld: the requested dimensions measure whole rows and only \
             some columns were profiled"
                .to_string()
        }
        QualityAnalysisStatus::Failed { .. } => "the quality computation failed".to_string(),
        QualityAnalysisStatus::Unrecorded | QualityAnalysisStatus::Computed => {
            "the report carries no quality assessment".to_string()
        }
    };
    check.status = CheckStatus::NotEvaluated(NotEvaluated::QualityUnavailable { quality_status });
    check
}

fn aggregate_message(status: &CheckStatus, subject: &str) -> String {
    match status {
        CheckStatus::NotApplicable => NO_BASELINE.into(),
        CheckStatus::Passed => format!("{subject} meets the required minimum"),
        CheckStatus::Failed => format!("{subject} is below the required minimum"),
        CheckStatus::NotEvaluated(_) => format!(
            "{subject} was computed over part of the source, which bounds nothing about \
             the rest"
        ),
    }
}

fn bounded_message(status: &CheckStatus, subject: &str) -> String {
    match status {
        CheckStatus::NotApplicable => NO_BASELINE.into(),
        CheckStatus::Passed => format!(
            "{subject} was computed over a sample, and its whole-source interval meets the \
             required minimum"
        ),
        CheckStatus::Failed => format!(
            "{subject} was computed over a sample, and its whole-source interval is below the \
             required minimum"
        ),
        CheckStatus::NotEvaluated(_) => format!(
            "{subject} was computed over a sample, and the required minimum lies within its \
             whole-source interval"
        ),
    }
}

/// Top three failing scored contributions for a failed `min_quality_score`
/// (`target == None`) or `min_dimension_score` (`target == Some((dim, score))`)
/// check, ordered worst failing share first.
fn failed_contributions_summary(
    quality: &QualityAssessment,
    target: Option<(QualityDimension, f64)>,
) -> Option<String> {
    let mut failing: Vec<(QualityDimension, Option<f64>, usize, &QualityContribution)> = Vec::new();
    let scores = quality.scores();

    match target {
        Some((dimension, score)) => {
            if let Some(entries) = quality.metrics.dimension_contributions(dimension) {
                for (idx, entry) in entries.iter().enumerate() {
                    if entry.scored && entry.failing > 0 && entry.checked > 0 {
                        failing.push((dimension, Some(score), idx, entry));
                    }
                }
            }
        }
        None => {
            let mut order = 0usize;
            for dimension in quality.metrics.assessed_dimensions() {
                let dim_score = scores
                    .dimension_scores
                    .get(&dimension.to_string())
                    .copied()
                    .flatten();
                if let Some(entries) = quality.metrics.dimension_contributions(dimension) {
                    for entry in entries {
                        if entry.scored && entry.failing > 0 && entry.checked > 0 {
                            failing.push((dimension, dim_score, order, entry));
                            order += 1;
                        }
                    }
                }
            }
        }
    }

    if failing.is_empty() {
        return None;
    }

    failing.sort_by(|a, b| {
        let share_a = a.3.failing as f64 / a.3.checked as f64;
        let share_b = b.3.failing as f64 / b.3.checked as f64;
        share_b
            .total_cmp(&share_a)
            .then_with(|| b.3.failing.cmp(&a.3.failing))
            .then_with(|| a.2.cmp(&b.2))
    });
    failing.truncate(3);

    match target {
        Some((dimension, score)) => {
            let items: Vec<String> = failing
                .iter()
                .map(|(_, _, _, entry)| format_contribution_detail(entry))
                .collect();
            Some(format!(
                "{dimension} {:.1}: {}",
                rounded_2(score),
                items.join("; ")
            ))
        }
        None => {
            let items: Vec<String> = failing
                .iter()
                .map(|(dimension, dim_score, _, entry)| {
                    let detail = format_contribution_detail(entry);
                    match dim_score {
                        Some(score) => format!("{dimension} {:.1}: {detail}", rounded_2(*score)),
                        None => format!("{dimension}: {detail}"),
                    }
                })
                .collect();
            Some(items.join("; "))
        }
    }
}

fn format_contribution_detail(entry: &QualityContribution) -> String {
    let failing = entry.failing;
    let checked = entry.checked;
    let rule = &entry.rule;

    let body = match entry.component.as_str() {
        "null_cells" => format!("{failing} of {checked} null cells"),
        "incomplete_rows" => format!("{failing} of {checked} incomplete rows"),
        "type_mismatch" => format!("{failing} of {checked} values outside column type"),
        "mixed_date_formats" => match rule.get("dominant_slash_order") {
            Some(ContributionRuleValue::Text(order)) => {
                let label = match order.as_str() {
                    "day_first" => "day-first",
                    "month_first" => "month-first",
                    other => other,
                };
                format!(
                    "{failing} of {checked} dates in a minority format (majority {label} order)"
                )
            }
            _ => format!("{failing} of {checked} dates in a minority format"),
        },
        "mixed_decimal_separators" => {
            format!("{failing} of {checked} values with mixed decimal separators")
        }
        "encoding_artifacts" => format!("{failing} of {checked} values with encoding artifacts"),
        "duplicate_rows" => format!("{failing} of {checked} duplicate rows"),
        "key_duplicates" => format!("{failing} of {checked} repeated key values"),
        "outliers" => format!("{failing} of {checked} outliers"),
        "range_rule" => {
            let label = match (rule.get("rule"), rule.get("rules")) {
                (Some(ContributionRuleValue::Text(name)), _) => Some(name.clone()),
                (_, Some(ContributionRuleValue::TextList(names))) if !names.is_empty() => {
                    Some(names.join(", "))
                }
                _ => None,
            };
            match label {
                Some(name) => format!("{failing} of {checked} values outside {name} range"),
                None => format!("{failing} of {checked} range violations"),
            }
        }
        "sign_rule" => format!("{failing} of {checked} negative values"),
        "stale_dates" => match rule.get("max_data_age_years") {
            Some(ContributionRuleValue::Int(years)) => {
                let unit = if *years == 1 { "year" } else { "years" };
                format!("{failing} of {checked} dates older than {years} {unit}")
            }
            Some(ContributionRuleValue::Float(years)) => {
                let label = if years.fract() == 0.0 {
                    format!("{years:.0}")
                } else {
                    format!("{years}")
                };
                let unit = if (*years - 1.0).abs() < f64::EPSILON {
                    "year"
                } else {
                    "years"
                };
                format!("{failing} of {checked} dates older than {label} {unit}")
            }
            _ => format!("{failing} of {checked} stale dates"),
        },
        "future_dates" => match rule.get("reference_date") {
            Some(ContributionRuleValue::Text(date)) => {
                format!("{failing} of {checked} dates after {date}")
            }
            _ => format!("{failing} of {checked} future dates"),
        },
        "invalid_dates" => format!("{failing} of {checked} unparseable dates"),
        "ordering" => match (rule.get("start"), rule.get("end")) {
            (Some(ContributionRuleValue::Text(start)), Some(ContributionRuleValue::Text(end))) => {
                format!("{start} -> {end}, {failing} of {checked} pairs out of order")
            }
            _ => format!("{failing} of {checked} pairs out of order"),
        },
        "pattern_mismatch" => match rule.get("pattern") {
            Some(ContributionRuleValue::Text(pattern)) => {
                format!("{failing} of {checked} values not matching {pattern}")
            }
            _ => format!("{failing} of {checked} pattern mismatches"),
        },
        "decimal_scale" => match rule.get("dominant_scale") {
            Some(ContributionRuleValue::Int(scale)) => {
                format!("{failing} of {checked} values off dominant scale ({scale} decimals)")
            }
            _ => format!("{failing} of {checked} values off dominant scale"),
        },
        other => format!("{failing} of {checked} failing {other}"),
    };

    match &entry.column {
        Some(column) => format!("{column}, {body}"),
        None => body,
    }
}

/// How a full-source score drop rule reads the change between two scores.
enum ChangeReading {
    /// Decided on the two point scores.
    Points,
    /// Decided on the interval the two sides' recorded intervals allow.
    Bounded(BoundedChange),
    /// A side's evidence settles nothing about its whole source.
    Blocked(EvidenceGap),
}

/// A score change as an interval, and the side intervals it came from (`None`
/// for a side whose score is a point).
struct BoundedChange {
    lower: f64,
    upper: f64,
    a: Option<CheckBounds>,
    b: Option<CheckBounds>,
}

/// The interval a check decides on, from the report's bounds.
fn check_bounds(bounds: &ScoreBounds, interval: Option<ScoreInterval>) -> Option<CheckBounds> {
    interval.map(|interval| CheckBounds {
        lower: interval.lower,
        upper: interval.upper,
        confidence_level: bounds.confidence_level,
    })
}

/// The `state` tag the report serializes for its quality status.
pub(crate) fn quality_status_name(status: &QualityAnalysisStatus) -> &'static str {
    match status {
        QualityAnalysisStatus::Computed => "computed",
        QualityAnalysisStatus::NotRequested => "not_requested",
        QualityAnalysisStatus::NoData => "no_data",
        QualityAnalysisStatus::WithheldByProjection => "withheld_by_projection",
        QualityAnalysisStatus::Failed { .. } => "failed",
        QualityAnalysisStatus::Unrecorded => "unrecorded",
    }
}

/// Share of a column's values that are null, or `None` when no value was read.
/// Mirrors the Python binding's `ColumnProfile.null_percentage`.
fn null_percentage(profile: &ColumnProfile) -> Option<f64> {
    (profile.total_count > 0)
        .then(|| profile.null_count as f64 / profile.total_count as f64 * PERCENTAGE_MAX)
}

/// What a column's date statistics say about its newest date.
pub(crate) enum NewestDate {
    /// The newest date, from `max_datetime`, and the order the column's
    /// slash dates were read in.
    Date {
        date: chrono::NaiveDate,
        order: Option<SlashDateOrder>,
    },
    /// None was recorded: the column is not typed as a date, no value parsed
    /// as one, or statistics were not computed.
    Absent,
    /// `max_datetime` holds text that is not a `YYYY-MM-DD` date, which the
    /// profiler never writes, so the document was written or edited
    /// elsewhere. Named apart from [`NewestDate::Absent`] so the check says
    /// which happened instead of guessing a date.
    Malformed,
}

pub(crate) fn newest_date(profile: &ColumnProfile) -> NewestDate {
    match &profile.stats {
        ColumnStats::DateTime(stats) if !stats.max_datetime.is_empty() => {
            match chrono::NaiveDate::parse_from_str(&stats.max_datetime, "%Y-%m-%d") {
                Ok(date) => NewestDate::Date {
                    date,
                    order: stats.slash_date_order,
                },
                Err(_) => NewestDate::Malformed,
            }
        }
        _ => NewestDate::Absent,
    }
}

const SLASH_READINGS_CONFLICT: &str = "the slash dates of this column are read month first in one \
    report and day first by default in the other, so its values cannot be compared. Write them as \
    ISO dates.";

const UNSETTLED_SLASH_ORDER: &str =
    "the slash-date order is not settled by the rows read. Read every row to decide this check.";

fn column_slash_order_can_change(profile: &ColumnProfile) -> bool {
    matches!(&profile.stats, ColumnStats::DateTime(stats)
        if stats.slash_date_order.and_then(SlashDateOrder::alternate_reading).is_some())
}

fn date_finding_survives_slash_order(report: &ProfileReport, code: FindingCode) -> bool {
    let Some(timeliness) = report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.timeliness.as_ref())
    else {
        return false;
    };
    let (survives, component) = match code {
        FindingCode::FutureDates => (timeliness.future_dates_survive_slash_order, "future_dates"),
        FindingCode::TemporalOrderViolations => (
            timeliness.temporal_violations_survive_slash_order,
            "ordering",
        ),
        _ => unreachable!("only date witnesses depend on slash-date order"),
    };
    survives.unwrap_or_else(|| {
        // Older reports give the selected reading only. A positive contribution
        // can still establish a witness when its columns have a settled order.
        let changeable = |name| {
            report
                .column_profiles
                .iter()
                .any(|profile| profile.name == name && column_slash_order_can_change(profile))
        };
        match &timeliness.contributions {
            None => !report
                .column_profiles
                .iter()
                .any(column_slash_order_can_change),
            Some(contributions) => contributions.iter().any(|entry| {
                entry.component == component
                    && entry.failing > 0
                    && !entry.column.as_deref().is_some_and(changeable)
                    && !["start", "end"].iter().any(|role| {
                        matches!(entry.rule.get(*role), Some(ContributionRuleValue::Text(name))
                            if changeable(name.as_str()))
                    })
            }),
        }
    })
}

// Compare slash orders within a single year width and time precision.
// An undecided baseline admits either forced order alone, never both.
fn compare_date_formats(
    mut check: Check,
    old: &BTreeMap<String, usize>,
    new: &BTreeMap<String, usize>,
    baseline: Evidence,
) -> Check {
    let mut unexpected = Vec::new();
    let mut undecided = false;
    // A pass that rests on the baseline never proving an order needs all its rows.
    let mut rests_on_baseline = false;
    for (name, &count) in new {
        let known = if let Some((prefix, suffix)) = name.split_once('/')
            && matches!(prefix, "MM" | "DD" | "NN")
            && let Some((_, suffix)) = suffix.split_once('/')
        {
            let month = format!("MM/DD/{suffix}");
            let day = format!("DD/MM/{suffix}");
            let neutral = format!("NN/NN/{suffix}");
            let forced = |formats: &BTreeMap<String, usize>| {
                formats.contains_key(&month) || formats.contains_key(&day)
            };
            let comparable = forced(old) && forced(new);
            undecided |= !comparable;
            let either_order = !forced(old)
                && old.contains_key(&neutral)
                && !(new.contains_key(&month) && new.contains_key(&day));
            rests_on_baseline |= prefix != "NN" && either_order;
            old.contains_key(name) || (prefix == "NN" && forced(old)) || either_order
        } else {
            old.contains_key(name)
        };
        if !known {
            unexpected.push(dataprof_core::ValueCountItem::new(name, count));
        }
    }
    let rows = unexpected.iter().map(|item| item.count).sum::<usize>();
    check.observed = Some(MetricValue::Count(rows));
    if check.scope == PolicyScope::FullSource
        && let Some(gap) = if rows > 0 {
            baseline.gap()
        } else {
            check
                .evidence
                .gap()
                .or_else(|| rests_on_baseline.then(|| baseline.gap()).flatten())
        }
    {
        check.status = CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
        check.message = if rows > 0 {
            "unread baseline rows may hold the observed formats"
        } else if check.evidence.gap().is_some() {
            "unread rows may hold a new date format"
        } else {
            "unread baseline rows may prove another day and month order"
        }
        .into();
    } else if rows > 0 {
        unexpected.sort_by(|a, b| b.count.cmp(&a.count).then(a.value.cmp(&b.value)));
        check.status = CheckStatus::Failed;
        let names = unexpected
            .iter()
            .map(|item| item.value.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let previous = old.keys().cloned().collect::<Vec<_>>().join(", ");
        check.message = format!(
            "{rows} of {} dates use new formats ({names}). Baseline formats were {previous}",
            new.values().sum::<usize>()
        );
        check.unexpected_values = Some(UnexpectedValuesEvidence {
            distinct_unexpected: Some(unexpected.len()),
            unexpected_rows: Some(rows),
            samples: unexpected.into_iter().take(5).collect(),
            allowed_count: old.len(),
            limit: None,
        });
    } else {
        check.message = if undecided {
            "no new date format was observed. Slash order could not be compared"
        } else {
            "all observed date formats were in the baseline"
        }
        .into();
    }
    check
}

fn date_regression_expectation() -> Expectation {
    Expectation::ChangeAtLeast {
        value: MetricValue::Days(0),
    }
}

fn date_lag_increase_expectation(max_days: u32) -> Expectation {
    Expectation::ChangeAtMost {
        value: MetricValue::Days(i64::from(max_days)),
    }
}

pub(crate) fn date_order_settled(order: Option<SlashDateOrder>) -> bool {
    order.and_then(SlashDateOrder::alternate_reading).is_none()
}

fn date_type_settled(
    scan: Evidence,
    semantics: Option<&MetricSemantics>,
    column: &ColumnSide,
) -> bool {
    if column
        .native_type
        .as_ref()
        .is_some_and(NativeType::declares_date)
    {
        return true;
    }
    if scan_left_rows_out(scan) {
        return false;
    }
    if semantics.and_then(|s| s.value_facts) == Some(ValueFacts::ScanTallies) {
        return true;
    }
    match (column.counts, column.forms) {
        (Some((total, nulls)), Some(forms)) => {
            forms.classified_count() >= total.saturating_sub(nulls)
        }
        _ => false,
    }
}

/// Whether the scan left rows of the source unread, so a type inferred from
/// the rows read may not be the whole source's (#1333). Records skipped
/// because they could not be turned into rows are skipped on every scan of
/// that source, so they leave no row of it unread, and a coverage the
/// report does not record is not taken for a complete one.
fn scan_left_rows_out(scan: Evidence) -> bool {
    matches!(
        scan.gap(),
        Some(EvidenceGap::Truncated | EvidenceGap::Sampled | EvidenceGap::CoverageUnrecorded)
    )
}

/// Whether a column's date statistics saw every non-null value read.
///
/// A report that records `date_statistics: every_value` computed them over
/// every value read (#1297). One that records nothing computed them from the
/// values the profiler retained, and [`retained_sample_left_values_out`] says
/// whether that sample may have left some out. A report without the
/// classification, or the record that replaces it, does not record which
/// happened.
pub(crate) fn date_statistics_evidence(
    report: &ProfileReport,
    profile: &ColumnProfile,
) -> Evidence {
    date_statistics_evidence_from(
        report.metric_semantics.as_ref(),
        Some((profile.total_count, profile.null_count)),
        profile.type_homogeneity,
    )
}

pub(crate) fn date_statistics_evidence_from(
    semantics: Option<&MetricSemantics>,
    counts: Option<(usize, usize)>,
    forms: Option<dataprof_core::TypeHomogeneity>,
) -> Evidence {
    let every_value = semantics.and_then(|semantics| semantics.date_statistics)
        == Some(DateStatistics::EveryValue);
    if every_value {
        return Evidence::Complete;
    }
    let Some((total, nulls)) = counts else {
        return Evidence::Incomplete {
            reason: EvidenceGap::CoverageUnrecorded,
        };
    };
    let non_null = total.saturating_sub(nulls);
    let value_facts = semantics.and_then(|semantics| semantics.value_facts);
    let classified = forms.map(|forms| forms.classified_count());
    match retained_sample_left_values_out(value_facts, non_null, classified) {
        Some(false) => Evidence::Complete,
        Some(true) => Evidence::Incomplete {
            reason: EvidenceGap::QualitySampled,
        },
        None => Evidence::Incomplete {
            reason: EvidenceGap::CoverageUnrecorded,
        },
    }
}

/// How much of the source the scan itself covered.
///
/// Truncation is named ahead of sampling and sampling ahead of skipped
/// records, so the gap reported is the largest one.
pub(crate) fn scan_evidence(execution: &ExecutionMetadata) -> Evidence {
    scan_coverage(
        !execution.source_exhausted || execution.truncation_reason.is_some(),
        execution.sampling_applied,
        execution.error_count > 0,
    )
}

/// [`scan_evidence`] over the three recorded facts it reads, for a report
/// delta reading them from a flat summary.
pub(crate) fn scan_coverage(truncated: bool, sampled: bool, records_skipped: bool) -> Evidence {
    let reason = if truncated {
        Some(EvidenceGap::Truncated)
    } else if sampled {
        Some(EvidenceGap::Sampled)
    } else if records_skipped {
        Some(EvidenceGap::RecordsSkipped)
    } else {
        None
    };
    match reason {
        Some(reason) => Evidence::Incomplete { reason },
        None => Evidence::Complete,
    }
}

/// Which part of the assessment a check reads, and so whose provenance
/// decides whether its number covers every scanned row.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Provenance {
    /// The aggregate over every dimension.
    Overall,
    /// One dimension, through whichever components it is built from.
    Dimension(QualityDimension),
    /// One named component, as recorded in the assessment's confidence.
    Component(&'static str),
}

/// The component labels a dimension is built from.
///
/// Uniqueness is the one dimension with two, and they can differ in
/// provenance: a full-stream row tracker counts duplicates over every row
/// while the key scan reads the retained sample.
pub(crate) fn dimension_components(dimension: QualityDimension) -> &'static [&'static str] {
    match dimension {
        QualityDimension::Completeness => &["completeness"],
        QualityDimension::Consistency => &["consistency"],
        QualityDimension::Uniqueness => &["key_uniqueness", "duplicate_rows"],
        QualityDimension::Accuracy => &["accuracy"],
        QualityDimension::Timeliness => &["timeliness"],
        QualityDimension::Validity => &["validity"],
        QualityDimension::Precision => &["precision"],
    }
}

/// Whether `label` names a component of a dimension this build knows.
fn is_known(label: &str) -> bool {
    QualityDimension::all()
        .into_iter()
        .flat_map(dimension_components)
        .any(|component| *component == label)
}

/// Whether the number a check reads came from every scanned row or from a
/// retained sample of them.
///
/// Resolved per component, so a check about one dimension is not downgraded by
/// another dimension's sampling.
fn quality_evidence(quality: Option<&QualityAssessment>, provenance: Provenance) -> Evidence {
    let Some(quality) = quality else {
        // No assessment to read; the check that called this reports the
        // absence itself, and there is no number for evidence to describe.
        return Evidence::Complete;
    };
    sampled_component_evidence(
        quality.score_sampled_dimensions().as_deref(),
        &quality.unlisted_components(),
        &quality.metrics.assessed_dimensions(),
        overall_left_open(
            quality.recorded_score_bounds(),
            |dimension| quality.metrics.dimension_score(dimension).is_none(),
            Some(&quality.metrics.score_weights),
        ),
        provenance,
    )
}

/// Whether a dimension the sample left open (`ScoreBounds::open_dimensions`)
/// can still enter the overall score: it is unassessed and carries a
/// positive weight under the current `weights` (#1304). A scan of every
/// value may assess it, and its weight would move the score, so the overall
/// score is not settled by the sample. Unknown weights count as positive.
/// The assessed dimensions alone cannot show this, since the open one is not
/// among them.
pub(crate) fn overall_left_open(
    bounds: Option<&ScoreBounds>,
    unassessed: impl Fn(QualityDimension) -> bool,
    weights: Option<&dataprof_core::QualityScoreWeights>,
) -> bool {
    bounds.is_some_and(|bounds| {
        bounds
            .open_dimensions
            .iter()
            .filter_map(|name| name.parse::<QualityDimension>().ok())
            .any(|dimension| {
                unassessed(dimension)
                    && weights.is_none_or(|weights| weights.weight(dimension) > 0.0)
            })
    })
}

/// [`quality_evidence`] over the recorded facts it reads: the sampled
/// component labels (`None` when the report did not record them), the
/// components computed with signal that neither list names
/// ([`QualityAssessment::unlisted_components`]), the dimensions the
/// overall score weighs, and whether the recorded bounds leave the overall
/// score open ([`overall_left_open`]). A report delta reads the same facts
/// from a flat summary, which has no [`QualityAssessment`] behind it, and
/// findings read one component through it, so the gate, the delta and
/// findings resolve coverage by one rule.
pub(crate) fn sampled_component_evidence(
    sampled: Option<&[String]>,
    unlisted: &[String],
    assessed: &[QualityDimension],
    overall_open: bool,
    provenance: Provenance,
) -> Evidence {
    let Some(sampled) = sampled else {
        return Evidence::Incomplete {
            reason: EvidenceGap::CoverageUnrecorded,
        };
    };
    // A sampled label this build does not know belongs to a dimension a
    // later release added. Its weight is in the stored overall score, and
    // its dimension was dropped when the report was read, so nothing here
    // rules out that it reaches the score: the score is not certified.
    if matches!(provenance, Provenance::Overall) && !sampled.iter().all(|label| is_known(label)) {
        return Evidence::Incomplete {
            reason: EvidenceGap::CoverageUnrecorded,
        };
    }
    // The components the number reads. The overall score is a weighted
    // average over the *assessed* dimensions, so a sampled dimension the
    // weights exclude does not reach it. Reporting the aggregate as sampled
    // because of one would withhold a verdict the number does not depend on.
    let reads: Vec<&str> = match provenance {
        Provenance::Overall => assessed
            .iter()
            .copied()
            .flat_map(dimension_components)
            .copied()
            .collect(),
        Provenance::Dimension(dimension) => dimension_components(dimension).to_vec(),
        Provenance::Component(component) => vec![component],
    };
    let any_in = |labels: &[String]| {
        reads
            .iter()
            .any(|component| labels.iter().any(|label| label == component))
    };
    // A component with signal that neither list names has no recorded
    // coverage, and unknown coverage is a larger gap than a sample.
    if any_in(unlisted) {
        return Evidence::Incomplete {
            reason: EvidenceGap::CoverageUnrecorded,
        };
    }
    // The overall score may weigh a dimension the sample left unassessed.
    if any_in(sampled) || (matches!(provenance, Provenance::Overall) && overall_open) {
        Evidence::Incomplete {
            reason: EvidenceGap::QualitySampled,
        }
    } else {
        Evidence::Complete
    }
}

/// Every public type in this module is `#[non_exhaustive]` (#894), and so is
/// every enum variant with named fields, so the gate can gain variants,
/// struct fields and variant fields (#749) without breaking callers. Tuple
/// variants such as `CheckStatus::NotEvaluated(_)` are not marked: growing
/// one changes its positional shape, which is a redesign, not an extension.
///
/// The attribute only binds outside this crate, which is where doctests
/// compile. Each block below builds one struct with update syntax from a
/// supplied value. That is rejected only for a non-exhaustive struct from
/// another crate, so a field added later cannot make a block fail for a
/// different reason. The enums and their variants are checked by
/// `tests::every_public_type_is_non_exhaustive`, because no `match` or
/// pattern stays independent of the variants and fields they gain.
///
/// Stable rustdoc does not check the error code of a `compile_fail` block, so
/// any error would pass one. `tests/public_api_facade.rs` names the fields
/// used here in code that must compile, so a renamed field fails there instead
/// of passing here for the wrong reason.
///
/// ```compile_fail
/// use dataprof_runtime::CheckBounds;
/// fn f(base: CheckBounds) -> CheckBounds {
///     CheckBounds { lower: 0.0, ..base }
/// }
/// ```
///
/// ```compile_fail
/// use dataprof_runtime::Check;
/// fn f(base: Check) -> Check {
///     Check { message: String::new(), ..base }
/// }
/// ```
///
/// ```compile_fail
/// use dataprof_runtime::GateResult;
/// fn f(base: GateResult) -> GateResult {
///     GateResult { checks: Vec::new(), ..base }
/// }
/// ```
#[cfg(doctest)]
struct NonExhaustiveGuards;

/// A recorded `invalid_count` above the column's non-null values (#1514).
const INCONSISTENT_INVALID_COUNT: &str = "this column's recorded invalid-value count is larger \
     than its non-null values, so the report is inconsistent";

/// What keeps a column of mostly numbers text: its source declares text, and
/// some values are not numbers (#1551). Empty for any other column.
fn declared_text_note(profile: &ColumnProfile) -> String {
    let declared = profile
        .native_type
        .as_ref()
        .is_some_and(NativeType::declares_text);
    let Some(forms) = profile
        .type_homogeneity
        .filter(|_| declared && profile.data_type == DataType::String)
    else {
        return String::new();
    };
    let counted = forms.classified_count();
    let others = counted.saturating_sub(forms.numeric);
    // Other text columns are not candidates for a numeric type.
    if others == 0 || others.saturating_mul(5) >= counted {
        return String::new();
    }
    let verb = if others == 1 { "is" } else { "are" };
    format!(
        "; its source declares text, and {others} of its {counted} non-null values {verb} not \
         numeric"
    )
}

/// Why a column has no `invalid_count` to bound (#1514).
fn no_invalid_count_message(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Integer | DataType::Float | DataType::Date => {
            "no invalid-value count was recorded for this column"
        }
        DataType::Boolean => "this column is typed as boolean, so it has no invalid-value count",
        DataType::Nested => "this column is nested, so it has no invalid-value count",
        DataType::String | DataType::Identifier => {
            "this column is not typed as numeric or date, so it has no invalid-value count"
        }
    }
}

mod groups;
pub(crate) mod unchanged_content;
use unchanged_content::unchanged_days_expectation;

#[cfg(test)]
mod tests;
