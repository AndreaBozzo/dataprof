//! Column statistics, pattern detection, and quality metrics.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof).
//! It re-exports [`analyze_column`], [`MetricsCalculator`],
//! [`QualityAssessment`], and [`QualityMetrics`] without a feature flag.
//! The `arrow` feature here enables Arrow-specific metric helpers and is
//! enabled transitively by the facade's `arrow` feature.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

pub mod acceleration;
pub mod analysis;
pub mod core;
pub mod quality;
pub mod serde_helpers;
pub mod stats;
pub mod types;

pub use analysis::{
    BifurcatedResult, CellObservation, ClassifiedCell, ColumnCounters, ColumnPlan,
    ColumnProfileInput, ColumnProfileView, ColumnRetention, ColumnState, ColumnStateMergeError,
    ExactNumericAggregates, FinishedColumn, LexicalTally, MetricsCalculator, MetricsMode,
    MetricsRequest, NumericToken, PairOrderCounts, PatternMetadata, TemporalPairTracker,
    TextLengths, TimelinessTallies, analyze_column, analyze_column_fast,
    analyze_column_with_analysis_options, analyze_declared_column, build_column_profile,
    classify_lexical_forms, compute_value_hint_bindings, compute_value_hint_bindings_from_tallies,
    detect_patterns, infer_type, is_accuracy_ruled_column, is_null_like_token, lexical_class,
    list_patterns, mark_container_columns, nested_column_profile, value_matches_hint,
};
#[doc(hidden)]
pub use analysis::{analyze_declared_ingested_column, sensitive_pattern_name};
pub use quality::{
    AccuracyMetrics, ColumnWithoutValueChecks, CompletenessMetrics, ConsistencyMetrics,
    ContributionCoverage, ContributionRuleValue, MetricConfidence, PrecisionMetrics,
    QualityAssessment, QualityContribution, QualityMetrics, QualityScores, RowCompletenessSummary,
    RowDuplicateSummary, ScoreBounds, ScoreInterval, TimelinessClock, TimelinessClockMode,
    TimelinessClockTimezone, TimelinessMetrics, UniquenessMetrics, ValidityMetrics,
    ValueChecksSkipReason, columns_without_value_checks,
};
pub use stats::{
    COLUMN_SAMPLE_CAPACITY, CardinalityEstimator, DateReading, DateTimeAccumulator, DualDate,
    EXACT_CARDINALITY_THRESHOLD, ExactDecimal, GroupTracker, HyperLogLog, NumericAccumulator,
    ParsedNumber, StreamReservoirSampler, TextLengthStats, TimelinessWindow,
    ValueCountsAccumulator, calculate_datetime_stats, calculate_numeric_stats,
    calculate_text_stats, compare_group_keys, parse_date_value, parse_dual_date,
    spill_largest_exact_sets,
};

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
