//! Report assembly, quality gates, comparisons, and streaming accumulators.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof), which
//! re-exports [`ProfileReport`], [`QualityPolicy`], and [`ReportDelta`]
//! without a feature flag. [`ReportAssembler`] is a lower-level builder
//! for callers who already hold column profiles and execution metadata.
//! See [#720](https://github.com/AndreaBozzo/dataprof/issues/720) for the
//! facade tiers.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

pub mod findings;
#[doc(hidden)]
pub mod flat_summary;
pub mod policy_document;
pub mod profile_builder;
pub mod profile_report;
pub mod quality_gate;
pub mod report_assembler;
pub mod report_delta;
#[doc(hidden)]
pub mod scan;
pub mod streaming_stats;

pub use dataprof_metrics::stats::composite_keys::{
    CompositeKeySummary, CompositeKeyTracker, KeySamplesWithheld, UniqueKeySettings,
};
pub use dataprof_metrics::{
    DualDate, LexicalTally, PairOrderCounts, TemporalPairTracker, TimelinessClockMode,
    TimelinessTallies, TimelinessWindow, parse_dual_date,
};
pub use findings::{
    DEFAULT_MIXED_TYPES_PERCENTAGE, DEFAULT_NULL_HEAVY_PERCENTAGE, EvidenceValue, Finding,
    FindingCode, FindingPolicy, FindingPolicyError, FindingsInput, FindingsResult,
    NotEvaluatedReason, Severity, UnevaluatedRule,
};
pub use policy_document::{PolicyDocument, PolicyDocumentError};
pub use profile_builder::{
    ColumnProfileInput, ExactNumericAggregates, TextLengths, build_column_profile,
    infer_data_type_streaming, mark_container_columns, nested_column_profile,
    profile_from_stats_with_hints, profiles_from_streaming_with_hints, quality_check_samples,
};
#[doc(hidden)]
pub use profile_report::profile_report_schema_document;
#[doc(hidden)]
pub use profile_report::record_build_identity;
pub use profile_report::{
    AnalysisSettings, ColumnFingerprintAlgorithm, ColumnSelection, ContentSeen, HttpSourceIdentity,
    MetricSemantics, PatternLocale, ProfileReport, QualityAnalysisStatus, REPORT_SCHEMA_VERSION,
    ReportGenerator, RowFingerprintAlgorithm, SourceIdentity, StructParentNulls, TemporalPair,
};
#[doc(hidden)]
pub use quality_gate::gate_result_schema_document;
pub use quality_gate::{
    BaselineComparison, BaselineReading, Check, CheckBounds, CheckCode, CheckStatus, Diagnostic,
    DiagnosticCode, Evidence, EvidenceGap, Expectation, GATE_RESULT_SCHEMA_VERSION, GateResult,
    GroupPolicy, KeyRepeats, MetricValue, NotEvaluated, PolicyError, PolicyScope, QualityPolicy,
    RequiredMetric, SettingDifference, TimelinessClockRule, UnexpectedValuesEvidence,
    UniqueKeyEvidence, Verdict,
};
pub use report_assembler::ReportAssembler;
pub use report_delta::{
    ColumnChange, ColumnStatistic, ConfigurationComparison, DimensionChange, GroupChange,
    GroupsDelta, RecordedHints, ReportDelta, ReportPair, ReportReference, ReportSide, SchemaChange,
    ScoreChange, SemanticsComparison, SettingComparison, Sides, StatisticChange, StatisticValue,
};
pub use streaming_stats::{
    COLUMN_SAMPLE_CAPACITY, RowCompletenessTracker, RowSignature, RowUniquenessTracker,
    StreamReservoirSampler, StreamingColumnCollection, StreamingStatistics, TextLengthStats,
};

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
