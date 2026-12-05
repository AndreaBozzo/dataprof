//! Report assembly, quality gates, comparisons, and streaming accumulators.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof), which
//! re-exports [`ProfileReport`], [`QualityPolicy`], and [`ReportDelta`]
//! without a feature flag. Its `async-streaming` feature re-exports this
//! crate's async source types. [`ReportAssembler`] is a lower-level builder
//! for callers who already hold column profiles and execution metadata.
//! See [#720](https://github.com/AndreaBozzo/dataprof/issues/720) for the
//! facade tiers.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

#[cfg(feature = "async-streaming")]
mod async_source;

pub mod findings;
pub mod memory_config;
pub mod profile_builder;
pub mod profile_report;
pub mod quality_gate;
pub mod report_assembler;
pub mod report_delta;
pub mod streaming_stats;

#[cfg(feature = "async-streaming")]
pub use async_source::ReqwestSource;
#[cfg(feature = "async-streaming")]
pub use async_source::{AsyncDataSource, AsyncSourceInfo, BytesSource};
pub use dataprof_metrics::stats::composite_keys::{
    CompositeKeySummary, CompositeKeyTracker, UniqueKeySettings,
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
pub use memory_config::MemoryConfig;
pub use profile_builder::{
    ColumnProfileInput, ExactNumericAggregates, TextLengths, build_column_profile,
    infer_data_type_streaming, mark_container_columns, nested_column_profile, profile_from_stats,
    profile_from_stats_with_hints, profiles_from_streaming, profiles_from_streaming_with_hints,
    quality_check_samples,
};
#[doc(hidden)]
pub use profile_report::profile_report_schema_document;
#[doc(hidden)]
pub use profile_report::record_build_identity;
pub use profile_report::{
    AnalysisSettings, ColumnFingerprintAlgorithm, ColumnSelection, HttpSourceIdentity,
    MetricSemantics, PatternLocale, ProfileReport, QualityAnalysisStatus, REPORT_SCHEMA_VERSION,
    ReportGenerator, SourceIdentity, StructParentNulls, TemporalPair,
};
#[doc(hidden)]
pub use quality_gate::gate_result_schema_document;
pub use quality_gate::{
    BaselineComparison, BaselineReading, Check, CheckBounds, CheckCode, CheckStatus, Diagnostic,
    DiagnosticCode, Evidence, EvidenceGap, Expectation, GATE_RESULT_SCHEMA_VERSION, GateResult,
    KeyRepeats, MetricValue, NotEvaluated, PolicyError, PolicyScope, QualityPolicy, RequiredMetric,
    SettingDifference, TimelinessClockRule, UniqueKeyEvidence, Verdict,
};
pub use report_assembler::ReportAssembler;
pub use report_delta::{
    ColumnChange, ColumnStatistic, ConfigurationComparison, DimensionChange, RecordedHints,
    ReportDelta, ReportPair, ReportReference, ReportSide, SchemaChange, ScoreChange,
    SemanticsComparison, SettingComparison, Sides, StatisticChange, StatisticValue,
};
pub use streaming_stats::{
    COLUMN_SAMPLE_CAPACITY, RowCompletenessTracker, RowSignature, RowUniquenessTracker,
    StreamReservoirSampler, StreamingColumnCollection, StreamingStatistics, TextLengthStats,
};

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
