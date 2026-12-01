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
    AnalysisSettings, ColumnFingerprintAlgorithm, ColumnSelection, MetricSemantics, PatternLocale,
    ProfileReport, QualityAnalysisStatus, REPORT_SCHEMA_VERSION, ReportGenerator, SourceIdentity,
    TemporalPair,
};
pub use quality_gate::{
    BaselineComparison, BaselineReading, Check, CheckBounds, CheckCode, CheckStatus, Diagnostic,
    DiagnosticCode, Evidence, EvidenceGap, Expectation, GateResult, KeyRepeats, MetricValue,
    NotEvaluated, PolicyError, PolicyScope, QualityPolicy, RequiredMetric, SettingDifference,
    TimelinessClockRule, UniqueKeyEvidence, Verdict,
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
