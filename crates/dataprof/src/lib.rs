#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]
#![doc = include_str!("../GUIDE.md")]
#![cfg_attr(feature = "parquet", doc = "[Parquet bytes]: analyze_parquet_bytes")]
#![cfg_attr(
    not(feature = "parquet"),
    doc = "[Parquet bytes]: https://docs.rs/dataprof/latest/dataprof/fn.analyze_parquet_bytes.html"
)]

mod profiler;

#[cfg(feature = "arrow")]
#[doc(hidden)]
pub use profiler::{BatchInput, BatchMarkers, BatchSource, BatchStage, SourceBatch};
pub use profiler::{Profiler, ProfilerConfig, quick_quality_check, quick_quality_check_source};

/// The Arrow crates [`Profiler::analyze_batches`] takes batches from. Use this
/// re-export, or depend on the same major version.
#[cfg(feature = "arrow")]
pub use arrow;
/// The date type [`Profiler::reference_date`] takes, re-exported so a caller
/// needs no `chrono` dependency of its own.
pub use chrono::NaiveDate;
pub use dataprof_core::{
    AccuracyComparison, AccuracyScoring, AnalysisOptions, BooleanStats, ColumnProfile, ColumnStats,
    ColumnValueBounds, ColumnValueCounts, CompletenessScoring, CsvSourceMetadata,
    DATE_GAP_YEAR_LIMIT, DEFAULT_GROUP_LIMIT, DEFAULT_VALUE_COUNTS_LIMIT, DataFrameLibrary,
    DataProfilerError, DataSource, DataType, DateForms, DateGap, DateStatistics, DateTimeStats,
    DecimalSeparatorValues, DeclaredTextTyping, DelimiterDetection, DistinctRatioUnits,
    ExactNumericStats, ExecutionMetadata, FileFormat, FrequencyItem, GROUP_EXACT_DISTINCT_LIMIT,
    GroupBySettings, GroupProfile, IsoQualityConfig, JsonNumberReading, KeyColumnSource,
    KeyUniquenessUnits, LexicalClass, Locale, MAX_GROUP_LIMIT, MAX_VALUE_COUNTS_LIMIT, MetricPack,
    NULL_MARKERS, NativeType, NestedRecordArray, NestedRecords, NullTokenDefinition, NullTokenRule,
    NullTokenSet, NullTokensComparison, NullValues, NumericDateForm, NumericNullRule, NumericStats,
    OutlierSpread, OutlierUnits, ParquetMetadata, Pattern, PatternCategory, PatternMatchCount,
    PrecisionScoring, ProfileGroups, ProgressEvent, ProgressSink, QualityDimension,
    QualityScoreWeights, Quartiles, QueryEngine, RangeRuleCount, RecoveryEvent, RecoveryKind,
    SampledScoreEstimator, SemanticHintBinding, SemanticHintKind, SemanticHints,
    ShapeMomentEstimator, SlashDateConsistency, SlashDateOrder, StatisticRounding, StopCondition,
    StopEvaluator, TemporalPairOrder, TextLengthUnit, TextStats, TimelinessStaleness, TrimRule,
    TruncationReason, TypeHomogeneity, TypedNullRule, ValueBounds, ValueCountItem, ValueFacts,
    validate_unique_column_names,
};
pub use dataprof_csv::{
    CsvEncoding, CsvParserConfig, analyze_csv_file, analyze_csv_file_with_options,
    analyze_csv_from_reader, analyze_csv_from_reader_with_options,
};
pub use dataprof_json::{
    JsonErrorPolicy, JsonFormat, JsonParserConfig, analyze_json_file,
    analyze_json_file_with_options, analyze_json_from_reader,
    analyze_json_from_reader_with_options,
};
pub use dataprof_metrics::{
    AccuracyMetrics, BifurcatedResult, ColumnWithoutValueChecks, CompletenessMetrics,
    ConsistencyMetrics, ContributionCoverage, ContributionRuleValue, MetricConfidence,
    MetricsCalculator, MetricsMode, MetricsRequest, PatternMetadata, PrecisionMetrics,
    QualityAssessment, QualityContribution, QualityMetrics, QualityScores, ScoreBounds,
    ScoreInterval, TimelinessClock, TimelinessClockMode, TimelinessClockTimezone,
    TimelinessMetrics, UniquenessMetrics, ValidityMetrics, ValueChecksSkipReason, analyze_column,
    analyze_column_fast, analyze_column_with_analysis_options, calculate_datetime_stats,
    calculate_numeric_stats, calculate_text_stats, classify_lexical_forms, detect_patterns,
    infer_type, is_null_like_token, lexical_class,
};
#[cfg(feature = "parquet")]
pub use dataprof_parquet::{
    ParquetConfig, analyze_parquet_bytes, analyze_parquet_bytes_with_options,
    analyze_parquet_with_config, analyze_parquet_with_options, analyze_parquet_with_quality,
    analyze_parquet_with_quality_dims, is_parquet_file,
};
pub use dataprof_runtime::{
    AnalysisSettings, BaselineComparison, BaselineReading, COLUMN_SAMPLE_CAPACITY, Check,
    CheckBounds, CheckCode, CheckStatus, ColumnFingerprintAlgorithm, ColumnSelection, ContentSeen,
    DEFAULT_MIXED_TYPES_PERCENTAGE, DEFAULT_NULL_HEAVY_PERCENTAGE, Diagnostic, DiagnosticCode,
    Evidence, EvidenceGap, EvidenceValue, Expectation, Finding, FindingCode, FindingPolicy,
    FindingPolicyError, FindingsInput, FindingsResult, GATE_RESULT_SCHEMA_VERSION, GateResult,
    GroupPolicy, HttpSourceIdentity, KeyRepeats, MetricSemantics, MetricValue, NotEvaluated,
    NotEvaluatedReason, PatternLocale, PolicyDocument, PolicyDocumentError, PolicyError,
    PolicyScope, ProfileReport, QualityAnalysisStatus, QualityPolicy, REPORT_SCHEMA_VERSION,
    ReportGenerator, RequiredMetric, RowFingerprintAlgorithm, SettingDifference, Severity,
    SourceIdentity, StructParentNulls, TemporalPair, TimelinessClockRule, UnevaluatedRule,
    UnexpectedValuesEvidence, UniqueKeyEvidence, Verdict,
};
pub use dataprof_runtime::{
    ColumnChange, ColumnStatistic, ConfigurationComparison, DimensionChange, GroupChange,
    GroupsDelta, RecordedHints, ReportDelta, ReportPair, ReportReference, ReportSide, SchemaChange,
    ScoreChange, SemanticsComparison, SettingComparison, Sides, StatisticChange, StatisticValue,
};
pub use dataprof_runtime::{CompositeKeySummary, KeySamplesWithheld, UniqueKeySettings};
