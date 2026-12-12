#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]
#![doc = include_str!("../GUIDE.md")]
#![cfg_attr(
    feature = "async-streaming",
    doc = "
[async stream]: Profiler::profile_stream
[async file]: Profiler::profile_file
[async URL]: Profiler::profile_url
[async source trait]: AsyncDataSource
[bytes source]: BytesSource
[source information]: AsyncSourceInfo::new
[HTTP source]: ReqwestSource"
)]
#![cfg_attr(
    not(feature = "async-streaming"),
    doc = "
[async stream]: https://docs.rs/dataprof/latest/dataprof/struct.Profiler.html#method.profile_stream
[async file]: https://docs.rs/dataprof/latest/dataprof/struct.Profiler.html#method.profile_file
[async URL]: https://docs.rs/dataprof/latest/dataprof/struct.Profiler.html#method.profile_url
[async source trait]: https://docs.rs/dataprof/latest/dataprof/trait.AsyncDataSource.html
[bytes source]: https://docs.rs/dataprof/latest/dataprof/struct.BytesSource.html
[source information]: https://docs.rs/dataprof/latest/dataprof/struct.AsyncSourceInfo.html#method.new
[HTTP source]: https://docs.rs/dataprof/latest/dataprof/struct.ReqwestSource.html"
)]
#![cfg_attr(feature = "parquet", doc = "[Parquet bytes]: analyze_parquet_bytes")]
#![cfg_attr(
    not(feature = "parquet"),
    doc = "[Parquet bytes]: https://docs.rs/dataprof/latest/dataprof/fn.analyze_parquet_bytes.html"
)]
#![cfg_attr(
    feature = "database",
    doc = "[query profiling]: Profiler::analyze_query"
)]
#![cfg_attr(
    not(feature = "database"),
    doc = "[query profiling]: https://docs.rs/dataprof/latest/dataprof/struct.Profiler.html#method.analyze_query"
)]

mod profiler;

pub use profiler::{
    EngineType, Profiler, ProfilerConfig, quick_quality_check, quick_quality_check_source,
    quick_quality_check_source_with_options, quick_quality_check_with_options,
};

/// The date type [`Profiler::reference_date`] takes, re-exported so a caller
/// needs no `chrono` dependency of its own.
pub use chrono::NaiveDate;
pub use dataprof_core::{
    AccuracyComparison, AccuracyScoring, AnalysisOptions, BooleanStats, ChunkSize, ColumnProfile,
    ColumnSchema, ColumnStats, CompletenessScoring, CountMethod, CsvSourceMetadata,
    DATE_GAP_YEAR_LIMIT, DataFrameLibrary, DataProfilerError, DataSource, DataType, DateForms,
    DateGap, DateStatistics, DateTimeStats, DelimiterDetection, DistinctRatioUnits,
    ExactNumericStats, ExecutionMetadata, FileFormat, FrequencyItem, IsoQualityConfig,
    JsonNumberReading, KeyColumnSource, KeyUniquenessUnits, LexicalClass, Locale, MetricPack,
    NULL_MARKERS, NativeType, NullTokenDefinition, NullTokenRule, NullTokenSet,
    NullTokensComparison, NullValues, NumericNullRule, NumericStats, OutlierSpread, OutlierUnits,
    ParquetMetadata, Pattern, PatternCategory, PatternMatchCount, PrecisionScoring, ProgressEvent,
    ProgressSink, QualityDimension, QualityScoreWeights, Quartiles, QueryEngine, RangeRuleCount,
    RecoveryEvent, RecoveryKind, RowCountEstimate, SampledScoreEstimator, SamplingStrategy,
    SchemaResult, SemanticHintBinding, SemanticHintKind, SemanticHints, ShapeMomentEstimator,
    SlashDateConsistency, SlashDateOrder, StatisticRounding, StopCondition, StopEvaluator,
    StructureColumnSummary, StructureReport, TemporalPairOrder, TextLengthUnit, TextStats,
    TimelinessStaleness, TrimRule, TruncationReason, TypeHomogeneity, TypedNullRule, ValueFacts,
    validate_unique_column_names,
};
pub use dataprof_csv::{
    CsvParserConfig, analyze_csv_file, analyze_csv_file_with_options, analyze_csv_from_reader,
    analyze_csv_from_reader_with_options,
};
pub use dataprof_json::{
    JsonErrorPolicy, JsonFormat, JsonParserConfig, analyze_json_file,
    analyze_json_file_with_options, analyze_json_from_reader,
    analyze_json_from_reader_with_options,
};
pub use dataprof_metrics::{
    AccuracyMetrics, ColumnWithoutValueChecks, CompletenessMetrics, ConsistencyMetrics,
    ContributionCoverage, ContributionRuleValue, MetricConfidence, MetricsCalculator,
    PatternMetadata, PrecisionMetrics, QualityAssessment, QualityContribution, QualityMetrics,
    QualityScores, ScoreBounds, ScoreInterval, TimelinessClock, TimelinessClockMode,
    TimelinessClockTimezone, TimelinessMetrics, UniquenessMetrics, ValidityMetrics,
    ValueChecksSkipReason, analyze_column, analyze_column_fast,
    analyze_column_with_analysis_options, calculate_datetime_stats, calculate_numeric_stats,
    calculate_text_stats, classify_lexical_forms, detect_patterns, infer_type, is_null_like_token,
    lexical_class, list_patterns,
};
#[cfg(feature = "parquet-async")]
pub use dataprof_parquet::{
    HttpParquetReader, analyze_parquet_async_http, analyze_parquet_async_http_with_options,
};
#[cfg(feature = "parquet")]
pub use dataprof_parquet::{
    ParquetConfig, analyze_parquet_bytes, analyze_parquet_bytes_with_options,
    analyze_parquet_with_config, analyze_parquet_with_options, analyze_parquet_with_quality,
    analyze_parquet_with_quality_dims, is_parquet_file,
};
pub use dataprof_partial::{analyze_structure, infer_schema, quick_row_count};
pub use dataprof_runtime::{
    AnalysisSettings, BaselineComparison, BaselineReading, COLUMN_SAMPLE_CAPACITY, Check,
    CheckBounds, CheckCode, CheckStatus, ColumnFingerprintAlgorithm, ColumnSelection,
    DEFAULT_MIXED_TYPES_PERCENTAGE, DEFAULT_NULL_HEAVY_PERCENTAGE, Diagnostic, DiagnosticCode,
    Evidence, EvidenceGap, EvidenceValue, Expectation, Finding, FindingCode, FindingPolicy,
    FindingPolicyError, FindingsInput, FindingsResult, GATE_RESULT_SCHEMA_VERSION, GateResult,
    HttpSourceIdentity, KeyRepeats, MetricSemantics, MetricValue, NotEvaluated, NotEvaluatedReason,
    PatternLocale, PolicyError, PolicyScope, ProfileReport, QualityAnalysisStatus, QualityPolicy,
    REPORT_SCHEMA_VERSION, ReportGenerator, RequiredMetric, SettingDifference, Severity,
    SourceIdentity, StructParentNulls, TemporalPair, TimelinessClockRule, UnevaluatedRule,
    UniqueKeyEvidence, Verdict,
};
pub use dataprof_runtime::{
    ColumnChange, ColumnStatistic, ConfigurationComparison, DimensionChange, RecordedHints,
    ReportDelta, ReportPair, ReportReference, ReportSide, SchemaChange, ScoreChange,
    SemanticsComparison, SettingComparison, Sides, StatisticChange, StatisticValue,
};
pub use dataprof_runtime::{CompositeKeySummary, UniqueKeySettings};

#[cfg(feature = "async-streaming")]
pub use dataprof_engines::streaming::ReqwestSource;
#[cfg(feature = "async-streaming")]
pub use dataprof_engines::streaming::{
    AsyncDataSource, AsyncSourceInfo, AsyncStreamingProfiler, BytesSource,
};

#[cfg(feature = "async-streaming")]
pub use dataprof_partial::{
    infer_schema_async, infer_schema_stream, quick_row_count_async, quick_row_count_stream,
};

#[cfg(feature = "database")]
pub use dataprof_db::{
    DatabaseConfig, DatabaseConnector, DatabaseCredentials, MySqlConnector, PostgresConnector,
    SqliteConnector, SslConfig, analyze_database, analyze_database_with_options, create_connector,
};
