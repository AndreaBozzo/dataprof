//! Shared profiling types, options, and errors.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof).
//! It re-exports [`DataSource`], [`AnalysisOptions`], [`ColumnProfile`],
//! [`ExecutionMetadata`], and [`DataProfilerError`] without a feature flag.
//! The facade's `arrow` feature enables the Arrow conversions here.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

pub mod analysis_options;
#[doc(hidden)]
pub mod binary_input;
pub mod classification;
pub mod config;
#[doc(hidden)]
pub mod content_digest;
pub mod errors;
pub mod execution;
#[doc(hidden)]
pub mod ingested;
#[doc(hidden)]
pub mod io;
pub mod locale;
pub mod memory_sampler;
pub mod null_tokens;
pub mod pattern;
pub mod profile;
pub mod progress;
pub mod quality;
pub mod semantic;
pub mod serde_helpers;
mod shell_hint;
pub mod source;
pub mod stop_condition;
pub mod text_units;
pub mod validation;

/// How many values of each column the engines that read a source in parts
/// retain for the checks that still read a sample: patterns, the quality
/// pass and order statistics. Defined here so the metrics crate can tell,
/// the same way on every route, whether a column reaches past the sample.
pub const COLUMN_SAMPLE_CAPACITY: usize = 10_000;

pub use analysis_options::{
    AnalysisOptions, DEFAULT_GROUP_LIMIT, DEFAULT_VALUE_COUNTS_LIMIT, GROUP_EXACT_DISTINCT_LIMIT,
    MAX_GROUP_LIMIT, MAX_VALUE_COUNTS_LIMIT,
};
pub use classification::{DataType, LexicalClass, PatternCategory, TypeHomogeneity};
pub use config::{IsoQualityConfig, QualityScoreWeights};
pub use errors::DataProfilerError;
pub use execution::{
    ExecutionMetadata, NestedRecordArray, NestedRecords, RecoveryEvent, RecoveryKind,
    TruncationReason,
};
#[doc(hidden)]
pub use io::Utf8BomReader;
pub use locale::Locale;
pub use memory_sampler::PeakMemorySampler;
pub use null_tokens::{
    ColumnNullMatcher, NULL_MARKERS, NullTokenDefinition, NullTokenRule, NullTokenSet,
    NullTokensComparison, NullValues, NumericNullRule, TrimRule, TypedNullRule, is_null_like_token,
};
pub use pattern::{
    PERSONAL_IDENTIFIER_PATTERNS, Pattern, PatternMatchCount, SENSITIVE_PATTERN_MIN_CONFIDENCE,
    is_sensitive_pattern, is_sensitive_pattern_name,
};
pub use profile::{
    BooleanStats, ColumnProfile, ColumnStats, ColumnValueBounds, ColumnValueCounts,
    DATE_GAP_YEAR_LIMIT, DateGap, DateTimeStats, ExactNumericStats, FrequencyItem, GroupBySettings,
    GroupProfile, NativeType, NumericDateForm, NumericStats, ProfileGroups, Quartiles,
    ShapeMomentEstimator, SlashDateOrder, StatisticRounding, TextStats, ValueBounds,
    ValueCountItem,
};
#[doc(hidden)]
pub use progress::ProgressTracker;
pub use progress::{ProgressEvent, ProgressSink};
pub use quality::{
    AccuracyComparison, AccuracyScoring, CompletenessScoring, DateForms, DateStatistics,
    DecimalSeparatorValues, DeclaredTextTyping, DistinctRatioUnits, JsonNumberReading,
    KeyColumnSource, KeyUniquenessUnits, MetricPack, OutlierSpread, OutlierUnits, PrecisionScoring,
    QualityDimension, RangeRuleCount, SampledScoreEstimator, SlashDateConsistency,
    TemporalPairOrder, TimelinessStaleness, ValueFacts,
};
pub use semantic::{SemanticHintBinding, SemanticHintKind, SemanticHints};
pub use source::{
    CsvEncoding, CsvSourceMetadata, DataFrameLibrary, DataSource, DelimiterDetection, FileFormat,
    JsonErrorPolicy, ParquetMetadata, QueryEngine, StreamSourceSystem, detect_format,
};
pub use stop_condition::{StopCondition, StopEvaluator};
pub use text_units::{TextLengthUnit, char_len};
pub use validation::validate_unique_column_names;

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
