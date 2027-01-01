pub mod column;
pub mod column_state;
pub mod inference;
pub mod metrics;
pub mod patterns;
pub mod profile_builder;
pub(crate) mod validators;

#[doc(hidden)]
pub use column::analyze_declared_ingested_column;
pub use column::{
    analyze_column, analyze_column_fast, analyze_column_with_analysis_options,
    analyze_declared_column,
};
pub use column_state::{
    CellObservation, ColumnCounters, ColumnPlan, ColumnRetention, ColumnState,
    ColumnStateMergeError, FinishedColumn,
};
pub use inference::{
    ClassifiedCell, LexicalTally, NumericToken, classify_lexical_forms, infer_type,
    is_null_like_token, lexical_class,
};
pub use metrics::{
    BifurcatedResult, MetricsCalculator, MetricsMode, MetricsRequest, PairOrderCounts,
    TemporalPairTracker, TimelinessTallies, compute_value_hint_bindings,
    compute_value_hint_bindings_from_tallies, is_accuracy_ruled_column, value_matches_hint,
};
#[doc(hidden)]
pub use patterns::sensitive_pattern_name;
pub use patterns::{PatternMetadata, detect_patterns, list_patterns};
pub use profile_builder::{
    ColumnProfileInput, ColumnProfileView, ExactNumericAggregates, TextLengths,
    build_column_profile, mark_container_columns, nested_column_profile,
};
