//! Shared conversion from [`StreamingColumnCollection`] / [`StreamingStatistics`]
//! into [`ColumnProfile`] and quality-check sample maps.
//!
//! All engines that need to produce a [`ColumnProfile`] should call
//! [`build_column_profile`] (owned by `dataprof-metrics` and re-exported here
//! for compatibility) instead of constructing one manually.

use std::collections::HashMap;

use dataprof_core::{ColumnProfile, DataType, Locale, SemanticHints};
pub use dataprof_metrics::{
    ColumnProfileInput, ColumnProfileView, ExactNumericAggregates, TextLengths,
    build_column_profile, mark_container_columns, nested_column_profile,
};

use crate::streaming_stats::{StreamingColumnCollection, StreamingStatistics};

/// Convert all columns into [`ColumnProfile`]s while applying semantic hints.
pub fn profiles_from_streaming_with_hints(
    column_stats: &StreamingColumnCollection,
    skip_statistics: bool,
    skip_patterns: bool,
    locale: Option<Locale>,
    semantic_hints: &SemanticHints,
) -> Vec<ColumnProfile> {
    let mut profiles = Vec::new();

    for column_name in column_stats.column_names() {
        if let Some(stats) = column_stats.get_column_stats(&column_name) {
            let profile = profile_from_stats_with_hints(
                &column_name,
                stats,
                skip_statistics,
                skip_patterns,
                locale,
                semantic_hints,
            );
            profiles.push(profile);
        }
    }

    profiles
}

/// Convert a single column into a [`ColumnProfile`] while applying semantic hints.
pub fn profile_from_stats_with_hints(
    name: &str,
    stats: &StreamingStatistics,
    skip_statistics: bool,
    skip_patterns: bool,
    locale: Option<Locale>,
    semantic_hints: &SemanticHints,
) -> ColumnProfile {
    let data_type = if semantic_hints.is_identifier_column(name) {
        DataType::Identifier
    } else {
        infer_data_type_streaming(stats)
    };
    let text_stats = stats.text_length_stats();

    build_column_profile(
        ColumnProfileInput {
            name: name.to_string(),
            data_type,
            total_count: stats.count,
            null_count: stats.null_count,
            unique_count: Some(stats.unique_count()),
            unique_count_is_approximate: Some(stats.unique_count_is_approximate()),
            unique_count_lower_bound: Some(stats.unique_count_lower_bound()),
            sample_values: stats.sample_values(),
            text_lengths: Some(TextLengths {
                min_length: text_stats.min_length,
                max_length: text_stats.max_length,
                avg_length: text_stats.avg_length,
            }),
            boolean_counts: None,
            skip_statistics,
            skip_patterns,
            locale,
            exact_numeric: stats.exact_numeric_aggregates(),
            exact_date_matches: Some(stats.date_match_count()),
            exact_dates: Some(stats.date_statistics()),
            exact_lexical: Some(stats.lexical_tally()),
            decimal_values: false,
        }
        .with_fingerprint(stats.fingerprint()),
    )
}

/// Infer [`DataType`] from the lexical facts a [`StreamingStatistics`] counted
/// over every value it streamed, the same rule `infer_type` applies to a whole
/// column (#788).
pub fn infer_data_type_streaming(stats: &StreamingStatistics) -> DataType {
    stats.lexical_tally().data_type()
}

/// Build a sample `HashMap` from a [`StreamingColumnCollection`] suitable for
/// `QualityMetrics::calculate_from_data()`.
pub fn quality_check_samples(
    column_stats: &StreamingColumnCollection,
) -> HashMap<String, Vec<String>> {
    let mut samples = HashMap::new();

    for column_name in column_stats.column_names() {
        if let Some(stats) = column_stats.get_column_stats(&column_name) {
            let sample_values: Vec<String> = stats.sample_values().to_vec();
            samples.insert(column_name, sample_values);
        }
    }

    samples
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming_stats::StreamingColumnCollection;
    use dataprof_core::ColumnStats;

    #[test]
    fn test_profiles_from_streaming() {
        let mut collection = StreamingColumnCollection::new();
        let headers = vec!["name".to_string(), "age".to_string()];

        collection.process_record(&headers, vec!["Alice".to_string(), "30".to_string()]);
        collection.process_record(&headers, vec!["Bob".to_string(), "25".to_string()]);
        collection.process_record(&headers, vec!["Charlie".to_string(), "35".to_string()]);

        let profiles = profiles_from_streaming_with_hints(
            &collection,
            false,
            false,
            None,
            &SemanticHints::default(),
        );
        assert_eq!(profiles.len(), 2);

        let age = profiles.iter().find(|p| p.name == "age").unwrap();
        assert_eq!(age.data_type, DataType::Integer);
        assert_eq!(age.total_count, 3);
    }

    #[test]
    fn test_all_non_finite_tokens_keep_streaming_float_type() {
        let mut collection = StreamingColumnCollection::new();
        let headers = vec!["value".to_string()];

        collection.process_record(&headers, vec!["Infinity".to_string()]);
        collection.process_record(&headers, vec!["-inf".to_string()]);

        let profiles = profiles_from_streaming_with_hints(
            &collection,
            false,
            false,
            None,
            &SemanticHints::default(),
        );
        let value = profiles
            .iter()
            .find(|profile| profile.name == "value")
            .expect("value profile");

        assert_eq!(value.data_type, DataType::Float);
        assert_eq!(value.invalid_count, Some(2));
        assert!(matches!(value.stats, ColumnStats::None));
    }

    #[test]
    fn test_quality_check_samples() {
        let mut collection = StreamingColumnCollection::new();
        let headers = vec!["col".to_string()];

        collection.process_record(&headers, vec!["val1".to_string()]);
        collection.process_record(&headers, vec!["val2".to_string()]);

        let samples = quality_check_samples(&collection);
        assert!(samples.contains_key("col"));
        assert_eq!(samples["col"].len(), 2);
    }
}
