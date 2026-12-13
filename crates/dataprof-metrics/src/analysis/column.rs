use dataprof_core::ingested::IngestedColumn;
use dataprof_core::{AnalysisOptions, NativeType};

use crate::types::{ColumnProfile, ColumnStats, DataType, Locale};

use crate::analysis::inference::{LexicalTally, parse_strict_boolean_token};
use crate::stats::CardinalityEstimator;
use crate::stats::canonical_value::ColumnFingerprint;
use crate::stats::numeric::{
    compute_decimal_stats_from_strs, compute_integer_stats_from_strs,
    compute_numeric_stats_from_strs,
};
use crate::stats::text::calculate_text_stats_from_present_strs;

/// Which parts of a column analysis to perform.
///
/// The streaming engines express the same choices through
/// `profile_builder::build_column_profile`; this is the in-memory equivalent for
/// callers that hold a whole column as `Vec<String>` (the database connectors).
struct ColumnAnalysis {
    /// Produce [`ColumnStats::None`] instead of computing statistics.
    skip_statistics: bool,
    /// Produce `patterns: None` instead of running detection.
    skip_patterns: bool,
    /// Locale used to rank detected patterns.
    locale: Option<Locale>,
    /// Leave `unique_count` absent instead of counting distinct values.
    skip_unique_count: bool,
    unique_count_exact_limit: Option<usize>,
    /// The source declared a decimal, so a `Float` column's values are read
    /// as a decimal's renderings, as `build_column_profile` reads an Arrow
    /// decimal's (#1268).
    decimal_values: bool,
    /// A binary32 database value rendered at its native shortest precision.
    float32_values: bool,
    /// Coerce the column to [`DataType::Identifier`] per `identifier_columns`.
    identifier: bool,
}

/// The statistics a column carries: none when it holds no non-null value.
///
/// Every statistic is an aggregate over values, and over no values it is
/// undefined, which the repo reports as absent, not zero. Each type's arm can
/// still produce one: a text column of nulls only reported lengths of 0, the
/// same as a column of real zero-length values (#983). Shared by this path and
/// `profile_builder::build_column_profile`, so every engine draws the line in
/// one place; a column with no rows is the case where both counts are 0.
pub fn stats_over_values(stats: ColumnStats, total_count: usize, null_count: usize) -> ColumnStats {
    if null_count >= total_count {
        ColumnStats::None
    } else {
        stats
    }
}

/// Analyze a column with full profiling (includes pattern detection and unique counts)
pub fn analyze_column(name: &str, data: &[String]) -> ColumnProfile {
    analyze_column_with_options(
        name,
        data,
        |i| !dataprof_core::ColumnNullMatcher::default().is_text_null(&data[i]),
        &ColumnAnalysis {
            skip_statistics: false,
            skip_patterns: false,
            locale: None,
            skip_unique_count: false,
            unique_count_exact_limit: None,
            decimal_values: false,
            float32_values: false,
            identifier: false,
        },
    )
}

/// Analyze a column in fast mode (skips expensive operations)
pub fn analyze_column_fast(name: &str, data: &[String]) -> ColumnProfile {
    analyze_column_with_options(
        name,
        data,
        |i| !dataprof_core::ColumnNullMatcher::default().is_text_null(&data[i]),
        &ColumnAnalysis {
            skip_statistics: false,
            skip_patterns: true,
            locale: None,
            skip_unique_count: true,
            unique_count_exact_limit: None,
            decimal_values: false,
            float32_values: false,
            identifier: false,
        },
    )
}

/// Analyze a column, honouring the caller's analysis selection.
///
/// Metric packs decide whether statistics and pattern detection run, and the
/// locale ranks whatever patterns are detected — the same contract the file and
/// streaming paths honour. Distinct-value counting is schema-level information
/// rather than a pack, so it always runs here; use [`analyze_column_fast`] to
/// skip it.
///
/// This helper cannot fail, so it does not validate `options`: the part of a
/// null vocabulary that failed to build is not applied. Call
/// `options.null_values().validate()` first, as every reader does.
pub fn analyze_column_with_analysis_options(
    name: &str,
    data: &[String],
    options: &AnalysisOptions,
) -> ColumnProfile {
    analyze_declared_column(name, data, options, None)
}

/// [`analyze_column_with_analysis_options`] for a column whose source
/// declared its type, recorded as the profile's `native_type`. A declared
/// decimal (PostgreSQL `NUMERIC`, MySQL `DECIMAL`) arrives as text, and a
/// `Float` column of it is read as an Arrow decimal is, with exact order
/// statistics (#1268).
pub fn analyze_declared_column(
    name: &str,
    data: &[String],
    options: &AnalysisOptions,
    native_type: Option<NativeType>,
) -> ColumnProfile {
    analyze_declared_ingested_column(
        name,
        IngestedColumn::from_strings(data),
        options,
        native_type,
    )
}

/// [`analyze_declared_column`] over an [`IngestedColumn`] carrying source
/// presence and scalar kind alongside raw text.
#[doc(hidden)]
pub fn analyze_declared_ingested_column(
    name: &str,
    data: IngestedColumn<'_>,
    options: &AnalysisOptions,
    native_type: Option<NativeType>,
) -> ColumnProfile {
    let matcher = options.null_values().for_column(name);
    analyze_selected_column(
        name,
        data.raw_values(),
        |i| {
            matcher
                .as_present(data.get(i).expect("in bounds"))
                .is_some()
        },
        options,
        native_type,
    )
}

/// Analyze a materialized column using its row-aligned validity.
#[doc(hidden)]
pub fn analyze_selected_column(
    name: &str,
    data: &[String],
    present: impl Fn(usize) -> bool,
    options: &AnalysisOptions,
    native_type: Option<NativeType>,
) -> ColumnProfile {
    let mut profile = analyze_column_with_options(
        name,
        data,
        present,
        &ColumnAnalysis {
            skip_statistics: !options.include_statistics(),
            skip_patterns: !options.include_patterns(),
            locale: options.locale(),
            skip_unique_count: false,
            unique_count_exact_limit: options.unique_count_exact_limit(name),
            decimal_values: native_type
                .as_ref()
                .is_some_and(NativeType::declares_decimal),
            float32_values: native_type.as_ref().is_some_and(|native| {
                matches!(
                    (native.system.as_str(), native.name.as_str()),
                    (NativeType::POSTGRESQL, "FLOAT4") | (NativeType::MYSQL, "FLOAT")
                )
            }),
            identifier: options.semantic_hints().is_identifier_column(name),
        },
    );
    profile.native_type = native_type;
    profile
}

/// Analyze a column with configurable options
///
/// # Performance Considerations
/// - Skipping patterns and unique counts avoids the expensive passes
/// - Whitespace-only values are treated as null (aligned with inference logic)
///
/// # Returns
/// Complete column profile including type, stats, and optionally patterns
fn analyze_column_with_options(
    name: &str,
    data: &[String],
    valid: impl Fn(usize) -> bool,
    analysis: &ColumnAnalysis,
) -> ColumnProfile {
    let total_count = data.len();

    let mut fingerprint = ColumnFingerprint::default();
    let mut lexical = LexicalTally::new();
    let mut null_count = 0usize;
    let mut present: Vec<&str> = Vec::with_capacity(total_count);
    for (index, raw) in data.iter().enumerate() {
        if !valid(index) {
            null_count += 1;
            continue;
        }
        let value = raw.as_str();
        present.push(value);
        let class = lexical.record_present(value);
        if analysis.float32_values {
            // Decode the connector's shortest f32 rendering, then apply the
            // same exact promotion as Arrow's Float32 column analyzer.
            match value.parse::<f32>() {
                Ok(number) => fingerprint.update_float(f64::from(number)),
                Err(_) => fingerprint.withhold(),
            }
        } else if analysis.decimal_values {
            fingerprint.update_present_decimal_text(value);
        } else {
            fingerprint.update_classified_text(value, Some(class));
        }
    }

    let data_type = if analysis.identifier {
        DataType::Identifier
    } else {
        lexical.data_type()
    };

    // Calculate stats over the already-classified `present` values so null
    // markers and numeric sentinels never enter any value-based aggregate.
    let mut invalid_count = None;
    let stats = if analysis.skip_statistics {
        ColumnStats::None
    } else {
        match data_type {
            DataType::Integer | DataType::Float => {
                let (numeric, parsed) = if data_type == DataType::Integer {
                    compute_integer_stats_from_strs(&present)
                } else if analysis.decimal_values {
                    compute_decimal_stats_from_strs(&present)
                } else {
                    compute_numeric_stats_from_strs(&present)
                };
                // Non-null values that fail the finite-numeric parse are excluded
                // from the statistics; expose the count so denominators stay
                // auditable.
                invalid_count = Some(
                    total_count
                        .saturating_sub(null_count)
                        .saturating_sub(parsed),
                );
                if parsed == 0 {
                    ColumnStats::None
                } else {
                    ColumnStats::Numeric(numeric)
                }
            }
            DataType::Date => {
                let parsed = present
                    .iter()
                    .copied()
                    .filter(|value| {
                        super::metrics::value_matches_hint(
                            value,
                            dataprof_core::SemanticHintKind::Temporal,
                        )
                    })
                    .count();
                invalid_count = Some(
                    total_count
                        .saturating_sub(null_count)
                        .saturating_sub(parsed),
                );
                let mut acc = crate::stats::DateTimeAccumulator::new();
                for value in &present {
                    acc.update_present(value);
                }
                ColumnStats::DateTime(acc.finish())
            }
            DataType::Boolean => {
                let tc = present
                    .iter()
                    .filter(|v| parse_strict_boolean_token(v.trim()) == Some(true))
                    .count();
                let fc = present
                    .iter()
                    .filter(|v| parse_strict_boolean_token(v.trim()) == Some(false))
                    .count();
                let total = tc + fc;
                if total > 0 {
                    ColumnStats::Boolean(crate::types::BooleanStats {
                        true_count: tc,
                        false_count: fc,
                        true_ratio: tc as f64 / total as f64,
                    })
                } else {
                    ColumnStats::None
                }
            }
            DataType::String | DataType::Identifier => {
                calculate_text_stats_from_present_strs(&present)
            }
            // `infer_type` reads text, and text carries no container type.
            DataType::Nested => unreachable!("infer_type never answers Nested"),
        }
    };
    let stats = stats_over_values(stats, total_count, null_count);

    let (patterns, pattern_values_checked) = if analysis.skip_patterns {
        (None, None)
    } else {
        (
            Some(lexical.scan_patterns(analysis.locale)),
            Some(lexical.values_checked()),
        )
    };

    let (unique_count, unique_count_is_approximate, unique_count_lower_bound) =
        if analysis.skip_unique_count {
            (None, None, None)
        } else {
            let (count, approximate, lower_bound) = CardinalityEstimator::count_materialized(
                present.iter().copied(),
                analysis.unique_count_exact_limit,
            );
            (Some(count), Some(approximate), lower_bound)
        };

    ColumnProfile {
        name: name.to_string(),
        data_type,
        null_count,
        total_count,
        fingerprint: fingerprint.finish(total_count, null_count),
        unique_count,
        unique_count_is_approximate,
        unique_count_lower_bound,
        invalid_count,
        // Classified over `data`, which on this path is the whole column, so the
        // counts are exact rather than sampled. Not gated by the analysis
        // selection: which forms a column holds is schema-level evidence like
        // the inferred type itself, not a statistic derived from a pack.
        type_homogeneity: Some(lexical.type_homogeneity()),
        locale_number_count: Some(lexical.locale_number_count()),
        zero_padded_count: Some(lexical.zero_padded_count()),
        pattern_values_checked,
        native_type: None,
        stats,
        patterns,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The database connectors profile through this path. A column holding
    /// only nulls and null tokens has no values, so no statistics, where it
    /// used to report text lengths of 0 (#983); one value restores them.
    #[test]
    fn a_column_without_a_value_has_no_statistics() {
        let nulls: Vec<String> = ["", "NA", "null", " "].map(String::from).to_vec();
        let profile = analyze_column("empty", &nulls);
        assert_eq!((profile.null_count, profile.total_count), (4, 4));
        assert!(
            matches!(profile.stats, ColumnStats::None),
            "{:?}",
            profile.stats
        );

        let mut one = nulls.clone();
        one.push("ab".to_string());
        match analyze_column("one", &one).stats {
            ColumnStats::Text(text) => assert_eq!((text.min_length, text.max_length), (2, 2)),
            other => panic!("expected text statistics, got {other:?}"),
        }
    }

    #[test]
    fn non_finite_numeric_column_has_no_statistics() {
        let data = ["Infinity", "-inf"].map(String::from);
        let profile = analyze_column("v", &data);
        assert_eq!(profile.data_type, DataType::Float);
        assert_eq!(profile.total_count, 2);
        assert_eq!(profile.null_count, 0);
        assert_eq!(profile.invalid_count, Some(2));
        assert!(matches!(profile.stats, ColumnStats::None));
    }

    #[test]
    fn measured_zeros_survive_in_memory_analysis() {
        let numeric = ["", "0", "0"].map(String::from);
        let profile = analyze_column("n", &numeric);
        let ColumnStats::Numeric(stats) = profile.stats else {
            panic!("expected numeric statistics over real zeros");
        };
        assert_eq!(stats.min, 0.0);
        assert_eq!(stats.mean, 0.0);
        assert_eq!(profile.invalid_count, Some(0));

        let boolean = ["", "false", "false"].map(String::from);
        let ColumnStats::Boolean(stats) = analyze_column("b", &boolean).stats else {
            panic!("expected boolean statistics over real false values");
        };
        assert_eq!(stats.true_ratio, 0.0);
        assert_eq!(stats.false_count, 2);
    }

    #[test]
    fn test_analyze_column_basic() {
        let data = vec!["1".to_string(), "2".to_string(), "3".to_string()];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.name, "test_col");
        assert!(matches!(profile.data_type, DataType::Integer));
        assert_eq!(profile.total_count, 3);
        assert_eq!(profile.null_count, 0);
        assert_eq!(profile.unique_count, Some(3));
    }

    #[test]
    fn test_analyze_column_with_nulls() {
        let data = vec![
            "1".to_string(),
            "".to_string(),
            "3".to_string(),
            "".to_string(),
        ];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.total_count, 4);
        assert_eq!(profile.null_count, 2);
        assert_eq!(profile.unique_count, Some(2)); // Only non-null unique values
    }

    #[test]
    fn test_analyze_column_whitespace_as_null() {
        let data = vec![
            "1".to_string(),
            "  ".to_string(), // Whitespace-only treated as null
            "3".to_string(),
            "\t".to_string(), // Tab treated as null
        ];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.total_count, 4);
        assert_eq!(profile.null_count, 2); // Whitespace counted as null
        assert_eq!(profile.unique_count, Some(2)); // Only "1" and "3"
        assert!(matches!(profile.data_type, DataType::Integer));
    }

    #[test]
    fn test_analyze_column_with_whitespace_values() {
        let data = vec![" 1 ".to_string(), "  2".to_string(), "3  ".to_string()];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.null_count, 0); // Trimmed values are not null
        assert!(matches!(profile.data_type, DataType::Integer));
        assert_eq!(profile.invalid_count, Some(0));
        let ColumnStats::Numeric(stats) = profile.stats else {
            panic!("whitespace-padded integers should have numeric statistics");
        };
        assert_eq!(stats.min, 1.0);
        assert_eq!(stats.max, 3.0);
        assert_eq!(stats.mean, 2.0);
    }

    #[test]
    fn type_homogeneity_covers_the_whole_column_on_this_path() {
        // The in-memory path holds every value, so the counts are exact rather
        // than sampled: they must add up to the non-null total.
        let data: Vec<String> = (0..80)
            .map(|i| i.to_string())
            .chain((0..20).map(|i| format!("junk{i}")))
            .chain(std::iter::once(String::new()))
            .collect();

        let profile = analyze_column("v", &data);
        let counts = profile
            .type_homogeneity
            .expect("classification runs on every column");

        assert_eq!(counts.numeric, 80);
        assert_eq!(counts.text, 20);
        assert_eq!(
            counts.classified_count(),
            profile.total_count - profile.null_count
        );
    }

    #[test]
    fn type_homogeneity_is_recorded_even_when_the_column_is_ordinary() {
        // Absence has to mean "not classified". A clean numeric column reports
        // one class holding everything, not a missing field.
        let data = ["1", "2", "3"].map(String::from).to_vec();

        let counts = analyze_column("v", &data)
            .type_homogeneity
            .expect("present");

        assert_eq!(counts.dominant_share(), Some(1.0));
    }

    #[test]
    fn a_narrowed_metric_selection_still_classifies_the_column() {
        // Which forms a column holds is schema-level evidence like the inferred
        // type, not a statistic a narrowed pack selection can take away.
        let data = ["1", "2", "junk"].map(String::from).to_vec();
        let options = AnalysisOptions::default().with_metric_packs(Some(vec![]));
        assert!(!options.include_statistics());

        let profile = analyze_column_with_analysis_options("v", &data, &options);

        assert!(matches!(profile.stats, ColumnStats::None));
        assert_eq!(
            profile
                .type_homogeneity
                .expect("present")
                .classified_count(),
            3
        );
    }

    #[test]
    fn test_analyze_column_fast_mode() {
        let data = vec![
            "user@example.com".to_string(),
            "admin@test.org".to_string(),
            "contact@company.com".to_string(),
        ];
        let profile = analyze_column_fast("test_col", &data);

        assert!(profile.patterns.is_none()); // Fast mode skips patterns entirely
        assert_eq!(profile.unique_count, None); // Fast mode skips unique count
    }

    #[test]
    fn test_analyze_column_normal_mode() {
        let data = vec![
            "user@example.com".to_string(),
            "admin@test.org".to_string(),
            "contact@company.com".to_string(),
        ];
        let profile = analyze_column("test_col", &data);

        // Normal mode detects patterns
        assert!(profile.patterns.is_some_and(|p| !p.is_empty()));
        assert_eq!(profile.unique_count, Some(3)); // Normal mode calculates unique count
    }

    #[test]
    fn test_analyze_column_empty_data() {
        let data: Vec<String> = vec![];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.total_count, 0);
        assert_eq!(profile.null_count, 0);
        assert_eq!(profile.unique_count, Some(0));
    }

    #[test]
    fn test_analyze_column_all_null() {
        let data = vec!["".to_string(), "  ".to_string(), "\t".to_string()];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.total_count, 3);
        assert_eq!(profile.null_count, 3);
        assert_eq!(profile.unique_count, Some(0)); // No non-null unique values
        assert!(matches!(profile.data_type, DataType::String)); // Default for all-null
    }

    #[test]
    fn test_analyze_column_float_detection() {
        let data = vec!["1.5".to_string(), "2.3".to_string(), "3.7".to_string()];
        let profile = analyze_column("test_col", &data);

        assert!(matches!(profile.data_type, DataType::Float));
        assert_eq!(profile.null_count, 0);
    }

    #[test]
    fn test_analyze_column_date_detection() {
        let data = vec![
            "2023-01-15".to_string(),
            "2023-02-20".to_string(),
            "2023-03-25".to_string(),
        ];
        let profile = analyze_column("test_col", &data);

        assert!(matches!(profile.data_type, DataType::Date));
    }

    #[test]
    fn test_analyze_column_unique_count_consistency() {
        // Test that unique count excludes whitespace-only values
        let data = vec![
            "value1".to_string(),
            "value2".to_string(),
            "  ".to_string(),
            "value1".to_string(), // Duplicate
            "\t".to_string(),
        ];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.null_count, 2); // 2 whitespace-only
        assert_eq!(profile.unique_count, Some(2)); // "value1" and "value2"
    }

    #[test]
    fn text_lengths_exclude_null_like_tokens() {
        // This path feeds the database connectors; the streaming engines use a
        // null-excluding length accumulator. A token counted as a null must not
        // also be counted as a four-character string (#547).
        let data = vec![
            "NULL".to_string(),
            "a".to_string(),
            "nan".to_string(),
            "b".to_string(),
        ];
        let profile = analyze_column("test_col", &data);

        assert_eq!(profile.null_count, 2);
        let ColumnStats::Text(stats) = profile.stats else {
            panic!("expected text stats");
        };
        assert_eq!(stats.min_length, 1);
        assert_eq!(stats.max_length, 1);
        assert_eq!(stats.avg_length, 1.0);
    }

    /// A database decimal arrives as text. Declared `NUMERIC` or `DECIMAL`,
    /// a `Float` column of it is read as an Arrow decimal is, with its order
    /// held exactly (#1268); undeclared, or declared a float, it stays text.
    #[test]
    fn a_declared_decimal_is_read_as_a_decimal() {
        // `9999999999999 + cents / 100`, the lowest value just below the
        // lower fence, which the `f64` fences do not resolve.
        let data: Vec<String> = [80, 173, 195, 209, 222, 255, 284, 331]
            .iter()
            .map(|cents: &i64| {
                let value = 999_999_999_999_900_i64 + cents;
                format!("{}.{:02}", value / 100, value % 100)
            })
            .collect();
        let options = AnalysisOptions::default();
        let mut wrong = Vec::new();
        for (native_type, exact) in [
            (
                Some(NativeType::new(NativeType::POSTGRESQL, "NUMERIC")),
                true,
            ),
            (Some(NativeType::new(NativeType::MYSQL, "DECIMAL")), true),
            (
                Some(NativeType::new(NativeType::POSTGRESQL, "FLOAT8")),
                false,
            ),
            (None, false),
        ] {
            let label = format!("{native_type:?}");
            let profile = analyze_declared_column("v", &data, &options, native_type.clone());
            if profile.native_type != native_type {
                wrong.push(format!("{label}: recorded {:?}", profile.native_type));
            }
            match &profile.stats {
                ColumnStats::Numeric(stats) if stats.exact.is_some() == exact => {
                    if exact && stats.outlier_count != Some(1) {
                        wrong.push(format!("{label}: outlier_count {:?}", stats.outlier_count));
                    }
                }
                other => wrong.push(format!("{label}: {other:?}")),
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
