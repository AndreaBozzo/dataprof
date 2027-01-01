//! Canonical construction of [`ColumnProfile`] from engine-agnostic inputs.
//!
//! Every engine and analysis helper enters [`build_column_profile`] so stats
//! calculation, pattern detection, nested suppression, native-type provenance
//! and fingerprints go through one exit.

use std::collections::HashMap;

use dataprof_core::{
    BooleanStats, ColumnProfile, ColumnStats, ColumnValueCounts, DataType, DateTimeStats, Locale,
    NativeType, SemanticHintKind, TextStats,
};

use crate::analysis::column::stats_over_values;
use crate::analysis::inference::LexicalTally;
use crate::analysis::metrics::value_matches_hint;
use crate::stats::numeric::{
    calculate_coefficient_of_variation, compute_decimal_stats_from_strs,
    compute_decimal_stats_with_parsed_count, compute_integer_stats_from_strs,
    compute_integer_stats_with_parsed_count, compute_numeric_stats_from_strs,
    compute_numeric_stats_with_parsed_count,
};
use crate::stats::text::calculate_text_stats_from_present_strs;
use crate::stats::{DateTimeAccumulator, ParsedNumber, calculate_datetime_stats};

/// Inputs that every engine can provide for centralized profile construction.
pub struct ColumnProfileInput<'a> {
    pub name: String,
    pub data_type: DataType,
    pub total_count: usize,
    pub null_count: usize,
    pub unique_count: Option<usize>,
    /// Whether `unique_count` is an approximate (HLL) estimate. `None` mirrors
    /// `unique_count: None`; `Some(false)` for exact counts; `Some(true)` once
    /// the engine's cardinality estimator has spilled to its HLL sketch.
    pub unique_count_is_approximate: Option<bool>,
    /// See [`ColumnProfile::unique_count_lower_bound`]: the estimator's
    /// [`distinct_lower_bound`](crate::CardinalityEstimator::distinct_lower_bound),
    /// or `None` when the caller has no estimator behind the count.
    pub unique_count_lower_bound: Option<usize>,
    pub sample_values: &'a [String],
    /// Pre-computed text lengths for engines that track them incrementally.
    /// When `Some`, text stats are built from these instead of re-scanning samples.
    pub text_lengths: Option<TextLengths>,
    /// Pre-computed boolean counts (true_count, false_count) for boolean columns.
    pub boolean_counts: Option<(usize, usize)>,
    /// When true, skip statistics computation (produce `ColumnStats::None`).
    pub skip_statistics: bool,
    /// When true, skip pattern detection (produce `patterns: None`).
    pub skip_patterns: bool,
    /// Optional locale for pattern detection (e.g. "IT", "US").
    pub locale: Option<Locale>,
    /// Exact aggregates over every numeric value the engine streamed.
    ///
    /// When present, these override the sample-derived `min`, `max`, `mean`,
    /// `std_dev`, and `variance` on numeric columns, so those fields stay
    /// exact even when `sample_values` no longer covers the full stream.
    /// `None` means `sample_values` *is* the full data (in-memory sources)
    /// or the engine has no exact accumulators for the column.
    pub exact_numeric: Option<ExactNumericAggregates>,
    /// Number of values over the full stream accepted by the temporal parser.
    /// `None` means `sample_values` is the complete in-memory column.
    pub exact_date_matches: Option<usize>,
    /// Date statistics over every value the engine streamed (#1297).
    ///
    /// When present, a date column's statistics come from here rather than
    /// from `sample_values`, so its extremes, distributions and slash order
    /// cover the full stream. `None` means `sample_values` is the complete
    /// in-memory column.
    pub exact_dates: Option<&'a DateTimeAccumulator>,
    /// Lexical facts over every value the engine streamed (#788).
    ///
    /// When present, `type_homogeneity` and `locale_number_count` come from
    /// here rather than from `sample_values`, so they cover the full stream,
    /// as the type the engine inferred from the same tally does. `None` means
    /// `sample_values` is the complete in-memory column.
    pub exact_lexical: Option<&'a LexicalTally>,
    /// The samples render a column typed as a decimal (an Arrow decimal of
    /// any width, 32 to 256 bits), which no float wrote, so they are read with
    /// `ParsedNumber::parse_decimal` and kept exact from fewer digits than
    /// text is (#1149).
    pub decimal_values: bool,
}

impl<'a> ColumnProfileInput<'a> {
    /// Attach a pre-computed canonical column fingerprint to pass into
    /// [`build_column_profile`].
    pub fn with_fingerprint(self, fingerprint: Option<String>) -> ColumnProfileView<'a> {
        ColumnProfileView::from(self).with_fingerprint(fingerprint)
    }

    /// Attach declared native-type provenance to pass into
    /// [`build_column_profile`].
    pub fn with_native_type(self, native_type: Option<NativeType>) -> ColumnProfileView<'a> {
        ColumnProfileView::from(self).with_native_type(native_type)
    }
}

/// Borrowed or owned slice of retained/materialized sample strings.
#[derive(Clone, Copy)]
pub(crate) enum SampleSlice<'a> {
    Owned(&'a [String]),
    Borrowed(&'a [&'a str]),
}

impl<'a> SampleSlice<'a> {
    fn is_empty(self) -> bool {
        match self {
            Self::Owned(slice) => slice.is_empty(),
            Self::Borrowed(slice) => slice.is_empty(),
        }
    }

    fn lexical_tally(self) -> LexicalTally {
        match self {
            Self::Owned(slice) => LexicalTally::from_values(slice),
            Self::Borrowed(slice) => LexicalTally::from_values(slice),
        }
    }

    fn count_temporal_matches(self) -> usize {
        match self {
            Self::Owned(slice) => slice
                .iter()
                .filter(|value| value_matches_hint(value, SemanticHintKind::Temporal))
                .count(),
            Self::Borrowed(slice) => slice
                .iter()
                .copied()
                .filter(|value| value_matches_hint(value, SemanticHintKind::Temporal))
                .count(),
        }
    }

    fn compute_numeric(
        self,
        data_type: &DataType,
        decimal_values: bool,
    ) -> (dataprof_core::NumericStats, usize) {
        match self {
            Self::Owned(slice) => {
                if decimal_values {
                    compute_decimal_stats_with_parsed_count(slice)
                } else if *data_type == DataType::Integer {
                    compute_integer_stats_with_parsed_count(slice)
                } else {
                    compute_numeric_stats_with_parsed_count(slice)
                }
            }
            Self::Borrowed(slice) => {
                if decimal_values {
                    compute_decimal_stats_from_strs(slice)
                } else if *data_type == DataType::Integer {
                    compute_integer_stats_from_strs(slice)
                } else {
                    compute_numeric_stats_from_strs(slice)
                }
            }
        }
    }

    fn calculate_datetime_stats(self) -> ColumnStats {
        match self {
            Self::Owned(slice) => calculate_datetime_stats(slice),
            Self::Borrowed(slice) => {
                let mut acc = DateTimeAccumulator::new();
                for value in slice {
                    acc.update(value);
                }
                ColumnStats::DateTime(acc.finish())
            }
        }
    }

    fn calculate_text_stats(self) -> ColumnStats {
        match self {
            Self::Owned(slice) => calculate_text_stats_from_present_strs(slice),
            Self::Borrowed(slice) => calculate_text_stats_from_present_strs(slice),
        }
    }
}

/// Internal view consumed by [`build_column_profile`].
///
/// Supports both `&[String]` (via [`ColumnProfileInput`]) and borrowed
/// `&[&str]` slices, and carries `fingerprint` and `native_type` into the
/// single [`ColumnProfile`] exit without breaking existing
/// [`ColumnProfileInput`] struct literals.
pub struct ColumnProfileView<'a> {
    pub(crate) name: String,
    pub(crate) data_type: DataType,
    pub(crate) total_count: usize,
    pub(crate) null_count: usize,
    pub(crate) unique_count: Option<usize>,
    pub(crate) unique_count_is_approximate: Option<bool>,
    pub(crate) unique_count_lower_bound: Option<usize>,
    pub(crate) sample_values: SampleSlice<'a>,
    pub(crate) text_lengths: Option<TextLengths>,
    pub(crate) boolean_counts: Option<(usize, usize)>,
    pub(crate) skip_statistics: bool,
    pub(crate) skip_patterns: bool,
    pub(crate) locale: Option<Locale>,
    pub(crate) exact_numeric: Option<ExactNumericAggregates>,
    pub(crate) exact_date_matches: Option<usize>,
    pub(crate) exact_dates: Option<&'a DateTimeAccumulator>,
    pub(crate) exact_lexical: Option<&'a LexicalTally>,
    pub(crate) decimal_values: bool,
    pub(crate) fingerprint: Option<String>,
    pub(crate) native_type: Option<NativeType>,
    pub(crate) value_counts: Option<ColumnValueCounts>,
}

impl<'a> ColumnProfileView<'a> {
    /// Attach a pre-computed canonical column fingerprint.
    pub fn with_fingerprint(mut self, fingerprint: Option<String>) -> Self {
        self.fingerprint = fingerprint;
        self
    }

    /// Attach declared native-type provenance.
    pub fn with_native_type(mut self, native_type: Option<NativeType>) -> Self {
        self.native_type = native_type;
        self
    }

    /// Attach bounded exact value counts.
    pub fn with_value_counts(mut self, value_counts: Option<ColumnValueCounts>) -> Self {
        self.value_counts = value_counts;
        self
    }

    pub(crate) fn nested(
        name: String,
        total_count: usize,
        null_count: usize,
        native_type: Option<NativeType>,
    ) -> Self {
        Self {
            name,
            data_type: DataType::Nested,
            total_count,
            null_count,
            unique_count: None,
            unique_count_is_approximate: None,
            unique_count_lower_bound: None,
            sample_values: SampleSlice::Owned(&[]),
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: true,
            skip_patterns: true,
            locale: None,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
            fingerprint: None,
            native_type,
            value_counts: None,
        }
    }
}

impl<'a> From<ColumnProfileInput<'a>> for ColumnProfileView<'a> {
    fn from(input: ColumnProfileInput<'a>) -> Self {
        Self {
            name: input.name,
            data_type: input.data_type,
            total_count: input.total_count,
            null_count: input.null_count,
            unique_count: input.unique_count,
            unique_count_is_approximate: input.unique_count_is_approximate,
            unique_count_lower_bound: input.unique_count_lower_bound,
            sample_values: SampleSlice::Owned(input.sample_values),
            text_lengths: input.text_lengths,
            boolean_counts: input.boolean_counts,
            skip_statistics: input.skip_statistics,
            skip_patterns: input.skip_patterns,
            locale: input.locale,
            exact_numeric: input.exact_numeric,
            exact_date_matches: input.exact_date_matches,
            exact_dates: input.exact_dates,
            exact_lexical: input.exact_lexical,
            decimal_values: input.decimal_values,
            fingerprint: None,
            native_type: None,
            value_counts: None,
        }
    }
}

/// Exact streaming aggregates for a numeric column: O(1)-memory statistics that an
/// engine computed over the entire stream, as opposed to the bounded
/// `sample_values` it retained.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExactNumericAggregates {
    pub min: f64,
    pub max: f64,
    pub mean: f64,
    /// Standard deviation with the unbiased (n-1) denominator.
    pub std_dev: f64,
    /// Variance with the unbiased (n-1) denominator.
    pub variance: f64,
    /// Number of parsed numeric values covered by these aggregates.
    pub count: usize,
    /// The smallest and largest value as given, which `min` and `max` round
    /// past what `f64` holds: the exact extremes of an integer or decimal
    /// column (#1038).
    pub min_value: Option<ParsedNumber>,
    pub max_value: Option<ParsedNumber>,
}

/// Pre-computed text length stats from streaming/columnar engines.
pub struct TextLengths {
    pub min_length: usize,
    pub max_length: usize,
    pub avg_length: f64,
}

/// Build a [`ColumnProfile`] from engine-agnostic inputs.
///
/// This is the single canonical construction path. Engines provide
/// pre-inferred `DataType`, counters, sample values, and optionally
/// pre-computed text lengths; this function handles nested suppression,
/// stats calculation, pattern detection, native type and fingerprint
/// placement in one exit.
pub fn build_column_profile<'a>(input: impl Into<ColumnProfileView<'a>>) -> ColumnProfile {
    let input = input.into();

    let (
        unique_count,
        unique_count_is_approximate,
        unique_count_lower_bound,
        fingerprint,
        invalid_count,
        type_homogeneity,
        locale_number_count,
        zero_padded_count,
        dot_grouped_count,
        date_formats,
        has_native_dates,
        numeric_dates,
        pattern_values_checked,
        stats,
        patterns,
    ) = if input.data_type == DataType::Nested {
        (
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
            ColumnStats::None,
            None,
        )
    } else {
        let owned_lexical;
        let lexical = match input.exact_lexical {
            Some(tally) => tally,
            None => {
                owned_lexical = input.sample_values.lexical_tally();
                &owned_lexical
            }
        };

        let mut invalid_count = None;
        let stats = if input.skip_statistics {
            // Timeliness reads a date column's slash order from its date
            // statistics (#1305), so a run without the statistics pack still
            // carries them into the quality pass. `ReportAssembler::build` drops
            // them from the report.
            match (&input.data_type, input.exact_dates) {
                (DataType::Date, Some(dates)) => ColumnStats::DateTime(dates.finish()),
                _ => ColumnStats::None,
            }
        } else {
            match input.data_type {
                DataType::Integer | DataType::Float => {
                    let (mut numeric, sampled_numeric) = input
                        .sample_values
                        .compute_numeric(&input.data_type, input.decimal_values);
                    // Values the statistics actually cover. With exact stream
                    // aggregates that is the engine's full parsed count; without
                    // them the sample *is* the full data (in-memory sources).
                    let parsed_total = match &input.exact_numeric {
                        Some(exact) => exact.count,
                        None => sampled_numeric,
                    };
                    invalid_count = Some(
                        input
                            .total_count
                            .saturating_sub(input.null_count)
                            .saturating_sub(parsed_total),
                    );
                    if let Some(exact) = &input.exact_numeric {
                        numeric.min = exact.min;
                        numeric.max = exact.max;
                        // The exact extremes cover every value, as `min` and
                        // `max` do; without them the column has no exact form.
                        if let Some(order) = numeric.exact.as_mut() {
                            match (
                                exact.min_value.and_then(ParsedNumber::exact_string),
                                exact.max_value.and_then(ParsedNumber::exact_string),
                            ) {
                                (Some(min), Some(max)) => {
                                    order.min = min;
                                    order.max = max;
                                }
                                _ => numeric.exact = None,
                            }
                        }
                        numeric.mean = exact.mean;
                        numeric.std_dev = exact.std_dev.is_finite().then_some(exact.std_dev);
                        numeric.variance = exact.variance.is_finite().then_some(exact.variance);
                        numeric.coefficient_of_variation = numeric.std_dev.and_then(|value| {
                            calculate_coefficient_of_variation(value, exact.mean)
                        });
                        if numeric.std_dev.is_none() {
                            numeric.skewness = None;
                            numeric.kurtosis = None;
                        }
                        // Order statistics (median, quartiles, mode, skewness,
                        // kurtosis, outliers) still come from the retained sample;
                        // disclose that whenever the sample no longer covers every
                        // numeric value the exact aggregates saw.
                        if exact.count > sampled_numeric {
                            numeric.is_approximate = Some(true);
                        }
                    }
                    if parsed_total == 0 {
                        ColumnStats::None
                    } else {
                        ColumnStats::Numeric(numeric)
                    }
                }
                DataType::Date => {
                    let parsed_dates = input
                        .exact_date_matches
                        .unwrap_or_else(|| input.sample_values.count_temporal_matches());
                    invalid_count = Some(
                        input
                            .total_count
                            .saturating_sub(input.null_count)
                            .saturating_sub(parsed_dates),
                    );
                    if let Some(dates) = input.exact_dates {
                        ColumnStats::DateTime(dates.finish())
                    } else if !input.sample_values.is_empty() {
                        input.sample_values.calculate_datetime_stats()
                    } else if let Some(tl) = &input.text_lengths {
                        ColumnStats::Text(TextStats::from_lengths(
                            tl.min_length,
                            tl.max_length,
                            tl.avg_length,
                        ))
                    } else {
                        ColumnStats::DateTime(DateTimeStats::empty())
                    }
                }
                DataType::Boolean => {
                    let (true_count, false_count) = input
                        .boolean_counts
                        .unwrap_or_else(|| lexical.boolean_counts());
                    let total = true_count + false_count;
                    if total > 0 {
                        ColumnStats::Boolean(BooleanStats::new(
                            true_count,
                            false_count,
                            true_count as f64 / total as f64,
                        ))
                    } else {
                        ColumnStats::None
                    }
                }
                DataType::String | DataType::Identifier => {
                    if let Some(tl) = &input.text_lengths {
                        ColumnStats::Text(TextStats::from_lengths(
                            tl.min_length,
                            tl.max_length,
                            tl.avg_length,
                        ))
                    } else {
                        input.sample_values.calculate_text_stats()
                    }
                }
                DataType::Nested => unreachable!("nested columns branch above"),
            }
        };

        // A column with no non-null value has counts, but no statistics: every
        // aggregate over zero values is undefined, and the repo's convention for
        // undefined is absent, not zero. Without this guard, a column with no rows
        // reported a numeric min, max, mean, std_dev and variance of 0.0 and a
        // true_ratio of 0.0, and a text column of nulls reported lengths of 0
        // (#983): plausible numbers describing values that do not exist, which is
        // the failure class AGENTS.md singles out. 0.0 and 0 are ordinary values
        // for a real column, so nothing about that output looked wrong.
        //
        // The counts above are untouched. "0 of 0 values were invalid" is a fact
        // about a column that was analyzed, not a statistic over nothing.
        let stats = stats_over_values(stats, input.total_count, input.null_count);

        let (patterns, pattern_values_checked) = if input.skip_patterns {
            (None, None)
        } else {
            (
                Some(lexical.scan_patterns(input.locale)),
                Some(lexical.values_checked()),
            )
        };

        (
            input.unique_count,
            input.unique_count_is_approximate,
            input.unique_count_lower_bound,
            input.fingerprint,
            invalid_count,
            // Over every value read: the engine's tally, or the samples when they
            // are the whole column. Not gated by `skip_statistics`: which forms a
            // column holds is schema-level evidence like the inferred type, not a
            // statistic.
            Some(lexical.type_homogeneity()),
            // Over the same values, so it stays a subset of `text` above.
            Some(lexical.locale_number_count()),
            // Over the same values, a subset of `numeric` above.
            Some(lexical.zero_padded_count()),
            // Over the same values written as text. A declared numeric, date
            // or boolean type fixes what the value is, so none of its values
            // is a dot group even when it arrives as text, as a database
            // `NUMERIC` does (#433).
            Some(
                if input
                    .native_type
                    .as_ref()
                    .is_some_and(declares_non_text_value_type)
                {
                    0
                } else {
                    lexical.dot_grouped_count()
                },
            ),
            Some(lexical.recorded_date_formats()),
            lexical.has_native_dates,
            dataprof_core::NumericDateForm::applies_to(
                &input.data_type,
                Some(lexical.type_homogeneity()),
            )
            .then(|| lexical.numeric_dates()),
            // The values the patterns above were detected over: every value read,
            // from the same tally (#1444). Through 0.14 the patterns read the
            // retained sample on an engine that keeps one (#1399).
            pattern_values_checked,
            stats,
            patterns,
        )
    };

    let mut profile = ColumnProfile::new(
        input.name,
        input.data_type,
        input.total_count,
        input.null_count,
    );
    profile.unique_count = unique_count;
    profile.unique_count_is_approximate = unique_count_is_approximate;
    profile.fingerprint = fingerprint;
    profile.unique_count_lower_bound = unique_count_lower_bound;
    profile.invalid_count = invalid_count;
    profile.type_homogeneity = type_homogeneity;
    profile.locale_number_count = locale_number_count;
    profile.zero_padded_count = zero_padded_count;
    profile.dot_grouped_count = dot_grouped_count;
    profile.date_formats = date_formats;
    profile.has_native_dates = has_native_dates;
    if let Some((count, form)) = numeric_dates {
        profile.numeric_date_count = Some(count);
        profile.numeric_date_form = form;
    }
    profile.pattern_values_checked = pattern_values_checked;
    profile.native_type = input.native_type;
    profile.value_counts = if profile.data_type == DataType::Nested {
        None
    } else {
        input.value_counts
    };
    profile.stats = stats;
    profile.patterns = patterns;
    profile
}

/// Build the profile of a container column: structs, lists and maps.
///
/// It reports its counts and nothing else. Its lengths, distinct values,
/// patterns and lexical forms would all be measured on a serialisation, and
/// every input path serialises containers differently (#637). Absent is "not
/// analyzed", which is what they are.
pub fn nested_column_profile(name: String, total_count: usize, null_count: usize) -> ColumnProfile {
    build_column_profile(ColumnProfileView::nested(
        name,
        total_count,
        null_count,
        None,
    ))
}

/// Report every column whose non-null values were all containers as
/// [`DataType::Nested`], counts only (#637).
///
/// For text-based inputs that know which of their values were containers, as
/// the JSON readers do. `container_counts` holds, per column name, how many of
/// the analyzed values were an object or an array.
///
/// This matches what a typed source reports for the same records: Parquet and
/// Arrow carry a struct or list type, and profile such a column the same way.
/// A column that mixes containers with scalars has no typed twin, and stays
/// the text column its values make it.
///
/// The comparison runs against the profile's own counts, so a container is
/// weighed against exactly the values the null rule left standing. A container
/// always renders with a bracket, which the null rule never matches.
pub fn mark_container_columns(
    profiles: Vec<ColumnProfile>,
    container_counts: &HashMap<String, usize>,
) -> Vec<ColumnProfile> {
    profiles
        .into_iter()
        .map(|mut profile| {
            let containers = container_counts.get(&profile.name).copied().unwrap_or(0);
            let non_null = profile.total_count - profile.null_count;
            if containers > 0 && containers == non_null {
                // The declaration is provenance, not a measurement over the
                // values, so it outlives the statistics this drops (#906).
                build_column_profile(ColumnProfileView::nested(
                    profile.name,
                    profile.total_count,
                    profile.null_count,
                    profile.native_type,
                ))
            } else {
                if containers > 0 {
                    profile.fingerprint = None;
                }
                profile
            }
        })
        .collect()
}

/// Whether `native` declares a value type other than text. A pandas `object`
/// or `category` column names no value type, so it does not (#433). An Arrow
/// extension type counts as one: a PostgreSQL `NUMERIC` can arrive through
/// ADBC as `arrow.opaque` over strings (#1358).
fn declares_non_text_value_type(native: &NativeType) -> bool {
    let untyped = native.system == NativeType::PANDAS
        && matches!(native.name.as_str(), "object" | "category");
    !untyped && !native.declares_text()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only a declaration that fixes a non-text value type zeroes the count
    /// (#433): pandas `object` and `category` name none.
    #[test]
    fn dot_groups_are_zeroed_only_under_a_declared_non_text_type() {
        let cases = [
            (NativeType::PANDAS, "float64", true),
            (NativeType::ARROW, "double", true),
            (NativeType::POSTGRESQL, "NUMERIC", true),
            (NativeType::PANDAS, "object", false),
            (NativeType::PANDAS, "category", false),
            (NativeType::PANDAS, "string", false),
            (NativeType::ARROW, "string", false),
            (NativeType::ARROW, "extension<arrow.opaque>", true),
        ];
        let wrong: Vec<String> = cases
            .iter()
            .filter(|(system, name, want)| {
                declares_non_text_value_type(&NativeType::new(*system, *name)) != *want
            })
            .map(|(system, name, want)| format!("{system} {name}: expected {want}"))
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn type_homogeneity_comes_from_the_engine_tally_not_the_sample() {
        let samples = ["1", "2", "junk", ""].map(String::from).to_vec();
        let mut every_value = LexicalTally::new();
        for value in ["1", "2", "007", "1.234,56", "junk", "", "3"] {
            every_value.record(value);
        }
        let build = |exact_lexical| {
            build_column_profile(ColumnProfileInput {
                name: "v".to_string(),
                data_type: DataType::String,
                total_count: 7,
                null_count: 1,
                unique_count: Some(6),
                unique_count_is_approximate: Some(false),
                unique_count_lower_bound: None,
                sample_values: &samples,
                text_lengths: None,
                boolean_counts: None,
                skip_statistics: true,
                skip_patterns: true,
                exact_numeric: None,
                exact_date_matches: None,
                exact_dates: None,
                exact_lexical,
                decimal_values: false,
                locale: None,
            })
        };

        let mut with_date = every_value.clone();
        with_date.record("1/16/2026");
        let dates = build(Some(&with_date)).date_formats.unwrap();
        assert_eq!(dates.get("MM/DD/YYYY"), Some(&1));
        assert!(build(None).date_formats.unwrap().is_empty());
        let streamed = build(Some(&every_value));
        let counts = streamed.type_homogeneity.expect("classified");
        assert_eq!((counts.numeric, counts.text), (4, 2));
        assert_eq!(counts.classified_count(), 6, "null-like values are skipped");
        assert_eq!(streamed.locale_number_count, Some(1));

        let in_memory = build(None).type_homogeneity.expect("classified");
        assert_eq!((in_memory.numeric, in_memory.text), (2, 1));
    }

    #[test]
    fn patterns_come_from_the_engine_tally_not_the_sample() {
        let samples = ["a@example.com", "b@example.com"]
            .map(String::from)
            .to_vec();
        let mut every_value = LexicalTally::new();
        for value in ["a@example.com", "b@example.com", "x1", "x2", ""] {
            every_value.record(value);
        }
        let profile = build_column_profile(ColumnProfileInput {
            name: "contact".to_string(),
            data_type: DataType::String,
            total_count: 5,
            null_count: 1,
            unique_count: Some(4),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: true,
            skip_patterns: false,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: Some(&every_value),
            decimal_values: false,
            locale: None,
        });
        let patterns = profile.patterns.expect("detected");
        let email = patterns
            .iter()
            .find(|p| p.name == "Email")
            .expect("email detected");
        assert_eq!((email.match_count, email.match_percentage), (2, 50.0));
        assert_eq!(profile.pattern_values_checked, Some(4));
    }

    #[test]
    fn typed_columns_without_parsed_values_have_no_statistics() {
        for data_type in [DataType::Integer, DataType::Float, DataType::Boolean] {
            for values in [["", ""], ["junk", "Infinity"]] {
                let samples = values.map(String::from);
                let null_count = if values[0].is_empty() { 2 } else { 0 };
                let profile = build_column_profile(ColumnProfileInput {
                    name: "v".to_string(),
                    data_type: data_type.clone(),
                    total_count: 2,
                    null_count,
                    unique_count: None,
                    unique_count_is_approximate: None,
                    unique_count_lower_bound: None,
                    sample_values: &samples,
                    text_lengths: None,
                    boolean_counts: None,
                    skip_statistics: false,
                    skip_patterns: false,
                    locale: None,
                    exact_numeric: None,
                    exact_date_matches: None,
                    exact_dates: None,
                    exact_lexical: None,
                    decimal_values: false,
                });

                assert!(matches!(profile.stats, ColumnStats::None));
                assert_eq!(profile.data_type, data_type);
                assert_eq!(profile.total_count, 2);
                assert_eq!(profile.null_count, null_count);
                if matches!(data_type, DataType::Integer | DataType::Float) {
                    assert_eq!(profile.invalid_count, Some(2 - null_count));
                }
                assert!(profile.patterns.is_some());
            }
        }
    }

    #[test]
    fn exact_zero_statistics_survive_a_sample_without_parsed_values() {
        for data_type in [DataType::Integer, DataType::Boolean] {
            let samples = [String::new()];
            let profile = build_column_profile(ColumnProfileInput {
                name: "v".to_string(),
                data_type: data_type.clone(),
                total_count: 3,
                null_count: 1,
                unique_count: None,
                unique_count_is_approximate: None,
                unique_count_lower_bound: None,
                sample_values: &samples,
                text_lengths: None,
                boolean_counts: Some((0, 2)),
                skip_statistics: false,
                skip_patterns: true,
                locale: None,
                exact_numeric: Some(ExactNumericAggregates {
                    min: 0.0,
                    max: 0.0,
                    mean: 0.0,
                    std_dev: 0.0,
                    variance: 0.0,
                    count: 2,
                    min_value: None,
                    max_value: None,
                }),
                exact_date_matches: None,
                exact_dates: None,
                exact_lexical: None,
                decimal_values: false,
            });

            match profile.stats {
                ColumnStats::Numeric(stats) => {
                    assert_eq!(stats.min, 0.0);
                    assert_eq!(stats.mean, 0.0);
                    assert_eq!(stats.is_approximate, Some(true));
                    assert_eq!(profile.invalid_count, Some(0));
                }
                ColumnStats::Boolean(stats) => {
                    assert_eq!(stats.true_ratio, 0.0);
                    assert_eq!(stats.false_count, 2);
                }
                other => panic!("expected measured zero statistics, got {other:?}"),
            }
        }
    }

    #[test]
    fn an_overflowing_exact_spread_clears_the_sample_shape() {
        let samples: Vec<String> = ["5", "0.5", "5", "7", "3"]
            .iter()
            .map(|value| value.to_string())
            .collect();
        let profile = build_column_profile(ColumnProfileInput {
            name: "x".to_string(),
            data_type: DataType::Float,
            total_count: 20_000,
            null_count: 0,
            unique_count: None,
            unique_count_is_approximate: None,
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: false,
            skip_patterns: true,
            locale: None,
            exact_numeric: Some(ExactNumericAggregates {
                min: -1e308,
                max: 1e308,
                mean: 2.9167,
                std_dev: f64::NAN,
                variance: f64::NAN,
                count: 20_000,
                min_value: None,
                max_value: None,
            }),
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
        });

        let ColumnStats::Numeric(stats) = profile.stats else {
            panic!("expected numeric statistics, got {:?}", profile.stats);
        };
        assert_eq!(stats.variance, None);
        assert_eq!(stats.std_dev, None);
        assert_eq!(stats.coefficient_of_variation, None);
        assert_eq!(stats.skewness, None);
        assert_eq!(stats.kurtosis, None);
        assert_eq!(stats.median, Some(5.0));
        assert_eq!(stats.is_approximate, Some(true));
    }

    #[test]
    fn test_boolean_stats_with_counts() {
        let samples = vec!["True".to_string(), "False".to_string(), "True".to_string()];
        let profile = build_column_profile(ColumnProfileInput {
            name: "flag".to_string(),
            data_type: DataType::Boolean,
            total_count: 3,
            null_count: 0,
            unique_count: Some(2),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: Some((2, 1)),
            skip_statistics: false,
            skip_patterns: false,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
            locale: None,
        });

        match &profile.stats {
            ColumnStats::Boolean(b) => {
                assert_eq!(b.true_count, 2);
                assert_eq!(b.false_count, 1);
                assert!((b.true_ratio - 2.0 / 3.0).abs() < 0.001);
            }
            other => panic!("expected Boolean stats, got {:?}", other),
        }
    }

    #[test]
    fn test_boolean_stats_fallback_case_insensitive() {
        let samples = vec![
            "true".to_string(),
            "FALSE".to_string(),
            " True ".to_string(),
        ];
        let profile = build_column_profile(ColumnProfileInput {
            name: "flag".to_string(),
            data_type: DataType::Boolean,
            total_count: 3,
            null_count: 0,
            unique_count: Some(2),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: false,
            skip_patterns: false,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
            locale: None,
        });

        match &profile.stats {
            ColumnStats::Boolean(b) => {
                assert_eq!(b.true_count, 2);
                assert_eq!(b.false_count, 1);
                assert!((b.true_ratio - 2.0 / 3.0).abs() < 0.001);
            }
            other => panic!("expected Boolean stats, got {:?}", other),
        }
    }

    #[test]
    fn test_skip_statistics() {
        let samples = vec!["10".to_string(), "20".to_string(), "30".to_string()];
        let profile = build_column_profile(ColumnProfileInput {
            name: "num".to_string(),
            data_type: DataType::Integer,
            total_count: 3,
            null_count: 0,
            unique_count: Some(3),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: true,
            skip_patterns: false,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
            locale: None,
        });

        assert!(matches!(profile.stats, ColumnStats::None));
        assert_eq!(profile.data_type, DataType::Integer);
    }

    #[test]
    fn test_skip_patterns() {
        let samples = vec!["hello".to_string(), "world".to_string()];
        let profile = build_column_profile(ColumnProfileInput {
            name: "text".to_string(),
            data_type: DataType::String,
            total_count: 2,
            null_count: 0,
            unique_count: Some(2),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: false,
            skip_patterns: true,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
            locale: None,
        });

        assert!(profile.patterns.is_none());
        assert!(matches!(profile.stats, ColumnStats::Text(_)));
    }

    #[test]
    fn test_scanned_without_matches_is_not_none() {
        let samples = vec!["hello".to_string(), "world".to_string()];
        let profile = build_column_profile(ColumnProfileInput {
            name: "text".to_string(),
            data_type: DataType::String,
            total_count: 2,
            null_count: 0,
            unique_count: Some(2),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: false,
            skip_patterns: false,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
            locale: None,
        });

        assert!(profile.patterns.is_some_and(|p| p.is_empty()));
    }

    #[test]
    fn test_all_packs_default() {
        let samples = vec!["42".to_string(), "99".to_string()];
        let profile = build_column_profile(ColumnProfileInput {
            name: "val".to_string(),
            data_type: DataType::Integer,
            total_count: 2,
            null_count: 0,
            unique_count: Some(2),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            sample_values: &samples,
            text_lengths: None,
            boolean_counts: None,
            skip_statistics: false,
            skip_patterns: false,
            exact_numeric: None,
            exact_date_matches: None,
            exact_dates: None,
            exact_lexical: None,
            decimal_values: false,
            locale: None,
        });

        assert!(matches!(profile.stats, ColumnStats::Numeric(_)));
        assert_eq!(profile.data_type, DataType::Integer);
    }

    #[test]
    fn nested_preserves_native_type_and_clears_scalar_fields() {
        let native = NativeType::new(NativeType::ARROW, "Struct");
        let profile = build_column_profile(
            ColumnProfileInput {
                name: "payload".to_string(),
                data_type: DataType::Nested,
                total_count: 4,
                null_count: 1,
                unique_count: Some(3),
                unique_count_is_approximate: Some(false),
                unique_count_lower_bound: Some(3),
                sample_values: &[],
                text_lengths: None,
                boolean_counts: None,
                skip_statistics: false,
                skip_patterns: false,
                locale: None,
                exact_numeric: None,
                exact_date_matches: None,
                exact_dates: None,
                exact_lexical: None,
                decimal_values: false,
            }
            .with_native_type(Some(native.clone()))
            .with_fingerprint(Some("deadbeef".to_string())),
        );

        assert_eq!(profile.data_type, DataType::Nested);
        assert_eq!(profile.total_count, 4);
        assert_eq!(profile.null_count, 1);
        assert_eq!(profile.native_type, Some(native));
        assert_eq!(profile.fingerprint, None);
        assert_eq!(profile.unique_count, None);
        assert_eq!(profile.unique_count_is_approximate, None);
        assert_eq!(profile.unique_count_lower_bound, None);
        assert_eq!(profile.invalid_count, None);
        assert_eq!(profile.type_homogeneity, None);
        assert_eq!(profile.locale_number_count, None);
        assert_eq!(profile.zero_padded_count, None);
        assert_eq!(profile.pattern_values_checked, None);
        assert!(matches!(profile.stats, ColumnStats::None));
        assert!(profile.patterns.is_none());
    }
}
