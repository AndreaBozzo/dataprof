//! Data Quality Metrics Calculation Module
//!
//! This module scores a profile across seven dimensions: Completeness,
//! Consistency, Uniqueness, Accuracy, Timeliness, Validity, and Precision.
//!
//! ## Relation to ISO 8000 and ISO/IEC 25012
//!
//! The dimensions are informed by these standards; the module does not claim
//! conformance to them. Completeness, consistency, accuracy and precision are
//! ISO/IEC 25012 characteristics, and timeliness stands close to its
//! currentness; uniqueness and validity are common data-quality terms. The
//! measures themselves are dataprof's own heuristics, such as Tukey fences for
//! accuracy and the dominant decimal scale for precision; neither standard
//! defines them.
//!
//! ## TODO: Future ISO 25012 Dimensions
//!
//! ISO/IEC 25012 defines 15 data quality characteristics, of which the
//! dimensions above cover four, plus currentness through timeliness.
//! Below are candidates for future implementation:
//!
//! ### Inherent Data Quality (content-focused)
//! - **Credibility**: Trustworthiness and believability of data origin
//!   - Impl: Track data source metadata, provenance scoring
//! - **Currentness**: Already partially covered by Timeliness
//!
//! ### System-Dependent Data Quality
//! - **Accessibility**: Data retrievability when needed
//!   - Impl: Response time metrics, availability checks
//! - **Portability**: Transferability across data models/platforms
//!   - Impl: Schema compatibility scoring, format conversion success rate
//! - **Recoverability**: Data integrity during system failures
//!   - Impl: Backup validation, checksum verification
//!
//! ### Research-Proposed Dimensions (MDPI 2024-2025)
//! - **Governance**: Data ownership and responsibility tracking
//! - **Usefulness**: Practical utility scoring for intended purpose
//! - **Semantics**: Meaning clarity and interpretability metrics
//!
//! ### How to Add a New Dimension
//! 1. Create `metrics/{dimension}.rs` with `{Dimension}Metrics` struct + `{Dimension}Calculator`
//! 2. Add `mod {dimension};` and `use {dimension}::...;` in this file
//! 3. Extend `QualityMetrics` in `dataprof-metrics` with new fields
//! 4. Call the calculator in both modes of [`MetricsCalculator::calculate`] and map fields
//! 5. Update `IsoQualityConfig` in `dataprof-core` if configurable thresholds are needed
//!
//! ### References
//! - ISO 25012: <https://iso25000.com/index.php/en/iso-25000-standards/iso-25012>
//! - ISO 8000 Wikipedia: <https://en.wikipedia.org/wiki/ISO_8000>
//! - Data Quality 2025 Guide: <https://www.ewsolutions.com/data-quality-quide/>
//! - MDPI Framework Review: <https://www.mdpi.com/2504-2289/9/4/93>

pub(crate) mod accuracy;
mod bounds;
mod completeness;
pub(crate) mod consistency;
mod hint_binding;
pub(crate) mod precision;
#[cfg(test)]
mod testing;
mod timeliness;
mod uniqueness;
pub(crate) mod utils;

pub use utils::is_likely_date_column;
mod validity;

// Re-export public types for backward compatibility
pub use accuracy::is_accuracy_ruled_column;
pub use bounds::SCORE_BOUNDS_CONFIDENCE;
pub use hint_binding::{
    compute_value_hint_bindings, compute_value_hint_bindings_from_tallies, value_matches_hint,
};
pub use timeliness::{PairOrderCounts, TemporalPairTracker, TimelinessTallies};
pub use utils::{StatisticalValidation, validate_sample_size};

use accuracy::AccuracyCalculator;
use completeness::CompletenessCalculator;
use consistency::ConsistencyCalculator;
use precision::PrecisionCalculator;
use timeliness::TimelinessCalculator;
use uniqueness::UniquenessCalculator;
use validity::ValidityCalculator;

use crate::analysis::inference::LexicalTally;
use crate::core::config::IsoQualityConfig;
use crate::core::errors::DataProfilerError;
use crate::quality::TimelinessClockMode;
use crate::types::{
    AccuracyMetrics, ColumnProfile, ColumnStats, CompletenessMetrics, ConsistencyMetrics, DataType,
    PrecisionMetrics, QualityDimension, QualityMetrics, RowCompletenessSummary,
    RowDuplicateSummary, TimelinessMetrics, UniquenessMetrics, ValidityMetrics,
};
use dataprof_core::{Locale, SemanticHintKind, SemanticHints};
use std::collections::HashMap;

/// How the supplied values relate to the profiled population.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetricsMode {
    /// Assess the supplied column data together, using scan tallies when
    /// available. Timeliness falls back to retained values for uncovered
    /// columns, pairs or a different date window.
    #[default]
    Uniform,
    /// Combine full-stream counters with a bounded sample. Scan tallies
    /// cover completeness, consistency, precision, validity, accuracy rules
    /// and timeliness. Outlier fences and wide-table temporal pair fallbacks
    /// use retained values. Without scan tallies, checks such as validity
    /// also rely on the sample. Distinct counts past the exact limit use estimates.
    /// The result records which components were exact or sampled.
    Bifurcated,
}

/// Options for [`MetricsCalculator::calculate`]. By default, assess all
/// dimensions in uniform mode without hints or a duplicate tracker.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
#[must_use]
pub struct MetricsRequest<'a> {
    dimensions: Option<&'a [QualityDimension]>,
    hints: Option<&'a SemanticHints>,
    row_duplicates: Option<RowDuplicateSummary>,
    row_ignore_columns: &'a [String],
    mode: MetricsMode,
}

impl<'a> MetricsRequest<'a> {
    /// Compute only the listed dimensions, leaving others absent. `None` selects all.
    pub fn with_dimensions(mut self, dimensions: Option<&'a [QualityDimension]>) -> Self {
        self.dimensions = dimensions;
        self
    }

    /// Supply semantic column hints for this calculation.
    pub fn with_hints(mut self, hints: &'a SemanticHints) -> Self {
        self.hints = Some(hints);
        self
    }

    /// Use full-stream duplicate counts in place of the sample scan when available.
    pub fn with_row_duplicates(mut self, rows: Option<RowDuplicateSummary>) -> Self {
        self.row_duplicates = rows;
        self
    }

    /// Leave these columns out when duplicate rows are counted on the retained
    /// values. Counts from [`Self::with_row_duplicates`] are used as given.
    pub fn with_row_ignore_columns(mut self, columns: &'a [String]) -> Self {
        self.row_ignore_columns = columns;
        self
    }

    /// Choose how to combine scan counters and retained values.
    pub fn with_mode(mut self, mode: MetricsMode) -> Self {
        self.mode = mode;
        self
    }
}

/// Engine for calculating data quality metrics.
pub struct MetricsCalculator {
    validity: SampleValidity,
    /// Configurable quality thresholds and score weights.
    pub thresholds: IsoQualityConfig,
    /// Exact full-stream complete-record count, when the engine tracked one.
    row_completeness: Option<RowCompletenessSummary>,
    /// Full-stream lexical and quality tallies. Absent in retained-value mode.
    lexical_tallies: Option<HashMap<String, LexicalTally>>,
    /// Full-stream date and start/end tallies. Absent in retained-value mode.
    timeliness_tallies: Option<TimelinessTallies>,
    /// The fixed date timeliness measures against; `None` reads today's.
    reference_date: Option<chrono::NaiveDate>,
    pattern_locale: Option<Locale>,
    use_scan_patterns: bool,
}

/// Retained samples are already filtered or still hold raw text nulls.
#[derive(Clone, Copy, Debug, Default)]
enum SampleValidity {
    #[default]
    Raw,
    Present,
}

impl SampleValidity {
    fn present(self, value: &str) -> bool {
        match self {
            Self::Raw => !dataprof_core::ColumnNullMatcher::default().is_text_null(value),
            Self::Present => true,
        }
    }
}

impl MetricsCalculator {
    /// Create a calculator for a scan with default quality thresholds.
    ///
    /// Both sets of tallies must describe the population being assessed.
    ///
    /// ```compile_fail
    /// use dataprof_metrics::MetricsCalculator;
    /// let calculator = MetricsCalculator::new();
    /// ```
    pub fn new(
        lexical_tallies: HashMap<String, LexicalTally>,
        timeliness_tallies: TimelinessTallies,
    ) -> Self {
        Self::with_thresholds(
            IsoQualityConfig::default(),
            lexical_tallies,
            timeliness_tallies,
        )
    }

    /// Create a calculator for a scan with custom thresholds.
    pub fn with_thresholds(
        thresholds: IsoQualityConfig,
        lexical_tallies: HashMap<String, LexicalTally>,
        timeliness_tallies: TimelinessTallies,
    ) -> Self {
        Self {
            use_scan_patterns: true,
            ..Self::for_retained_values(thresholds, Some(lexical_tallies), Some(timeliness_tallies))
        }
    }

    /// Create a calculator for a scan with strict thresholds (finance, healthcare).
    pub fn strict(
        lexical_tallies: HashMap<String, LexicalTally>,
        timeliness_tallies: TimelinessTallies,
    ) -> Self {
        Self::with_thresholds(
            IsoQualityConfig::strict(),
            lexical_tallies,
            timeliness_tallies,
        )
    }

    /// Create a calculator for a scan with lenient thresholds (exploratory, marketing).
    pub fn lenient(
        lexical_tallies: HashMap<String, LexicalTally>,
        timeliness_tallies: TimelinessTallies,
    ) -> Self {
        Self::with_thresholds(
            IsoQualityConfig::lenient(),
            lexical_tallies,
            timeliness_tallies,
        )
    }

    /// Assess retained values when only some or none of the scan tallies are available.
    ///
    /// Without lexical tallies, consistency, precision and accuracy rules use
    /// the supplied values. Validity uses the supplied pattern profiles.
    /// Without usable timeliness tallies, timeliness also
    /// uses those values. These checks can miss values when the input is a
    /// bounded sample.
    pub fn for_retained_values(
        thresholds: IsoQualityConfig,
        lexical_tallies: Option<HashMap<String, LexicalTally>>,
        timeliness_tallies: Option<TimelinessTallies>,
    ) -> Self {
        Self {
            thresholds,
            row_completeness: None,
            lexical_tallies,
            timeliness_tallies,
            reference_date: None,
            pattern_locale: None,
            validity: SampleValidity::Raw,
            use_scan_patterns: false,
        }
    }

    /// Fix the date timeliness measures against, or `None` to read today's
    /// UTC date once per calculation (#903).
    pub fn with_reference_date(mut self, reference_date: Option<chrono::NaiveDate>) -> Self {
        self.reference_date = reference_date;
        self
    }

    /// Select the locale used to rank the scan's validated pattern counts.
    pub fn with_pattern_locale(mut self, locale: Option<Locale>) -> Self {
        self.pattern_locale = locale;
        self
    }

    /// Mark engine samples as already classified.
    #[doc(hidden)]
    pub fn with_classified_samples(mut self) -> Self {
        self.validity = SampleValidity::Present;
        self
    }

    /// The timeliness calculator for one calculation, so every timeliness
    /// figure of a report, its score bounds included, reads one date.
    fn timeliness_calculator(&self) -> TimelinessCalculator<'_> {
        if let Some(tallies) = self.timeliness_tallies.as_ref()
            && self
                .reference_date
                .is_none_or(|date| date == tallies.window.reference_date)
        {
            // A date the caller fixed is a fixed clock, whatever mode the
            // engine captured when it opened the tallies.
            let mode = if self.reference_date.is_some() {
                TimelinessClockMode::Fixed
            } else {
                tallies.clock_mode
            };
            return TimelinessCalculator::with_clock(
                &self.thresholds,
                tallies.window.reference_date,
                mode,
            )
            .with_validity(&self.validity);
        }
        TimelinessCalculator::new(&self.thresholds, self.reference_date)
            .with_validity(&self.validity)
    }

    /// Supply the engine's exact complete-record count over the full stream.
    ///
    /// Without it the completeness dimension can only report a lower bound
    /// for `complete_records_ratio`, because per-column null totals do not
    /// say whether two nulls shared a record.
    pub fn with_row_completeness(mut self, summary: Option<RowCompletenessSummary>) -> Self {
        self.row_completeness = summary;
        self
    }

    /// Validate statistical requirements for metric calculation
    pub fn validate_sample_size(sample_size: usize, metric_type: &str) -> StatisticalValidation {
        utils::validate_sample_size(sample_size, metric_type)
    }

    /// Check whether a dimension is requested.
    ///
    /// `None` → all dimensions are requested (backward-compatible default).
    fn is_requested(requested: &Option<&[QualityDimension]>, dim: QualityDimension) -> bool {
        match requested {
            None => true,
            Some(dims) => dims.contains(&dim),
        }
    }

    /// Explicit temporal hints, then the columns of declared pairs, plus columns
    /// the profiler itself inferred as dates. Hints come first; inferred columns
    /// are appended in stable profile order and duplicates are removed.
    fn effective_temporal_columns(
        column_profiles: &[ColumnProfile],
        semantic_hints: &SemanticHints,
    ) -> Vec<String> {
        let mut columns: Vec<String> = semantic_hints
            .iter()
            .filter(|(kind, _)| *kind == SemanticHintKind::Temporal)
            .map(|(_, column)| column.to_string())
            .collect();
        for (start, end) in &semantic_hints.temporal_pairs {
            for name in [start, end] {
                if !columns.contains(name) {
                    columns.push(name.clone());
                }
            }
        }
        for profile in column_profiles {
            if profile.data_type == DataType::Date && !columns.contains(&profile.name) {
                columns.push(profile.name.clone());
            }
        }
        columns
    }

    /// Calculate the requested metrics and, in bifurcated mode, their provenance.
    pub fn calculate(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        request: MetricsRequest<'_>,
    ) -> Result<BifurcatedResult, DataProfilerError> {
        let MetricsRequest {
            dimensions,
            hints,
            row_duplicates,
            row_ignore_columns,
            mode,
        } = request;
        let empty = SemanticHints::default();
        let hints = hints.unwrap_or(&empty);
        match mode {
            MetricsMode::Uniform => {
                let metrics = self.uniform(
                    data,
                    column_profiles,
                    dimensions,
                    hints,
                    row_duplicates,
                    row_ignore_columns,
                )?;
                Ok(BifurcatedResult::metrics_only(metrics))
            }
            MetricsMode::Bifurcated => self.bifurcated(
                data,
                column_profiles,
                dimensions,
                hints,
                row_duplicates,
                row_ignore_columns,
            ),
        }
    }

    fn uniform(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        requested_dimensions: Option<&[QualityDimension]>,
        semantic_hints: &SemanticHints,
        row_duplicates: Option<RowDuplicateSummary>,
        row_ignore_columns: &[String],
    ) -> Result<QualityMetrics, DataProfilerError> {
        if data.is_empty() {
            return Ok(Self::default_metrics_for_empty_dataset(
                &requested_dimensions,
                self.thresholds.score_weights,
                self.timeliness_calculator().clock(),
            ));
        }

        let sample_size = Self::calculate_sample_size(data)?;
        let requested = &requested_dimensions;

        // Validate sample size for statistical reliability
        let validation = Self::validate_sample_size(sample_size, "general");
        if !validation.sufficient_sample {
            log::warn!(
                "Sample size ({}) is below recommended minimum ({}) for reliable statistics",
                validation.actual_sample_size,
                validation.min_sample_size
            );
        }

        // Completeness dimension
        let completeness = if Self::is_requested(requested, QualityDimension::Completeness) {
            let c = CompletenessCalculator::new(&self.thresholds)
                .with_row_completeness(self.row_completeness)
                .calculate(data, column_profiles, sample_size)?;
            Some(CompletenessMetrics {
                missing_values_ratio: c.missing_values_ratio,
                complete_records_ratio: c.complete_records_ratio,
                null_columns: c.null_columns,
                total_cells: c.total_cells,
                contributions: Some(c.contributions),
            })
        } else {
            None
        };

        // Consistency dimension
        let consistency = if Self::is_requested(requested, QualityDimension::Consistency) {
            let c = if let Some(tallies) = self.lexical_tallies.as_ref() {
                ConsistencyCalculator::calculate_from_tallies(tallies, column_profiles)
            } else {
                ConsistencyCalculator::calculate(data, column_profiles)?
            };
            Some(ConsistencyMetrics {
                data_type_consistency: c.data_type_consistency,
                format_violations: c.format_violations,
                encoding_issues: c.encoding_issues,
                values_checked: c.values_checked,
                contributions: Some(c.contributions),
            })
        } else {
            None
        };

        // Uniqueness dimension
        let uniqueness = if Self::is_requested(requested, QualityDimension::Uniqueness) {
            let uniqueness_total_rows = row_duplicates
                .filter(|summary| summary.rows_checked > 0)
                .map_or(sample_size, |summary| summary.rows_checked);
            let u = UniquenessCalculator::new(&self.thresholds)
                .with_row_ignore_columns(row_ignore_columns)
                .calculate_with_context(
                    data,
                    column_profiles,
                    uniqueness_total_rows,
                    &semantic_hints.identifier_columns,
                    row_duplicates,
                    false,
                )?;
            Some(UniquenessMetrics {
                duplicate_rows: u.duplicate_rows,
                key_uniqueness: u.key_uniqueness,
                high_cardinality_warning: u.high_cardinality_warning,
                rows_checked: u.rows_checked,
                key_column: u.key_column,
                key_values_checked: u.key_values_checked,
                duplicate_rows_approximate: u.duplicate_rows_approximate,
                duplicate_rows_exact_limit: u.duplicate_rows_exact_limit,
                contributions: Some(u.contributions),
            })
        } else {
            None
        };

        // Accuracy dimension
        let accuracy = if Self::is_requested(requested, QualityDimension::Accuracy) {
            let accuracy_calculator =
                AccuracyCalculator::new(&self.thresholds).with_validity(&self.validity);
            let a = if let Some(tallies) = self.lexical_tallies.as_ref() {
                accuracy_calculator.calculate_with_tallies(
                    data,
                    tallies,
                    column_profiles,
                    &semantic_hints.positive_columns,
                )?
            } else if semantic_hints.positive_columns.is_empty() {
                accuracy_calculator.calculate(data, column_profiles)?
            } else {
                accuracy_calculator.calculate_with_positive_columns(
                    data,
                    column_profiles,
                    &semantic_hints.positive_columns,
                )?
            };
            Some(AccuracyMetrics {
                outlier_ratio: a.outlier_ratio,
                outlier_values_checked: Some(a.outlier_values_checked),
                range_violations: a.range_violations,
                negative_values_in_positive: a.negative_values_in_positive,
                numeric_values_checked: a.numeric_values_checked,
                rule_values_checked: a.rule_values_checked,
                rule_violating_values: a.rule_violating_values,
                contributions: Some(a.contributions),
            })
        } else {
            None
        };

        // Timeliness dimension
        let timeliness = if Self::is_requested(requested, QualityDimension::Timeliness) {
            let temporal_columns =
                Self::effective_temporal_columns(column_profiles, semantic_hints);
            let calculator = self.timeliness_calculator();
            let t = if let Some(tallies) = self.timeliness_tallies.as_ref()
                && let Some(exact) = calculator.calculate_from_tallies(
                    tallies,
                    &temporal_columns,
                    &semantic_hints.temporal_columns,
                    &semantic_hints.temporal_pairs,
                    column_profiles,
                )? {
                exact
            } else {
                // Retained-value mode, or tallies without the requested
                // date window, temporal column, or row pairing.
                calculator.calculate_with_declared_and_coverage(
                    data,
                    &temporal_columns,
                    &semantic_hints.temporal_columns,
                    &semantic_hints.temporal_pairs,
                    column_profiles,
                    false,
                )?
            };
            Some(TimelinessMetrics {
                future_dates_count: t.future_dates_count,
                future_dates_survive_slash_order: t.future_dates_survive_slash_order,
                stale_data_ratio: t.stale_data_ratio,
                temporal_violations: t.temporal_violations,
                temporal_violations_survive_slash_order: t.temporal_violations_survive_slash_order,
                invalid_date_values: t.invalid_date_values,
                date_values_checked: t.date_values_checked,
                temporal_pairs_checked: t.temporal_pairs_checked,
                clock: Some(calculator.clock()),
                contributions: Some(t.contributions),
            })
        } else {
            None
        };

        let validity = if Self::is_requested(requested, QualityDimension::Validity) {
            let validity = self.calculate_validity(data, column_profiles);
            Some(ValidityMetrics {
                valid_values_ratio: validity.valid_values_ratio,
                invalid_values: validity.invalid_values,
                values_checked: validity.values_checked,
                contributions: Some(validity.contributions),
            })
        } else {
            None
        };

        let precision = if Self::is_requested(requested, QualityDimension::Precision) {
            let precision = if let Some(tallies) = self.lexical_tallies.as_ref() {
                PrecisionCalculator::calculate_from_tallies(tallies, column_profiles)
            } else {
                PrecisionCalculator::calculate(data, column_profiles)
            };
            Some(PrecisionMetrics {
                decimal_places_consistency: precision.decimal_places_consistency,
                inconsistent_precision_values: precision.inconsistent_precision_values,
                numeric_values_checked: precision.numeric_values_checked,
                contributions: Some(precision.contributions),
            })
        } else {
            None
        };

        Ok(QualityMetrics {
            completeness,
            consistency,
            uniqueness,
            accuracy,
            timeliness,
            validity,
            precision,
            low_sample_warning: !validation.sufficient_sample,
            score_weights: self.thresholds.score_weights,
        })
    }

    /// Create default metrics for empty dataset (only requested dimensions are populated).
    fn default_metrics_for_empty_dataset(
        requested: &Option<&[QualityDimension]>,
        score_weights: dataprof_core::QualityScoreWeights,
        clock: crate::quality::TimelinessClock,
    ) -> QualityMetrics {
        let is_req = |d| match requested {
            None => true,
            Some(dims) => dims.contains(&d),
        };

        QualityMetrics {
            completeness: if is_req(QualityDimension::Completeness) {
                Some(CompletenessMetrics {
                    missing_values_ratio: 0.0,
                    complete_records_ratio: 100.0,
                    null_columns: vec![],
                    total_cells: 0,
                    contributions: None,
                })
            } else {
                None
            },
            consistency: if is_req(QualityDimension::Consistency) {
                Some(ConsistencyMetrics {
                    data_type_consistency: 100.0,
                    format_violations: 0,
                    encoding_issues: 0,
                    values_checked: 0,
                    contributions: None,
                })
            } else {
                None
            },
            uniqueness: if is_req(QualityDimension::Uniqueness) {
                Some(UniquenessMetrics {
                    duplicate_rows: 0,
                    key_uniqueness: None,
                    high_cardinality_warning: false,
                    rows_checked: 0,
                    key_column: None,
                    key_values_checked: None,
                    duplicate_rows_approximate: false,
                    duplicate_rows_exact_limit: None,
                    contributions: None,
                })
            } else {
                None
            },
            accuracy: if is_req(QualityDimension::Accuracy) {
                Some(AccuracyMetrics {
                    outlier_ratio: 0.0,
                    outlier_values_checked: Some(0),
                    range_violations: 0,
                    negative_values_in_positive: 0,
                    numeric_values_checked: 0,
                    rule_values_checked: 0,
                    rule_violating_values: 0,
                    contributions: None,
                })
            } else {
                None
            },
            timeliness: if is_req(QualityDimension::Timeliness) {
                Some(TimelinessMetrics {
                    future_dates_count: 0,
                    future_dates_survive_slash_order: None,
                    stale_data_ratio: 0.0,
                    temporal_violations: 0,
                    temporal_violations_survive_slash_order: None,
                    invalid_date_values: 0,
                    date_values_checked: 0,
                    temporal_pairs_checked: 0,
                    clock: Some(clock),
                    contributions: None,
                })
            } else {
                None
            },
            validity: if is_req(QualityDimension::Validity) {
                Some(ValidityMetrics {
                    valid_values_ratio: 100.0,
                    invalid_values: 0,
                    values_checked: 0,
                    contributions: None,
                })
            } else {
                None
            },
            precision: if is_req(QualityDimension::Precision) {
                Some(PrecisionMetrics {
                    decimal_places_consistency: 100.0,
                    inconsistent_precision_values: 0,
                    numeric_values_checked: 0,
                    contributions: None,
                })
            } else {
                None
            },
            low_sample_warning: false,
            score_weights,
        }
    }

    fn bifurcated(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        requested_dimensions: Option<&[QualityDimension]>,
        semantic_hints: &SemanticHints,
        row_duplicates: Option<RowDuplicateSummary>,
        row_ignore_columns: &[String],
    ) -> Result<BifurcatedResult, DataProfilerError> {
        if data.is_empty() && column_profiles.is_empty() {
            return Ok(BifurcatedResult::metrics_only(
                Self::default_metrics_for_empty_dataset(
                    &requested_dimensions,
                    self.thresholds.score_weights,
                    self.timeliness_calculator().clock(),
                ),
            ));
        }

        let total_rows = column_profiles.first().map(|p| p.total_count).unwrap_or(0);
        let sample_rows = Self::calculate_sample_size(data).unwrap_or(0);
        let requested = &requested_dimensions;
        // One calculator, so the score bounds judge dates against the same
        // reference day as the score.
        let timeliness_calculator = self.timeliness_calculator();
        let temporal_columns = Self::effective_temporal_columns(column_profiles, semantic_hints);

        let mut exact_dimensions = Vec::new();
        let mut sampled_dimensions = Vec::new();

        // Phase A: Completeness from exact global counters
        let completeness = if Self::is_requested(requested, QualityDimension::Completeness) {
            let c = CompletenessCalculator::new(&self.thresholds)
                .with_row_completeness(self.row_completeness)
                .calculate_from_profiles(column_profiles)?;
            let metrics = CompletenessMetrics {
                missing_values_ratio: c.missing_values_ratio,
                complete_records_ratio: c.complete_records_ratio,
                null_columns: c.null_columns,
                total_cells: c.total_cells,
                contributions: Some(c.contributions),
            };
            if metrics.is_assessed() {
                exact_dimensions.push("completeness".to_string());
            }
            Some(metrics)
        } else {
            None
        };

        // Consistency: exact from full-stream lexical tallies when supplied
        // (#788 step 2), otherwise sampled from reservoir data.
        let consistency = if Self::is_requested(requested, QualityDimension::Consistency) {
            let (c, exact) = if let Some(tallies) = self.lexical_tallies.as_ref() {
                (
                    ConsistencyCalculator::calculate_from_tallies(tallies, column_profiles),
                    true,
                )
            } else {
                let c = if !data.is_empty() {
                    ConsistencyCalculator::calculate_with_coverage(data, column_profiles, true)?
                } else {
                    consistency::ConsistencyMetrics {
                        data_type_consistency: 100.0,
                        format_violations: 0,
                        encoding_issues: 0,
                        values_checked: 0,
                        contributions: Vec::new(),
                    }
                };
                (c, false)
            };
            let metrics = ConsistencyMetrics {
                data_type_consistency: c.data_type_consistency,
                format_violations: c.format_violations,
                encoding_issues: c.encoding_issues,
                values_checked: c.values_checked,
                contributions: Some(c.contributions),
            };
            if metrics.is_assessed() {
                if exact {
                    exact_dimensions.push("consistency".to_string());
                } else {
                    sampled_dimensions.push("consistency".to_string());
                }
            }
            Some(metrics)
        } else {
            None
        };

        let uniqueness = if Self::is_requested(requested, QualityDimension::Uniqueness) {
            let u = UniquenessCalculator::new(&self.thresholds)
                .with_row_ignore_columns(row_ignore_columns)
                .calculate_with_context(
                    data,
                    column_profiles,
                    total_rows,
                    &semantic_hints.identifier_columns,
                    row_duplicates,
                    true,
                )?;
            // Only claim provenance for components that carry signal:
            // key_uniqueness means nothing without an identified key column,
            // and the duplicate scan refuses misaligned per-column samples
            // (rows_checked == 0). Full-stream tracker counts are exact
            // until the distinct estimator spills to its HLL sketch, after
            // which they are flagged approximate and filed as non-exact.
            // Key uniqueness is the key column's distinct count over its
            // non-null values, so it is only as exact as that count: an
            // estimated count is filed as sampled, and the score says it
            // rests on an estimate rather than presenting one as a
            // measurement. A key with no value measured nothing.
            let metrics = UniquenessMetrics {
                duplicate_rows: u.duplicate_rows,
                key_uniqueness: u.key_uniqueness,
                high_cardinality_warning: u.high_cardinality_warning,
                rows_checked: u.rows_checked,
                key_column: u.key_column,
                key_values_checked: u.key_values_checked,
                duplicate_rows_approximate: u.duplicate_rows_approximate,
                duplicate_rows_exact_limit: u.duplicate_rows_exact_limit,
                contributions: Some(u.contributions),
            };
            if let Some(key) = metrics
                .key_column
                .as_deref()
                .filter(|_| metrics.key_measured())
            {
                let estimated = column_profiles
                    .iter()
                    .find(|profile| profile.name == key)
                    .is_some_and(|profile| profile.unique_count_is_approximate == Some(true));
                if estimated {
                    sampled_dimensions.push("key_uniqueness".to_string());
                } else {
                    exact_dimensions.push("key_uniqueness".to_string());
                }
            }
            if u.rows_checked > 0 {
                let from_tracker = row_duplicates.is_some_and(|s| s.rows_checked > 0);
                if from_tracker && !u.duplicate_rows_approximate {
                    exact_dimensions.push("duplicate_rows".to_string());
                } else {
                    sampled_dimensions.push("duplicate_rows".to_string());
                }
            }
            Some(metrics)
        } else {
            None
        };

        let accuracy = if Self::is_requested(requested, QualityDimension::Accuracy) {
            let accuracy_calculator =
                AccuracyCalculator::new(&self.thresholds).with_validity(&self.validity);
            let a = if let Some(tallies) = self.lexical_tallies.as_ref() {
                accuracy_calculator.calculate_with_tallies(
                    data,
                    tallies,
                    column_profiles,
                    &semantic_hints.positive_columns,
                )?
            } else if !data.is_empty() {
                accuracy_calculator.calculate_with_positive_columns_and_coverage(
                    data,
                    column_profiles,
                    &semantic_hints.positive_columns,
                    true,
                )?
            } else {
                accuracy::AccuracyMetrics {
                    outlier_ratio: 0.0,
                    range_violations: 0,
                    negative_values_in_positive: 0,
                    numeric_values_checked: 0,
                    rule_values_checked: 0,
                    rule_violating_values: 0,
                    outlier_values_checked: 0,
                    contributions: Vec::new(),
                }
            };
            // The lists record where accuracy's numbers came from, scored or
            // not. Range and sign rules are exact when tallies are supplied
            // (#788 step 3); the outlier fences are unscored diagnostics read
            // from the column sample, so a numeric column past the sample lists
            // accuracy as sampled on every route, rules or not. Whether that
            // sampling reaches the score is read from the contributions
            // (`QualityMetrics::component_samples_score`), so exact rules keep an
            // exact score.
            let rules_sampled = self.lexical_tallies.is_none() && a.rule_values_checked > 0;
            let outliers_sampled = self.outliers_past_sample(data, column_profiles);
            let metrics = AccuracyMetrics {
                outlier_ratio: a.outlier_ratio,
                outlier_values_checked: Some(a.outlier_values_checked),
                range_violations: a.range_violations,
                negative_values_in_positive: a.negative_values_in_positive,
                numeric_values_checked: a.numeric_values_checked,
                rule_values_checked: a.rule_values_checked,
                rule_violating_values: a.rule_violating_values,
                contributions: Some(a.contributions),
            };
            if rules_sampled || outliers_sampled {
                sampled_dimensions.push("accuracy".to_string());
            } else if metrics.is_assessed() {
                exact_dimensions.push("accuracy".to_string());
            }
            Some(metrics)
        } else {
            None
        };

        let timeliness = if Self::is_requested(requested, QualityDimension::Timeliness) {
            let exact = if let Some(tallies) = self.timeliness_tallies.as_ref() {
                timeliness_calculator.calculate_from_tallies(
                    tallies,
                    &temporal_columns,
                    &semantic_hints.temporal_columns,
                    &semantic_hints.temporal_pairs,
                    column_profiles,
                )?
            } else {
                None
            };
            // This includes pairs omitted by the wide-table tracker cap.
            let (t, is_exact) = if let Some(exact) = exact {
                (exact, true)
            } else {
                let t = if !data.is_empty() {
                    timeliness_calculator.calculate_with_declared_and_coverage(
                        data,
                        &temporal_columns,
                        &semantic_hints.temporal_columns,
                        &semantic_hints.temporal_pairs,
                        column_profiles,
                        true,
                    )?
                } else {
                    timeliness::TimelinessMetrics {
                        future_dates_count: 0,
                        future_dates_survive_slash_order: None,
                        stale_data_ratio: 0.0,
                        temporal_violations: 0,
                        temporal_violations_survive_slash_order: None,
                        invalid_date_values: 0,
                        date_values_checked: 0,
                        temporal_pairs_checked: 0,
                        valid_dates: 0,
                        stale_dates: 0,
                        temporal_column_pairs: 0,
                        compared_pairs: Vec::new(),
                        contributions: Vec::new(),
                    }
                };
                (t, false)
            };
            let metrics = TimelinessMetrics {
                future_dates_count: t.future_dates_count,
                future_dates_survive_slash_order: t.future_dates_survive_slash_order,
                stale_data_ratio: t.stale_data_ratio,
                temporal_violations: t.temporal_violations,
                temporal_violations_survive_slash_order: t.temporal_violations_survive_slash_order,
                invalid_date_values: t.invalid_date_values,
                date_values_checked: t.date_values_checked,
                temporal_pairs_checked: t.temporal_pairs_checked,
                clock: Some(timeliness_calculator.clock()),
                contributions: Some(t.contributions),
            };
            if metrics.is_assessed() {
                if is_exact {
                    exact_dimensions.push("timeliness".to_string());
                } else {
                    sampled_dimensions.push("timeliness".to_string());
                }
            }
            Some(metrics)
        } else {
            None
        };

        let validity = if Self::is_requested(requested, QualityDimension::Validity) {
            let validity = self.calculate_validity(data, column_profiles);
            let metrics = ValidityMetrics {
                valid_values_ratio: validity.valid_values_ratio,
                invalid_values: validity.invalid_values,
                values_checked: validity.values_checked,
                contributions: Some(validity.contributions),
            };
            if metrics.is_assessed() {
                let validity_sampled =
                    !self.use_scan_patterns && Self::validity_past_sample(data, column_profiles);
                if validity_sampled {
                    sampled_dimensions.push("validity".to_string());
                } else {
                    exact_dimensions.push("validity".to_string());
                }
            }
            Some(metrics)
        } else {
            None
        };

        let precision = if Self::is_requested(requested, QualityDimension::Precision) {
            let (precision, exact) = if let Some(tallies) = self.lexical_tallies.as_ref() {
                (
                    PrecisionCalculator::calculate_from_tallies(tallies, column_profiles),
                    true,
                )
            } else {
                (
                    PrecisionCalculator::calculate_with_coverage(data, column_profiles, true),
                    false,
                )
            };
            let metrics = PrecisionMetrics {
                decimal_places_consistency: precision.decimal_places_consistency,
                inconsistent_precision_values: precision.inconsistent_precision_values,
                numeric_values_checked: precision.numeric_values_checked,
                contributions: Some(precision.contributions),
            };
            if metrics.is_assessed() {
                if exact {
                    exact_dimensions.push("precision".to_string());
                } else {
                    sampled_dimensions.push("precision".to_string());
                }
            }
            Some(metrics)
        } else {
            None
        };

        // total_rows reflects the full stream — that's what the user cares about
        // for whether the quality metrics are reliable. Fall back to sample_rows
        // when total_rows is unknown (e.g. profile arrays mode).
        let reliability_sample = if total_rows > 0 {
            total_rows
        } else {
            sample_rows
        };
        let validation = Self::validate_sample_size(reliability_sample, "general");

        let metrics = QualityMetrics {
            completeness,
            consistency,
            uniqueness,
            accuracy,
            timeliness,
            validity,
            precision,
            low_sample_warning: !validation.sufficient_sample,
            score_weights: self.thresholds.score_weights,
        };
        let sampled_scores = bounds::score_bounds(
            &self.thresholds,
            &timeliness_calculator,
            data,
            column_profiles,
            semantic_hints,
            &temporal_columns,
            &metrics,
            &sampled_dimensions,
            row_duplicates,
            self.lexical_tallies.is_some(),
        )?;
        let (score_bounds, estimated_scores) = match sampled_scores {
            Some(scores) => (Some(scores.bounds), scores.estimates),
            None => (None, None),
        };

        Ok(BifurcatedResult {
            metrics,
            exact_dimensions,
            sampled_dimensions,
            sample_size: sample_rows,
            score_bounds,
            estimated_scores,
        })
    }

    /// Components whose measurement depends on retained sample values.
    ///
    /// Accuracy's outlier fences are unscored diagnostics (`scored: false`)
    /// read from the column sample: when a numeric column exceeds the sample
    /// capacity, accuracy is listed as sampled on every route, rules or not,
    /// and whether or not the sampled quartiles let the outlier test run, so
    /// uniform and streaming routes agree (#1422). Its range and sign rules
    /// stay exact from full-stream tallies, which the contributions record.
    /// Validity is sample-dependent only in retained-value mode.
    pub fn sample_dependent_components(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        metrics: &QualityMetrics,
    ) -> Vec<String> {
        let mut components = Vec::new();
        if metrics.accuracy.as_ref().is_some() && self.outliers_past_sample(data, column_profiles) {
            components.push("accuracy".to_string());
        }
        if metrics
            .validity
            .as_ref()
            .is_some_and(ValidityMetrics::is_assessed)
            && !self.use_scan_patterns
            && Self::validity_past_sample(data, column_profiles)
        {
            components.push("validity".to_string());
        }
        components
    }

    fn is_proven_constant_numeric(profile: &ColumnProfile) -> bool {
        if profile.unique_count == Some(1) && profile.unique_count_is_approximate != Some(true) {
            return true;
        }
        // An integer or decimal column holds its extrema exactly: two values
        // past 2^53 can round to one `f64` while the outlier test, which
        // reads them exactly, still sees a spread. Only a float column, whose
        // values are its `f64`s, is decided by the `f64` extrema.
        match &profile.stats {
            ColumnStats::Numeric(stats) => match &stats.exact {
                Some(exact) => exact.min == exact.max,
                None => stats.min.is_finite() && stats.min == stats.max,
            },
            _ => false,
        }
    }

    /// Whether a numeric column reaches past the column sample, or kept fewer
    /// values than it holds, making diagnostic outlier fences sample-dependent.
    ///
    /// A column proven constant over the full source (exact `unique_count == 1`
    /// or exact `min == max`) always has coinciding quartiles (`IQR == 0`), so
    /// the outlier test can never run on it on any route.
    fn outliers_past_sample(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
    ) -> bool {
        column_profiles.iter().any(|profile| {
            if !matches!(profile.data_type, DataType::Integer | DataType::Float) {
                return false;
            }
            if Self::is_proven_constant_numeric(profile) {
                return false;
            }
            let (non_null, sampled, population) = sample_coverage(data, profile);
            non_null >= self.thresholds.outlier_min_samples
                && (non_null > dataprof_core::COLUMN_SAMPLE_CAPACITY || sampled < population)
        })
    }

    fn calculate_validity(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
    ) -> validity::ValidityMetrics {
        if self.use_scan_patterns
            && let Some(tallies) = &self.lexical_tallies
        {
            ValidityCalculator::calculate_from_tallies(
                tallies,
                column_profiles,
                self.pattern_locale,
            )
        } else {
            ValidityCalculator::calculate(data, column_profiles)
        }
    }

    /// Whether a retained-value column with a dominant pattern reaches past the column
    /// sample, or kept fewer values than it holds.
    fn validity_past_sample(
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
    ) -> bool {
        column_profiles.iter().any(|profile| {
            if !ValidityCalculator::has_dominant_pattern(profile) {
                return false;
            }
            let (non_null, sampled, population) = sample_coverage(data, profile);
            non_null > 0
                && (non_null > dataprof_core::COLUMN_SAMPLE_CAPACITY || sampled < population)
        })
    }

    /// Score bounds, and the estimates that replace pooled scores, for an
    /// assessment whose `sampled` components are estimates although `data`
    /// holds every row: the uniform path's estimated duplicate-row or key
    /// count (#1292). These are the bounds the bifurcated path attaches, so
    /// retaining every row loses no decision the estimator bounds can make.
    /// `(None, None)` when nothing is sampled.
    #[allow(clippy::type_complexity)]
    pub fn score_bounds_for(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        semantic_hints: &SemanticHints,
        metrics: &QualityMetrics,
        sampled: &[String],
        row_duplicates: Option<RowDuplicateSummary>,
    ) -> Result<
        (
            Option<crate::quality::ScoreBounds>,
            Option<crate::quality::QualityScores>,
        ),
        DataProfilerError,
    > {
        let timeliness_calculator = self.timeliness_calculator();
        let temporal_columns = Self::effective_temporal_columns(column_profiles, semantic_hints);
        Ok(
            match bounds::score_bounds(
                &self.thresholds,
                &timeliness_calculator,
                data,
                column_profiles,
                semantic_hints,
                &temporal_columns,
                metrics,
                sampled,
                row_duplicates,
                self.lexical_tallies.is_some(),
            )? {
                Some(scores) => (Some(scores.bounds), scores.estimates),
                None => (None, None),
            },
        )
    }

    /// Calculate sample size across data column arrays (using max inner length heuristic)
    fn calculate_sample_size(
        data: &HashMap<String, Vec<String>>,
    ) -> Result<usize, DataProfilerError> {
        data.values().map(|v| v.len()).max().ok_or_else(|| {
            DataProfilerError::MetricsCalculationError {
                message: "No data columns found".to_string(),
            }
        })
    }
}

/// Quality metrics with optional bifurcated provenance.
///
/// [`MetricsMode::Uniform`] returns only `metrics`. Both dimension lists are
/// empty, `sample_size` is zero, and `score_bounds` and `estimated_scores` are
/// `None`. The report assembler determines uniform confidence and bounds
/// separately because the caller can override confidence.
///
/// Only the calculator builds one, and later releases add fields.
#[non_exhaustive]
pub struct BifurcatedResult {
    /// The computed quality metrics
    pub metrics: QualityMetrics,
    /// Dimensions computed from exact full-stream counters (e.g., "completeness", "consistency", "key_uniqueness")
    pub exact_dimensions: Vec<String>,
    /// Dimensions computed from the bounded reservoir sample or estimator (e.g., "accuracy", "validity")
    pub sampled_dimensions: Vec<String>,
    /// Number of sample rows used for Phase B dimensions
    pub sample_size: usize,
    /// Where the scores over every scanned row lie, when some dimension was sampled.
    pub score_bounds: Option<crate::quality::ScoreBounds>,
    /// The scores to report in place of the ones `metrics` gives, when a
    /// sampled dimension's score pooled over the sample differs from its
    /// estimate over every scanned row: each column's sampled counts weigh
    /// as many values as the column holds, not as many as its sample kept
    /// (#1293). `None` when no sample left a column out.
    pub estimated_scores: Option<crate::quality::QualityScores>,
}

impl BifurcatedResult {
    fn metrics_only(metrics: QualityMetrics) -> Self {
        Self {
            metrics,
            exact_dimensions: vec![],
            sampled_dimensions: vec![],
            sample_size: 0,
            score_bounds: None,
            estimated_scores: None,
        }
    }
}

/// A column's non-null count, the values the sample kept for it, and the
/// population those values stand for.
fn sample_coverage(
    data: &HashMap<String, Vec<String>>,
    profile: &ColumnProfile,
) -> (usize, usize, usize) {
    let sampled = data.get(&profile.name).map_or(0, Vec::len);
    let non_null = profile.total_count.saturating_sub(profile.null_count);
    let population = if sampled <= non_null {
        non_null
    } else {
        profile.total_count.max(sampled)
    };
    (non_null, sampled, population)
}

#[cfg(test)]
mod tests {
    use super::testing::string_profile;
    use super::*;
    use crate::types::DataType;
    use dataprof_core::QualityScoreWeights;

    #[test]
    fn both_modes_leave_ignored_columns_out_of_the_retained_duplicate_scan() {
        let values = |values: [&str; 2]| values.map(str::to_string).to_vec();
        let data = HashMap::from([
            ("id".to_string(), values(["1", "1"])),
            ("load".to_string(), values(["a", "b"])),
        ]);
        let profiles = ["id", "load"].map(|name| {
            let mut profile = ColumnProfile::new(name, DataType::String, 2, 0);
            profile.patterns = Some(vec![]);
            profile
        });
        let ignored = ["load".to_string()];
        for mode in [MetricsMode::Uniform, MetricsMode::Bifurcated] {
            let duplicates = |ignored| {
                let request = MetricsRequest::default()
                    .with_mode(mode)
                    .with_dimensions(Some(&[QualityDimension::Uniqueness]))
                    .with_row_ignore_columns(ignored);
                MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                    .calculate(&data, &profiles, request)
                    .unwrap()
                    .metrics
                    .uniqueness
                    .unwrap()
                    .duplicate_rows
            };
            assert_eq!((duplicates(&[]), duplicates(&ignored)), (0, 1), "{mode:?}");
        }
    }

    #[test]
    fn comprehensive_metrics_use_tracker_rows_for_cardinality_ratio() {
        let data = HashMap::from([(
            "city".to_string(),
            vec!["Rome".to_string(), "Milan".to_string()],
        )]);
        let mut city = ColumnProfile::new("city", DataType::String, 1_000, 0);
        city.unique_count = Some(100);
        city.unique_count_is_approximate = Some(false);
        city.patterns = Some(vec![]);
        let profiles = vec![city];
        let requested = [QualityDimension::Uniqueness];

        let metrics =
            MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                .calculate(
                    &data,
                    &profiles,
                    MetricsRequest::default()
                        .with_dimensions(Some(&requested))
                        .with_row_duplicates(Some(RowDuplicateSummary {
                            duplicate_rows: 0,
                            rows_checked: 1_000,
                            approximate: false,
                            exact_limit: crate::EXACT_CARDINALITY_THRESHOLD,
                            max_duplicate_rows: 0,
                        })),
                )
                .expect("quality metrics")
                .metrics;

        assert!(
            !metrics
                .uniqueness
                .expect("uniqueness metrics")
                .high_cardinality_warning,
            "100 distinct values out of 1,000 rows is not high cardinality"
        );
    }

    #[test]
    fn an_estimated_key_count_is_filed_as_sampled() {
        let key = |approximate: bool| {
            let mut profile = ColumnProfile::new("order_id", DataType::String, 5_000_000, 0);
            profile.unique_count = Some(4_990_000);
            profile.unique_count_is_approximate = Some(approximate);
            profile.patterns = Some(vec![]);
            profile
        };
        let data = HashMap::from([("order_id".to_string(), vec!["A-1".to_string()])]);
        let requested = [QualityDimension::Uniqueness];

        for (approximate, filed_as_sampled) in [(true, true), (false, false)] {
            let result =
                MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                    .calculate(
                        &data,
                        &[key(approximate)],
                        MetricsRequest::default()
                            .with_mode(MetricsMode::Bifurcated)
                            .with_dimensions(Some(&requested))
                            .with_hints(&SemanticHints::new(
                                Vec::new(),
                                vec!["order_id".to_string()],
                            )),
                    )
                    .expect("quality metrics");
            assert_eq!(
                result
                    .sampled_dimensions
                    .contains(&"key_uniqueness".to_string()),
                filed_as_sampled,
                "approximate key count: {approximate}"
            );
            assert_eq!(
                result
                    .exact_dimensions
                    .contains(&"key_uniqueness".to_string()),
                !filed_as_sampled
            );
        }
    }

    #[test]
    fn a_key_holding_no_value_claims_no_provenance() {
        // The key was identified but every value was null: it measured
        // nothing, so neither list may say how it was measured (#1005).
        let mut key = string_profile("order_id", 5_000, 5_000);
        key.unique_count = Some(0);
        key.unique_count_is_approximate = Some(false);
        let result =
            MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                .calculate(
                    &HashMap::from([("order_id".to_string(), vec![])]),
                    &[key],
                    MetricsRequest::default()
                        .with_mode(MetricsMode::Bifurcated)
                        .with_dimensions(Some(&[QualityDimension::Uniqueness]))
                        .with_hints(&SemanticHints::new(
                            Vec::new(),
                            vec!["order_id".to_string()],
                        )),
                )
                .expect("quality metrics");
        let uniqueness = result.metrics.uniqueness.expect("uniqueness metrics");
        assert_eq!(uniqueness.key_column.as_deref(), Some("order_id"));
        assert_eq!(uniqueness.key_values_checked, Some(0));
        assert_eq!(uniqueness.key_uniqueness, None);
        let label = "key_uniqueness".to_string();
        assert!(!result.exact_dimensions.contains(&label));
        assert!(!result.sampled_dimensions.contains(&label));
    }

    #[test]
    fn calculator_copies_custom_score_weights_into_metrics() {
        let weights = QualityScoreWeights {
            completeness: 1.0,
            consistency: 0.0,
            uniqueness: 0.0,
            accuracy: 0.0,
            timeliness: 0.0,
            validity: 0.0,
            precision: 0.0,
        };
        let config = IsoQualityConfig {
            score_weights: weights,
            ..IsoQualityConfig::default()
        };
        let data = HashMap::from([("value".to_string(), vec!["x".to_string()])]);
        let mut value_profile = ColumnProfile::new("value", DataType::String, 1, 0);
        value_profile.unique_count = Some(1);
        value_profile.unique_count_is_approximate = Some(false);
        value_profile.patterns = Some(vec![]);
        let profiles = vec![value_profile];

        let metrics = MetricsCalculator::for_retained_values(config, None, None)
            .calculate(&data, &profiles, MetricsRequest::default())
            .expect("quality metrics")
            .metrics;

        assert_eq!(metrics.score_weights, weights);
    }

    #[test]
    fn unrequested_completeness_remains_absent() {
        let data = HashMap::from([("value".to_string(), vec!["x".to_string()])]);
        let profiles = vec![string_profile("value", 1, 0)];
        let requested = [QualityDimension::Consistency];

        let metrics =
            MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                .calculate(
                    &data,
                    &profiles,
                    MetricsRequest::default().with_dimensions(Some(&requested)),
                )
                .expect("quality metrics")
                .metrics;

        assert!(
            metrics.completeness.is_none(),
            "an unrequested dimension must remain absent rather than looking computed"
        );
        assert!(
            metrics.consistency.is_some(),
            "the requested dimension should still be computed"
        );
    }

    #[test]
    fn empty_bifurcated_sample_keeps_new_dimensions_neutral_and_unassessed() {
        let mut amount = ColumnProfile::new("amount", DataType::Float, 100, 0);
        amount.unique_count = Some(10);
        amount.unique_count_is_approximate = Some(false);
        amount.patterns = Some(vec![]);
        let profiles = vec![amount];
        let requested = [QualityDimension::Validity, QualityDimension::Precision];

        let result =
            MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                .calculate(
                    &HashMap::new(),
                    &profiles,
                    MetricsRequest::default()
                        .with_mode(MetricsMode::Bifurcated)
                        .with_dimensions(Some(&requested)),
                )
                .expect("bifurcated quality metrics");
        let validity = result.metrics.validity.as_ref().expect("validity metrics");
        let precision = result
            .metrics
            .precision
            .as_ref()
            .expect("precision metrics");

        assert_eq!(validity.valid_values_ratio, 100.0);
        assert_eq!(validity.invalid_values, 0);
        assert_eq!(validity.values_checked, 0);
        assert_eq!(precision.decimal_places_consistency, 100.0);
        assert_eq!(precision.inconsistent_precision_values, 0);
        assert_eq!(precision.numeric_values_checked, 0);
        assert!(result.metrics.assessed_dimensions().is_empty());
    }

    #[test]
    fn scan_validity_counts_values_outside_the_sample_and_is_exact() {
        let sample = vec!["a@example.com".to_string()];
        let mut profile = string_profile("email", 12_001, 0);
        profile.patterns = Some(crate::detect_patterns(&sample, None));
        let data = HashMap::from([("email".to_string(), sample)]);
        let profiles = [profile];
        let mut tally = LexicalTally::new();
        for _ in 0..12_000 {
            tally.record("a@example.com");
        }
        tally.record("undeliverable");
        let timeliness = TimelinessTallies {
            columns: HashMap::new(),
            pairs: HashMap::new(),
            clock_mode: TimelinessClockMode::Rolling,
            window: crate::stats::datetime::TimelinessWindow::new(
                chrono::Utc::now().date_naive(),
                IsoQualityConfig::default().max_data_age_years,
            ),
        };
        let calculator =
            MetricsCalculator::new(HashMap::from([("email".to_string(), tally)]), timeliness);
        let requested = [QualityDimension::Validity];
        let result = calculator
            .calculate(
                &data,
                &profiles,
                MetricsRequest::default()
                    .with_mode(MetricsMode::Bifurcated)
                    .with_dimensions(Some(&requested)),
            )
            .unwrap();

        let validity = result.metrics.validity.as_ref().unwrap();
        assert_eq!(validity.values_checked, 12_001);
        assert_eq!(validity.invalid_values, 1);
        assert_eq!(result.exact_dimensions, ["validity"]);
        assert!(result.sampled_dimensions.is_empty());
        assert!(result.score_bounds.is_none());

        let comprehensive = calculator
            .calculate(
                &data,
                &profiles,
                MetricsRequest::default().with_dimensions(Some(&requested)),
            )
            .unwrap()
            .metrics;
        assert_eq!(comprehensive.validity.as_ref().unwrap().invalid_values, 1);
        assert!(
            calculator
                .sample_dependent_components(&data, &profiles, &comprehensive)
                .is_empty()
        );
    }

    #[test]
    fn a_caller_fixed_reference_date_overrides_the_tallied_clock_mode() {
        // The engine opened its tallies on a rolling clock that read the same
        // date the caller then fixed: the report must say the date was fixed.
        let day = chrono::NaiveDate::from_ymd_opt(2024, 6, 1).unwrap();
        let tallies = TimelinessTallies {
            columns: HashMap::new(),
            pairs: HashMap::new(),
            clock_mode: TimelinessClockMode::Rolling,
            window: crate::stats::datetime::TimelinessWindow::new(day, 5.0),
        };
        let fixed =
            MetricsCalculator::new(HashMap::new(), tallies.clone()).with_reference_date(Some(day));
        assert_eq!(
            fixed.timeliness_calculator().clock().mode,
            TimelinessClockMode::Fixed
        );
        let rolling = MetricsCalculator::new(HashMap::new(), tallies);
        assert_eq!(
            rolling.timeliness_calculator().clock().mode,
            TimelinessClockMode::Rolling
        );
    }
}
