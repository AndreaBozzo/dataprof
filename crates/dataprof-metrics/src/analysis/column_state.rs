//! Unified per-column profiling state (`ColumnState`).
//!
//! Owns the frozen per-column plan, counters, lexical tally, numeric and date
//! accumulators, canonical fingerprint, text-length evidence and retention
//! policy (`Bounded` streaming or `Materialized` full-slice). Its public
//! operations are [`ColumnState::bind`], [`ColumnState::observe_cell`],
//! [`ColumnState::try_merge`] / [`ColumnState::merge`], and
//! [`ColumnState::finish`] / [`ColumnState::finish_profile`].

use std::fmt;

use dataprof_core::ingested::{CellKind, IngestedCell};
use dataprof_core::{
    AnalysisOptions, ColumnNullMatcher, ColumnProfile, DataProfilerError, DataType, Locale,
    NativeType, char_len,
};

use crate::analysis::inference::LexicalTally;
use crate::analysis::profile_builder::{
    ColumnProfileView, ExactNumericAggregates, SampleSlice, TextLengths, build_column_profile,
};
use crate::stats::canonical_value::ColumnFingerprint;
use crate::stats::{
    COLUMN_SAMPLE_CAPACITY, CardinalityEstimator, DateTimeAccumulator, DualDate,
    NumericAccumulator, ParsedNumber, StreamReservoirSampler, TextLengthStats, TimelinessWindow,
    ValueCountsAccumulator,
};

/// Retention policy for a [`ColumnState`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ColumnRetention {
    /// Bounded-memory streaming retention: a seeded reservoir paired with a
    /// [`CardinalityEstimator`].
    Bounded {
        sample_capacity: usize,
        distinct_exact_limit: Option<usize>,
    },
    /// Full-slice materialized retention: the caller owns or borrows the
    /// present values and supplies them at finish, where distinct counting and
    /// full-slice statistics run.
    Materialized {
        skip_distinct: bool,
        distinct_exact_limit: Option<usize>,
    },
}

impl ColumnRetention {
    /// Default bounded streaming retention with [`COLUMN_SAMPLE_CAPACITY`].
    pub fn bounded(distinct_exact_limit: Option<usize>) -> Self {
        Self::Bounded {
            sample_capacity: COLUMN_SAMPLE_CAPACITY,
            distinct_exact_limit,
        }
    }

    /// Materialized retention that counts distinct values at finish.
    pub fn materialized(distinct_exact_limit: Option<usize>) -> Self {
        Self::Materialized {
            skip_distinct: false,
            distinct_exact_limit,
        }
    }

    /// Materialized retention that skips distinct counting (fast mode).
    pub fn materialized_without_distinct() -> Self {
        Self::Materialized {
            skip_distinct: true,
            distinct_exact_limit: None,
        }
    }
}

/// Frozen per-column configuration decided at [`ColumnState::bind`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ColumnPlan {
    pub name: String,
    pub declared_type: Option<DataType>,
    pub native_type: Option<NativeType>,
    /// The logical type the values are read in, unit included, so a merge
    /// refuses seconds beside milliseconds. Never reported: `native_type` is
    /// what the source declared.
    pub value_type: Option<String>,
    pub decimal_values: bool,
    pub float32_values: bool,
    pub encoded_bytes: bool,
    pub matcher: ColumnNullMatcher,
    pub include_statistics: bool,
    pub include_patterns: bool,
    pub include_value_quality: bool,
    /// Record pattern tallies even when `include_patterns` is false, so
    /// withholding outputs can decide whole-column sensitivity (#1711).
    pub(crate) track_sensitivity: bool,
    pub locale: Option<Locale>,
    pub identifier: bool,
    pub timeliness_window: Option<TimelinessWindow>,
    pub retention: ColumnRetention,
    pub value_counts_limit: Option<usize>,
    pub value_bounds: Option<dataprof_core::ValueBounds>,
}

impl ColumnPlan {
    /// Default bounded text plan with all packs enabled and default null matching.
    pub fn for_text(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            declared_type: None,
            native_type: None,
            value_type: None,
            decimal_values: false,
            float32_values: false,
            encoded_bytes: false,
            matcher: ColumnNullMatcher::default(),
            include_statistics: true,
            include_patterns: true,
            include_value_quality: true,
            track_sensitivity: false,
            locale: None,
            identifier: false,
            timeliness_window: None,
            retention: ColumnRetention::bounded(None),
            value_counts_limit: None,
            value_bounds: None,
        }
    }

    /// Freeze a text plan from [`AnalysisOptions`] and an optional resolved
    /// [`TimelinessWindow`].
    pub fn from_options(
        name: impl Into<String>,
        options: &AnalysisOptions,
        timeliness_window: Option<TimelinessWindow>,
    ) -> Self {
        let name = name.into();
        let quality = options.include_quality();
        Self {
            matcher: options.null_values().for_column(&name).clone(),
            include_statistics: options.include_statistics(),
            include_patterns: options.include_patterns(),
            include_value_quality: quality || !options.semantic_hints().positive_columns.is_empty(),
            track_sensitivity: options.needs_sensitivity_check(&name),
            locale: options.locale(),
            identifier: options.semantic_hints().is_identifier_column(&name),
            retention: ColumnRetention::bounded(options.unique_count_exact_limit(&name)),
            value_counts_limit: options.value_counts_limit(&name),
            value_bounds: options.value_bounds().get(&name).copied(),
            timeliness_window,
            declared_type: None,
            native_type: None,
            value_type: None,
            decimal_values: false,
            float32_values: false,
            encoded_bytes: false,
            name,
        }
    }

    pub fn with_retention(mut self, retention: ColumnRetention) -> Self {
        self.retention = retention;
        self
    }

    pub fn with_value_bounds(mut self, bounds: Option<dataprof_core::ValueBounds>) -> Self {
        self.value_bounds = bounds;
        self
    }

    pub fn with_value_counts_limit(mut self, limit: Option<usize>) -> Self {
        self.value_counts_limit = limit;
        self
    }

    pub fn with_declared_type(mut self, declared_type: Option<DataType>) -> Self {
        self.declared_type = declared_type;
        self
    }

    pub fn with_native_type(mut self, native_type: Option<NativeType>) -> Self {
        self.native_type = native_type;
        self
    }

    pub fn with_value_type(mut self, value_type: Option<String>) -> Self {
        self.value_type = value_type;
        self
    }

    pub fn with_decimal_values(mut self, decimal_values: bool) -> Self {
        self.decimal_values = decimal_values;
        self
    }

    pub(crate) fn with_float32_values(mut self, float32_values: bool) -> Self {
        self.float32_values = float32_values;
        self
    }

    pub fn with_encoded_bytes(mut self, encoded_bytes: bool) -> Self {
        self.encoded_bytes = encoded_bytes;
        self
    }

    pub fn with_matcher(mut self, matcher: ColumnNullMatcher) -> Self {
        self.matcher = matcher;
        self
    }

    pub fn with_packs(mut self, statistics: bool, patterns: bool, value_quality: bool) -> Self {
        self.include_statistics = statistics;
        self.include_patterns = patterns;
        self.include_value_quality = value_quality;
        self
    }

    #[doc(hidden)]
    pub fn with_track_sensitivity(mut self, track_sensitivity: bool) -> Self {
        self.track_sensitivity = track_sensitivity;
        self
    }

    /// Whether an output that withholds sensitive values reads this column.
    #[inline]
    fn decides_sensitivity(&self) -> bool {
        !self.encoded_bytes
            && (self.track_sensitivity
                || self.value_counts_limit.is_some()
                || self.value_bounds.is_some())
    }

    #[inline]
    fn record_patterns(&self) -> bool {
        (self.include_patterns && !self.encoded_bytes) || self.decides_sensitivity()
    }

    pub fn with_locale(mut self, locale: Option<Locale>) -> Self {
        self.locale = locale;
        self
    }

    pub fn with_identifier(mut self, identifier: bool) -> Self {
        self.identifier = identifier;
        self
    }

    pub fn with_timeliness_window(mut self, timeliness_window: Option<TimelinessWindow>) -> Self {
        self.timeliness_window = timeliness_window;
        self
    }

    fn validate_merge_compatible(&self, other: &Self) -> Result<(), ColumnStateMergeError> {
        if self.matcher != other.matcher {
            return Err(ColumnStateMergeError::IncompatibleNullMatcher);
        }
        if self.name != other.name {
            return Err(ColumnStateMergeError::IncompatiblePlan { field: "name" });
        }
        if self.declared_type != other.declared_type {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "declared_type",
            });
        }
        if self.native_type != other.native_type {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "native_type",
            });
        }
        if self.value_type != other.value_type {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "value_type",
            });
        }
        if self.decimal_values != other.decimal_values {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "decimal_values",
            });
        }
        if self.float32_values != other.float32_values {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "float32_values",
            });
        }
        if self.encoded_bytes != other.encoded_bytes {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "encoded_bytes",
            });
        }
        if self.include_statistics != other.include_statistics {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "include_statistics",
            });
        }
        if self.include_patterns != other.include_patterns {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "include_patterns",
            });
        }
        if self.include_value_quality != other.include_value_quality {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "include_value_quality",
            });
        }
        // The flag changes nothing in a plan that decides for another reason.
        if self.decides_sensitivity() != other.decides_sensitivity() {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "track_sensitivity",
            });
        }
        if self.locale != other.locale {
            return Err(ColumnStateMergeError::IncompatiblePlan { field: "locale" });
        }
        if self.identifier != other.identifier {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "identifier",
            });
        }
        if self.timeliness_window != other.timeliness_window {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "timeliness_window",
            });
        }
        if self.retention != other.retention {
            return Err(ColumnStateMergeError::IncompatiblePlan { field: "retention" });
        }
        if self.value_bounds != other.value_bounds {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "value_bounds",
            });
        }
        if self.value_counts_limit != other.value_counts_limit {
            return Err(ColumnStateMergeError::IncompatiblePlan {
                field: "value_counts_limit",
            });
        }
        Ok(())
    }
}

/// Single authoritative set of per-column cell counters.
///
/// `count` and `null_count` are public for read-only compatibility through
/// `Deref` on `StreamingStatistics`; there is no second copy of any counter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ColumnCounters {
    pub count: usize,
    pub null_count: usize,
    missing_count: usize,
    container_count: usize,
}

impl ColumnCounters {
    /// Cells that arrived present at ingestion (including present empty strings
    /// and text null markers).
    #[inline]
    pub fn present_count(&self) -> usize {
        self.count.saturating_sub(self.missing_count)
    }

    /// Cells that survived null-vocabulary classification.
    #[inline]
    fn effective_present_count(&self) -> usize {
        self.count.saturating_sub(self.null_count)
    }

    /// True when every effective non-null cell observed was a container.
    #[inline]
    fn is_pure_container(&self) -> bool {
        self.container_count > 0 && self.container_count == self.effective_present_count()
    }
}

/// Result of classifying and observing one cell in [`ColumnState::observe_cell`].
///
/// Returned so row-level consumers (row signatures, completeness, composite
/// keys, temporal pairs) reuse the single classification and date parse
/// without repeating either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct CellObservation<'a> {
    pub present: Option<&'a str>,
    pub parsed_date: Option<DualDate>,
}

/// Failure when validating or combining two [`ColumnState`] values.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ColumnStateMergeError {
    IncompatibleNullMatcher,
    IncompatiblePlan { field: &'static str },
    CounterOverflow,
}

impl fmt::Display for ColumnStateMergeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IncompatibleNullMatcher => write!(f, "cannot merge different null vocabularies"),
            Self::IncompatiblePlan { field } => {
                write!(f, "cannot merge column states with different {field}")
            }
            Self::CounterOverflow => write!(f, "column counter overflow while merging states"),
        }
    }
}

impl std::error::Error for ColumnStateMergeError {}

/// Outputs moved out of a consumed [`ColumnState::finish`].
#[derive(Debug)]
#[non_exhaustive]
pub struct FinishedColumn {
    pub profile: ColumnProfile,
    pub samples: Vec<String>,
    pub lexical: LexicalTally,
    pub dates: DateTimeAccumulator,
}

#[derive(Debug, Clone)]
enum RetentionState {
    Bounded {
        sampler: StreamReservoirSampler,
        distinct: CardinalityEstimator,
        limit_requested: bool,
    },
    Materialized {
        skip_distinct: bool,
        distinct_exact_limit: Option<usize>,
    },
}

// The final statistics decide which ordering the gate uses. Keep both
// until then, even when a partition looks entirely integral.
#[derive(Debug, Clone, Default)]
struct BoundCounts {
    exact: [usize; 2],
    rounded: [usize; 2],
}

impl BoundCounts {
    fn observe(&mut self, number: ParsedNumber, (min, max): dataprof_core::ValueBounds) {
        let raw = number.to_f64();
        let shown = dataprof_core::serde_helpers::settled_rounded_4(raw);
        for (i, bound) in [min, max].into_iter().enumerate() {
            let Some(bound) = bound else { continue };
            // Both zeros are one bound, so take the value's own sign: only a
            // decimal too small for a float still differs from it.
            let zero = raw == 0.0 && bound == 0.0;
            let order = number.value_cmp(ParsedNumber::Float(if zero { raw } else { bound }));
            self.exact[i] += usize::from(if i == 0 { order.is_lt() } else { order.is_gt() });
            self.rounded[i] += usize::from(if i == 0 { shown < bound } else { shown > bound });
        }
    }
}

/// Per-column accumulator shared across bounded streaming and materialized paths.
#[derive(Debug, Clone)]
pub struct ColumnState {
    pub(crate) plan: ColumnPlan,
    counters: ColumnCounters,
    pub(crate) fingerprint: ColumnFingerprint,
    numeric: NumericAccumulator,
    retention: RetentionState,
    text_lengths: TextLengthStats,
    dates: DateTimeAccumulator,
    lexical: LexicalTally,
    value_counts: Option<ValueCountsAccumulator>,
    bound_counts: Option<Box<BoundCounts>>,
}

impl ColumnState {
    fn count_against_bounds(&mut self, number: ParsedNumber) {
        if let (Some(counts), Some(bounds)) = (&mut self.bound_counts, self.plan.value_bounds) {
            counts.observe(number, bounds);
        }
    }

    fn attach_bounds(&self, mut profile: ColumnProfile, sensitive: bool) -> ColumnProfile {
        if !sensitive
            && let (Some(bounds), Some(counts), dataprof_core::ColumnStats::Numeric(stats)) =
                (self.plan.value_bounds, &self.bound_counts, &profile.stats)
        {
            let [below_min, above_max] = if stats.exact.is_some() {
                counts.exact
            } else {
                counts.rounded
            };
            profile.value_bounds = Some(dataprof_core::ColumnValueBounds::new(
                bounds, below_min, above_max,
            ));
        }
        profile
    }

    /// Highest-confidence sensitive pattern matched over every value scanned
    /// for this column, using the same predicate as the `sensitive_pattern`
    /// finding (#1711). Returns `None` for binary and pure-container columns.
    pub fn sensitive_pattern(&self, locale: Option<Locale>) -> Option<String> {
        if self.plan.encoded_bytes
            || self.counters.is_pure_container()
            || self.plan.declared_type == Some(DataType::Nested)
        {
            return None;
        }
        self.lexical.sensitive_pattern(locale)
    }

    /// Freeze `plan` and allocate accumulators for a new column.
    pub fn bind(plan: ColumnPlan) -> Self {
        let retention = match plan.retention {
            ColumnRetention::Bounded {
                sample_capacity,
                distinct_exact_limit,
            } => RetentionState::Bounded {
                sampler: StreamReservoirSampler::new(sample_capacity),
                distinct: CardinalityEstimator::with_exact_limit(distinct_exact_limit),
                limit_requested: distinct_exact_limit.is_some(),
            },
            ColumnRetention::Materialized {
                skip_distinct,
                distinct_exact_limit,
            } => RetentionState::Materialized {
                skip_distinct,
                distinct_exact_limit,
            },
        };
        let dates = match plan.timeliness_window {
            Some(window) => DateTimeAccumulator::with_timeliness_window(window),
            None => DateTimeAccumulator::new(),
        };
        let mut fingerprint = ColumnFingerprint::default();
        let mut value_counts = plan.value_counts_limit.map(ValueCountsAccumulator::new);
        if plan.declared_type == Some(DataType::Nested) {
            fingerprint.withhold();
            if let Some(vc) = &mut value_counts {
                vc.mark_unsupported();
            }
        }
        Self {
            counters: ColumnCounters::default(),
            fingerprint,
            bound_counts: plan.value_bounds.map(|_| Box::default()),
            plan,
            numeric: NumericAccumulator::new(),
            retention,
            text_lengths: TextLengthStats::new(),
            dates,
            lexical: LexicalTally::new(),
            value_counts,
        }
    }

    /// Bind a column discovered after `prior_rows` records have already passed,
    /// padding those earlier rows as source-missing nulls.
    pub fn bind_with_missing(plan: ColumnPlan, prior_rows: usize) -> Self {
        let mut state = Self::bind(plan);
        state.pad_missing(prior_rows);
        state
    }

    /// Pad this column with `rows` source-missing nulls (e.g. rows read before
    /// a late JSON key appeared, or rows from a partition that lacked this column).
    pub fn pad_missing(&mut self, rows: usize) {
        self.counters.count += rows;
        self.counters.null_count += rows;
        self.counters.missing_count += rows;
    }

    /// Classify `cell` once with the frozen matcher, update all applicable
    /// accumulators, and return the effective presence and parsed date for
    /// row-level consumers.
    #[inline]
    pub fn observe_cell<'a>(&mut self, cell: IngestedCell<'a>) -> CellObservation<'a> {
        let present = self.plan.matcher.as_present(cell);
        let parsed_date = self.observe_classified(cell, present);
        CellObservation {
            present,
            parsed_date,
        }
    }

    /// Convenience wrapper for present untyped text values.
    #[inline]
    pub fn observe_value<'a>(&mut self, value: &'a str) -> CellObservation<'a> {
        self.observe_cell(IngestedCell::present_text(value))
    }

    /// Observe one effective non-null text cell whose null classification has
    /// already been applied (e.g. a valid slot of a batch-classified Arrow
    /// string array), without re-running the column's null matcher (#886).
    #[doc(hidden)]
    #[inline]
    pub fn observe_preclassified_present(&mut self, value: &str) -> Option<DualDate> {
        self.observe_classified(IngestedCell::present_text(value), Some(value))
    }

    /// Observe one effective non-null cell that arrived as text on a fallback
    /// string array but originated from a typed non-text value (such as a
    /// Python number in a mixed pandas object column), without re-running the
    /// column's null matcher (#1634).
    #[doc(hidden)]
    #[inline]
    pub fn observe_preclassified_present_non_text(&mut self, value: &str) -> Option<DualDate> {
        self.observe_classified(
            IngestedCell::present(value, CellKind::OtherScalar),
            Some(value),
        )
    }

    /// Count `total` pre-classified cells of one array without observing a
    /// value, with `effective_nulls` total nulls and
    /// `source_missing` source-missing cells (#886).
    ///
    /// # Panics
    ///
    /// Panics if `source_missing > effective_nulls` or `effective_nulls > total`.
    #[doc(hidden)]
    #[inline]
    pub fn record_preclassified_counts(
        &mut self,
        total: usize,
        effective_nulls: usize,
        source_missing: usize,
    ) {
        assert!(
            source_missing <= effective_nulls,
            "source missing count ({source_missing}) cannot exceed effective null count ({effective_nulls})"
        );
        assert!(
            effective_nulls <= total,
            "effective null count ({effective_nulls}) cannot exceed total count ({total})"
        );
        self.counters.count += total;
        self.counters.null_count += effective_nulls;
        self.counters.missing_count += source_missing;
    }

    /// Observe one pre-classified, non-null typed value whose fingerprint is
    /// either updated per array via [`Self::update_arrow_fingerprint`] or
    /// supplied as a promoted `f64` (`float_fingerprint`, for `Float32`) (#886).
    ///
    /// Feeds `numeric` directly into [`NumericAccumulator`] without re-parsing
    /// `rendered`, and never re-runs text null matching on `rendered`.
    ///
    /// Does not count the row: the caller counts the whole array with
    /// [`Self::record_preclassified_counts`].
    #[doc(hidden)]
    #[inline]
    pub fn observe_preclassified_typed(
        &mut self,
        rendered: &str,
        numeric: Option<ParsedNumber>,
        float_fingerprint: Option<f64>,
    ) {
        if let RetentionState::Bounded {
            sampler, distinct, ..
        } = &mut self.retention
        {
            distinct.insert(rendered);
            sampler.offer(rendered);
        }
        // Unicode scalar values, not UTF-8 bytes: see `dataprof_core::text_units`.
        self.text_lengths.update(char_len(rendered));
        let classified = self.lexical.record_present_for_packs_classified(
            rendered,
            self.plan.record_patterns(),
            self.plan.include_value_quality,
            false,
        );
        if self.plan.decides_sensitivity() {
            self.lexical
                .record_whole_float(rendered, classified.numeric);
        }
        self.dates
            .update_present_classified_returning_date(rendered, classified.class);
        if let Some(number) = numeric {
            self.count_against_bounds(number);
            self.numeric.update_number(number);
        }
        if let Some(value) = float_fingerprint {
            self.fingerprint.update_float(value);
        }
    }

    /// Observe one pre-classified, non-null binary value whose distinct key
    /// (Arrow hex rendering) differs from its retained sample placeholder
    /// (`"<binary:N bytes>"`), skipping character lengths and numeric parsing (#886).
    ///
    /// Does not count the row: the caller counts the whole array with
    /// [`Self::record_preclassified_counts`].
    #[doc(hidden)]
    #[inline]
    pub fn observe_preclassified_binary(&mut self, distinct_key: &str, sample_placeholder: &str) {
        if let RetentionState::Bounded {
            sampler, distinct, ..
        } = &mut self.retention
        {
            distinct.insert(distinct_key);
            sampler.offer(sample_placeholder);
        }
        let classified = self.lexical.record_present_for_packs_classified(
            sample_placeholder,
            self.plan.record_patterns(),
            self.plan.include_value_quality,
            false,
        );
        self.dates
            .update_present_classified_returning_date(sample_placeholder, classified.class);
    }

    /// Replace the declared native type recorded on this column's plan (e.g.
    /// when a DataFrame conversion supplies its own declaration) (#886).
    #[doc(hidden)]
    pub fn set_native_type(&mut self, native_type: Option<NativeType>) {
        self.plan.native_type = native_type;
    }

    /// Withhold this column's canonical fingerprint (for types without a
    /// canonical encoding, or mixed scalar/container columns) (#886).
    #[doc(hidden)]
    pub fn withhold_fingerprint(&mut self) {
        self.fingerprint.withhold();
    }

    /// Record that `count` of the observed values were an object or an array,
    /// for a route that observes them as text. A column of containers alone is
    /// nested.
    #[doc(hidden)]
    pub fn add_containers(&mut self, count: usize) {
        self.counters.container_count += count;
    }

    /// Feed a decoded Arrow array into the canonical column fingerprint (#886).
    #[cfg(feature = "arrow")]
    #[doc(hidden)]
    pub fn update_arrow_fingerprint(
        &mut self,
        array: &dyn arrow_array::Array,
    ) -> Result<(), arrow_schema::ArrowError> {
        self.fingerprint.update_arrow(array)
    }

    /// Feed a decoded, null-classified Arrow array into the value-counts
    /// accumulator when `value_counts` is requested for this column (#1067).
    #[cfg(feature = "arrow")]
    #[doc(hidden)]
    pub fn update_arrow_value_counts(
        &mut self,
        array: &dyn arrow_array::Array,
    ) -> Result<(), arrow_schema::ArrowError> {
        if let Some(vc) = &mut self.value_counts {
            vc.observe_arrow(array)?;
        }
        Ok(())
    }

    /// Mark that this column received a value without a canonical scalar
    /// encoding (for example a serialized container in a mixed string column).
    #[doc(hidden)]
    pub fn mark_value_counts_unsupported(&mut self) {
        if let Some(vc) = &mut self.value_counts {
            vc.mark_unsupported();
        }
    }

    /// Apply another collection's request to this column's counts: a lower cap
    /// drops a map that no longer fits, and no request drops the counts.
    #[doc(hidden)]
    pub fn restrict_value_counts(&mut self, limit: Option<usize>) {
        match (limit, &mut self.value_counts) {
            (Some(limit), Some(vc)) => vc.restrict(limit),
            (None, counts) => *counts = None,
            (Some(_), None) => {}
        }
        self.plan.value_counts_limit = self
            .value_counts
            .as_ref()
            .map(ValueCountsAccumulator::limit);
    }

    /// Hold a column adopted from another collection to this one's bounds.
    /// Counts taken against other bounds are dropped.
    #[doc(hidden)]
    pub fn restrict_value_bounds(&mut self, bounds: Option<dataprof_core::ValueBounds>) {
        if self.plan.value_bounds != bounds {
            self.plan.value_bounds = bounds;
            self.bound_counts = None;
        }
    }

    /// Refuse if `value_counts` was requested on a column that observed an
    /// unsupported value type.
    pub fn validate_value_counts(&self) -> Result<(), DataProfilerError> {
        if let Some(vc) = &self.value_counts {
            vc.validate(&self.plan.name)?;
        }
        Ok(())
    }

    /// Number of distinct values currently held by this column's value-counts
    /// accumulator (0 when not requested or once exceeded).
    #[doc(hidden)]
    pub fn value_counts_held_count(&self) -> usize {
        self.value_counts
            .as_ref()
            .map_or(0, ValueCountsAccumulator::held_value_count)
    }

    /// Record `effective_nulls` already-classified null cells for a batch, of
    /// which `source_missing` were already missing at source before text
    /// null-vocabulary matching (#886).
    ///
    /// # Panics
    ///
    /// Panics if `source_missing > effective_nulls`.
    #[doc(hidden)]
    #[inline]
    pub fn record_preclassified_nulls(&mut self, effective_nulls: usize, source_missing: usize) {
        self.record_preclassified_counts(effective_nulls, effective_nulls, source_missing);
    }

    #[inline]
    fn observe_classified(
        &mut self,
        cell: IngestedCell<'_>,
        present: Option<&str>,
    ) -> Option<DualDate> {
        self.counters.count += 1;
        let Some(value) = present else {
            self.counters.missing_count += usize::from(cell.is_missing());
            self.counters.null_count += 1;
            return None;
        };

        let is_container = cell.is_container();
        if is_container {
            self.counters.container_count += 1;
            self.fingerprint.withhold();
            if let Some(vc) = &mut self.value_counts {
                vc.mark_unsupported();
            }
        }

        let is_bounded = match &mut self.retention {
            RetentionState::Bounded {
                sampler, distinct, ..
            } => {
                distinct.insert(value);
                sampler.offer(value);
                true
            }
            RetentionState::Materialized { .. } => false,
        };

        if is_bounded {
            // Unicode scalar values, not UTF-8 bytes: see `dataprof_core::text_units`.
            self.text_lengths.update(char_len(value));
        }

        let written_as_text = matches!(
            cell,
            IngestedCell::Present {
                kind: CellKind::Text,
                ..
            }
        );

        // The tally classifies the value once; dates, fingerprint and numeric
        // accumulators reuse the class and parsed numeric token (#1564).
        let classified = self.lexical.record_present_for_packs_classified(
            value,
            self.plan.record_patterns(),
            self.plan.include_value_quality,
            written_as_text,
        );
        if self.plan.decides_sensitivity() {
            self.lexical.record_whole_float(value, classified.numeric);
        }

        let parsed_date = if is_bounded || self.plan.timeliness_window.is_some() {
            self.dates
                .update_present_classified_returning_date(value, classified.class)
        } else {
            None
        };

        if !is_container {
            if self.plan.float32_values {
                match value.parse::<f32>() {
                    Ok(number) => self.fingerprint.update_float(f64::from(number)),
                    Err(_) => self.fingerprint.withhold(),
                }
            } else if self.plan.decimal_values {
                self.fingerprint
                    .update_classified_decimal_cell(value, classified);
            } else {
                self.fingerprint.update_classified_cell(value, classified);
            }
            if let Some(vc) = &mut self.value_counts {
                vc.observe_classified_cell_without_patterns(
                    value,
                    classified,
                    self.plan.decimal_values,
                    self.plan.float32_values,
                );
            }
        }

        if is_bounded || self.bound_counts.is_some() {
            // The reading the sample's statistics use: these aggregates
            // replace the sample's, so a decimal must keep its digits here too.
            let number = if self.plan.decimal_values {
                ParsedNumber::from_classified_decimal(classified)
            } else {
                ParsedNumber::from_classified(classified)
            };
            if let Some(number) = number {
                self.count_against_bounds(number);
                if is_bounded {
                    self.numeric.update_number(number);
                }
            }
        }

        if is_container { None } else { parsed_date }
    }

    /// Combine a disjoint partition of the same logical column into `self`.
    ///
    /// Validates plan compatibility and counter overflow before mutating
    /// `self`. Preserves an exact left and right empty identity.
    pub fn try_merge(&mut self, other: &Self) -> Result<(), ColumnStateMergeError> {
        self.plan.validate_merge_compatible(&other.plan)?;
        self.fold(other)
    }

    /// Add `other`'s evidence. The caller has checked that the null
    /// vocabularies and the kind of retention match.
    fn fold(&mut self, other: &Self) -> Result<(), ColumnStateMergeError> {
        let count = self
            .counters
            .count
            .checked_add(other.counters.count)
            .ok_or(ColumnStateMergeError::CounterOverflow)?;
        let null_count = self
            .counters
            .null_count
            .checked_add(other.counters.null_count)
            .ok_or(ColumnStateMergeError::CounterOverflow)?;
        let missing_count = self
            .counters
            .missing_count
            .checked_add(other.counters.missing_count)
            .ok_or(ColumnStateMergeError::CounterOverflow)?;
        let container_count = self
            .counters
            .container_count
            .checked_add(other.counters.container_count)
            .ok_or(ColumnStateMergeError::CounterOverflow)?;

        // Right empty identity: leave `self` untouched, except that a withheld
        // fingerprint stays withheld in either merge order.
        if other.counters.count == 0 {
            if other.fingerprint.is_unavailable() {
                self.fingerprint.withhold();
            }
            if other
                .value_counts
                .as_ref()
                .is_some_and(ValueCountsAccumulator::is_unsupported)
                && let Some(vc) = &mut self.value_counts
            {
                vc.mark_unsupported();
            }
            return Ok(());
        }

        // Left empty identity: adopt `other`'s accumulated state directly so
        // empty.try_merge(x) matches x identically (including reservoir order).
        // Under a different plan the accumulators decide what still combines.
        if self.counters.count == 0 && self.plan == other.plan {
            let was_unavailable = self.fingerprint.is_unavailable();
            let was_unsupported = self
                .value_counts
                .as_ref()
                .is_some_and(ValueCountsAccumulator::is_unsupported);
            self.counters = other.counters;
            self.fingerprint = other.fingerprint.clone();
            if was_unavailable {
                self.fingerprint.withhold();
            }
            self.numeric = other.numeric;
            self.bound_counts = other.bound_counts.clone();
            self.retention = other.retention.clone();
            self.text_lengths = other.text_lengths.clone();
            self.dates = other.dates.clone();
            self.lexical = other.lexical.clone();
            self.value_counts = other.value_counts.clone();
            if was_unsupported && let Some(vc) = &mut self.value_counts {
                vc.mark_unsupported();
            }
            return Ok(());
        }

        self.counters = ColumnCounters {
            count,
            null_count,
            missing_count,
            container_count,
        };
        self.numeric.merge(&other.numeric);
        match (&mut self.bound_counts, &other.bound_counts) {
            (Some(a), Some(b)) if self.plan.value_bounds == other.plan.value_bounds => {
                for i in 0..2 {
                    a.exact[i] += b.exact[i];
                    a.rounded[i] += b.rounded[i];
                }
            }
            _ => self.bound_counts = None,
        }
        match (&mut self.retention, &other.retention) {
            (
                RetentionState::Bounded {
                    sampler, distinct, ..
                },
                RetentionState::Bounded {
                    sampler: other_sampler,
                    distinct: other_distinct,
                    ..
                },
            ) => {
                distinct.merge(other_distinct);
                sampler.merge(other_sampler);
            }
            (RetentionState::Materialized { .. }, RetentionState::Materialized { .. }) => {}
            _ => unreachable!("retention compatibility checked above"),
        }
        self.text_lengths.merge(&other.text_lengths);
        self.dates.merge(&other.dates);
        self.lexical.merge(&other.lexical);
        self.fingerprint.merge(&other.fingerprint);
        // Rows read without counting leave no complete map.
        match (&mut self.value_counts, &other.value_counts) {
            (Some(own), Some(incoming)) => own.merge(incoming),
            (own, _) => *own = None,
        }
        self.plan.value_counts_limit = self
            .value_counts
            .as_ref()
            .map(ValueCountsAccumulator::limit);
        Ok(())
    }

    /// Compatibility merge: keeps this state's plan when the two differ, as
    /// partitions that resolved their reference date on different days do.
    /// Evidence that no longer combines is withheld: different timeliness
    /// windows leave none, and different exact limits leave an estimated
    /// distinct count. [`Self::try_merge`] refuses any difference.
    ///
    /// # Panics
    ///
    /// On different null vocabularies, on a bounded state merged with a
    /// materialized one, and on counter overflow.
    pub fn merge(&mut self, other: &Self) {
        assert_eq!(
            self.plan.matcher, other.plan.matcher,
            "cannot merge different null vocabularies"
        );
        assert_eq!(
            std::mem::discriminant(&self.retention),
            std::mem::discriminant(&other.retention),
            "cannot merge a bounded column state with a materialized one"
        );
        self.fold(other).unwrap_or_else(|err| panic!("{err}"));
    }

    pub fn plan(&self) -> &ColumnPlan {
        &self.plan
    }

    #[inline]
    pub fn counters(&self) -> &ColumnCounters {
        &self.counters
    }

    #[inline]
    pub fn total_count(&self) -> usize {
        self.counters.count
    }

    #[inline]
    pub fn null_count(&self) -> usize {
        self.counters.null_count
    }

    #[inline]
    pub fn missing_count(&self) -> usize {
        self.counters.missing_count
    }

    #[inline]
    pub fn present_count(&self) -> usize {
        self.counters.present_count()
    }

    #[inline]
    pub fn container_count(&self) -> usize {
        self.counters.container_count
    }

    pub fn mean(&self) -> f64 {
        self.numeric.mean()
    }

    pub fn variance(&self) -> f64 {
        self.numeric.population_variance()
    }

    pub fn std_dev(&self) -> f64 {
        self.numeric.population_std_dev()
    }

    pub fn numeric_min(&self) -> Option<f64> {
        self.numeric.min()
    }

    pub fn numeric_max(&self) -> Option<f64> {
        self.numeric.max()
    }

    pub fn unique_count(&self) -> usize {
        match &self.retention {
            RetentionState::Bounded { distinct, .. } => distinct.estimate(),
            RetentionState::Materialized { .. } => 0,
        }
    }

    pub fn unique_count_is_approximate(&self) -> bool {
        match &self.retention {
            RetentionState::Bounded { distinct, .. } => distinct.is_approximate(),
            RetentionState::Materialized { .. } => false,
        }
    }

    pub fn unique_count_lower_bound(&self) -> usize {
        match &self.retention {
            RetentionState::Bounded { distinct, .. } => distinct.distinct_lower_bound(),
            RetentionState::Materialized { .. } => 0,
        }
    }

    pub fn sample_values(&self) -> &[String] {
        match &self.retention {
            RetentionState::Bounded { sampler, .. } => sampler.samples(),
            RetentionState::Materialized { .. } => &[],
        }
    }

    pub fn date_match_count(&self) -> usize {
        self.lexical.temporal_match_count()
    }

    pub fn date_statistics(&self) -> &DateTimeAccumulator {
        &self.dates
    }

    pub fn lexical_tally(&self) -> &LexicalTally {
        &self.lexical
    }

    pub fn fingerprint(&self) -> Option<String> {
        self.fingerprint
            .finish(self.counters.count, self.counters.null_count)
    }

    /// Exact aggregates over every numeric value this column has streamed,
    /// or `None` when no value parsed as a finite number.
    pub fn exact_numeric_aggregates(&self) -> Option<ExactNumericAggregates> {
        let count = self.numeric.count();
        if count == 0 {
            return None;
        }
        Some(ExactNumericAggregates {
            min: self.numeric.min().expect("non-empty numeric accumulator"),
            max: self.numeric.max().expect("non-empty numeric accumulator"),
            mean: self.numeric.mean(),
            std_dev: self.numeric.sample_std_dev(),
            variance: self.numeric.sample_variance(),
            count: count as usize,
            min_value: self.numeric.min_value(),
            max_value: self.numeric.max_value(),
        })
    }

    pub fn text_length_stats(&self) -> TextLengthStats {
        if self.text_lengths.count() == 0 {
            return TextLengthStats::empty();
        }
        self.text_lengths.clone()
    }

    /// Infer the column's logical [`DataType`] from container counts, declared
    /// type, and lexical facts (without identifier hint coercion).
    pub fn infer_data_type(&self) -> DataType {
        if self.counters.is_pure_container() {
            return DataType::Nested;
        }
        if let Some(declared) = &self.plan.declared_type {
            return declared.clone();
        }
        if self.plan.encoded_bytes {
            return DataType::String;
        }
        let declares_text = self
            .plan
            .native_type
            .as_ref()
            .is_some_and(NativeType::declares_text);
        if declares_text {
            self.lexical.data_type_of_declared_text()
        } else {
            self.lexical.data_type()
        }
    }

    /// Exact distinct bytes subject to a shared memory budget (0 when the
    /// caller requested an explicit exact limit).
    pub fn budgeted_exact_bytes(&self) -> usize {
        match &self.retention {
            RetentionState::Bounded {
                distinct,
                limit_requested,
                ..
            } if !*limit_requested => distinct.exact_bytes(),
            _ => 0,
        }
    }

    /// The streaming distinct estimator, for
    /// [`spill_largest_exact_sets`](crate::spill_largest_exact_sets). `None`
    /// when materialized or when the caller pinned an exact limit.
    #[doc(hidden)]
    pub fn budgeted_distinct_mut(&mut self) -> Option<&mut CardinalityEstimator> {
        match &mut self.retention {
            RetentionState::Bounded {
                distinct,
                limit_requested,
                ..
            } if !*limit_requested => Some(distinct),
            _ => None,
        }
    }

    /// Force-spill the distinct estimator (ignoring `limit_requested`), for
    /// tests verifying post-spill merge and reporting behavior.
    #[doc(hidden)]
    pub fn force_spill_distinct(&mut self) {
        if let RetentionState::Bounded { distinct, .. } = &mut self.retention {
            distinct.spill();
        }
    }

    #[doc(hidden)]
    pub fn memory_usage_bytes(&self) -> usize {
        let struct_size = std::mem::size_of::<Self>();
        let retention_size = match &self.retention {
            RetentionState::Bounded {
                sampler, distinct, ..
            } => distinct.memory_usage_bytes() + sampler.memory_usage_bytes(),
            RetentionState::Materialized { .. } => 0,
        };
        struct_size
            + retention_size
            + self.dates.heap_bytes()
            + self.lexical.heap_bytes()
            + self.fingerprint.heap_bytes()
            + self
                .value_counts
                .as_ref()
                .map_or(0, ValueCountsAccumulator::heap_bytes)
    }

    fn resolved_data_type(&self, identifier: bool) -> DataType {
        match self.infer_data_type() {
            DataType::Nested => DataType::Nested,
            _ if identifier => DataType::Identifier,
            inferred => inferred,
        }
    }

    /// Borrowed finish using the frozen [`ColumnPlan`]. Repeatable without
    /// mutating or consuming the state.
    pub fn finish_profile(&self) -> ColumnProfile {
        self.finish_profile_with(
            &self.plan.name,
            !self.plan.include_statistics,
            !self.plan.include_patterns,
            self.plan.locale,
            self.plan.identifier,
        )
    }

    /// Borrowed finish for bounded streaming state with explicit caller
    /// overrides (used by compatibility helpers that accept options at finish
    /// time rather than bind time).
    ///
    /// # Panics
    ///
    /// On a [`ColumnRetention::Materialized`] state, which holds no values of
    /// its own: finish it with
    /// [`finish_materialized_borrowed`](Self::finish_materialized_borrowed).
    pub fn finish_profile_with(
        &self,
        name: &str,
        skip_statistics: bool,
        skip_patterns: bool,
        locale: Option<Locale>,
        identifier: bool,
    ) -> ColumnProfile {
        let RetentionState::Bounded { distinct, .. } = &self.retention else {
            panic!("a materialized column state is finished with the caller's values");
        };
        let data_type = self.resolved_data_type(identifier);
        let text_stats = self.text_length_stats();
        let encoded_bytes = self.plan.encoded_bytes;

        let sensitive = self.sensitive_pattern(locale);
        let value_counts = self
            .value_counts
            .as_ref()
            .map(|vc| vc.finish_with_sensitive(locale, sensitive.as_deref()));

        self.attach_bounds(
            build_column_profile(ColumnProfileView {
                name: name.to_string(),
                data_type: data_type.clone(),
                total_count: self.counters.count,
                null_count: self.counters.null_count,
                unique_count: Some(distinct.estimate()),
                unique_count_is_approximate: Some(distinct.is_approximate()),
                unique_count_lower_bound: Some(distinct.distinct_lower_bound()),
                sample_values: SampleSlice::Owned(self.sample_values()),
                text_lengths: Some(TextLengths {
                    min_length: text_stats.min_length,
                    max_length: text_stats.max_length,
                    avg_length: text_stats.avg_length,
                }),
                boolean_counts: None,
                skip_statistics: skip_statistics || encoded_bytes,
                // A scan the plan left out stays "not analyzed", whatever the
                // caller asks for at finish.
                skip_patterns: skip_patterns || !self.plan.include_patterns || encoded_bytes,
                locale,
                exact_numeric: self.exact_numeric_aggregates(),
                exact_date_matches: Some(if encoded_bytes {
                    0
                } else {
                    self.date_match_count()
                }),
                exact_dates: Some(&self.dates),
                exact_lexical: Some(&self.lexical),
                decimal_values: self.plan.decimal_values && data_type == DataType::Float,
                fingerprint: self.fingerprint(),
                native_type: self.plan.native_type.clone(),
                value_counts,
            }),
            sensitive.is_some(),
        )
    }

    /// Consuming finish using the frozen plan, moving samples, lexical tally
    /// and date accumulator out without cloning.
    pub fn finish(self) -> FinishedColumn {
        let profile = self.finish_profile();
        self.into_finished_with_profile(profile)
    }

    /// Consuming finish with explicit caller overrides, moving samples,
    /// lexical tally and date accumulator out without cloning.
    pub fn finish_with(
        self,
        name: &str,
        skip_statistics: bool,
        skip_patterns: bool,
        locale: Option<Locale>,
        identifier: bool,
    ) -> FinishedColumn {
        let profile =
            self.finish_profile_with(name, skip_statistics, skip_patterns, locale, identifier);
        self.into_finished_with_profile(profile)
    }

    fn into_finished_with_profile(self, profile: ColumnProfile) -> FinishedColumn {
        let (samples, lexical, dates) = self.into_quality_parts();
        FinishedColumn {
            profile,
            samples,
            lexical,
            dates,
        }
    }

    /// Move retained samples, lexical tally, and date accumulator out of this
    /// state without rebuilding a [`ColumnProfile`].
    fn into_quality_parts(self) -> (Vec<String>, LexicalTally, DateTimeAccumulator) {
        let samples = match self.retention {
            RetentionState::Bounded { sampler, .. } => sampler.into_samples(),
            RetentionState::Materialized { .. } => Vec::new(),
        };
        (samples, self.lexical, self.dates)
    }

    /// Borrowed finish for a [`ColumnRetention::Materialized`] state whose
    /// caller holds borrowed present values.
    pub fn finish_materialized_borrowed(&self, present: &[&str]) -> ColumnProfile {
        let RetentionState::Materialized {
            skip_distinct,
            distinct_exact_limit,
        } = self.retention
        else {
            panic!("a bounded column state is finished from its own sample");
        };
        let data_type = self.resolved_data_type(self.plan.identifier);
        if data_type == DataType::Nested {
            return build_column_profile(ColumnProfileView::nested(
                self.plan.name.clone(),
                self.counters.count,
                self.counters.null_count,
                self.plan.native_type.clone(),
            ));
        }

        let (unique_count, unique_count_is_approximate, unique_count_lower_bound) = if skip_distinct
        {
            (None, None, None)
        } else {
            let (count, approximate, lower_bound) = CardinalityEstimator::count_materialized(
                present.iter().copied(),
                distinct_exact_limit,
            );
            (Some(count), Some(approximate), lower_bound)
        };

        let skip_statistics = !self.plan.include_statistics || self.plan.encoded_bytes;
        let skip_patterns = !self.plan.include_patterns || self.plan.encoded_bytes;

        let local_dates = if self.plan.timeliness_window.is_none()
            && !skip_statistics
            && data_type == DataType::Date
        {
            let mut acc = DateTimeAccumulator::new();
            for value in present {
                acc.update_present(value);
            }
            Some(acc)
        } else {
            None
        };

        let exact_dates = if self.plan.timeliness_window.is_some() {
            Some(&self.dates)
        } else {
            local_dates.as_ref()
        };

        let exact_date_matches = if self.plan.timeliness_window.is_some() {
            Some(self.date_match_count())
        } else {
            None
        };

        let sensitive = self.sensitive_pattern(self.plan.locale);
        let value_counts = self
            .value_counts
            .as_ref()
            .map(|vc| vc.finish_with_sensitive(self.plan.locale, sensitive.as_deref()));

        self.attach_bounds(
            build_column_profile(ColumnProfileView {
                name: self.plan.name.clone(),
                data_type: data_type.clone(),
                total_count: self.counters.count,
                null_count: self.counters.null_count,
                unique_count,
                unique_count_is_approximate,
                unique_count_lower_bound,
                sample_values: SampleSlice::Borrowed(present),
                text_lengths: None,
                boolean_counts: None,
                skip_statistics,
                skip_patterns,
                locale: self.plan.locale,
                exact_numeric: None,
                exact_date_matches,
                exact_dates,
                exact_lexical: Some(&self.lexical),
                decimal_values: self.plan.decimal_values && data_type == DataType::Float,
                fingerprint: self.fingerprint(),
                native_type: self.plan.native_type.clone(),
                value_counts,
            }),
            sensitive.is_some(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyze_column;
    use dataprof_core::{ColumnStats, NullValues};

    /// A materialized state holds no values, so the plain finish would report
    /// a column with none (#886).
    #[test]
    #[should_panic(expected = "finished with the caller's values")]
    fn plain_finish_refuses_a_materialized_state() {
        let plan = ColumnPlan::for_text("x").with_retention(ColumnRetention::materialized(None));
        let mut state = ColumnState::bind(plan);
        state.observe_value("1.5");
        state.finish_profile();
    }

    #[test]
    fn bounded_and_materialized_agree_on_clean_column() {
        let raw: Vec<String> = ["10", "20", "30", "", "NULL", "40"]
            .map(String::from)
            .to_vec();
        let expected = analyze_column("v", &raw);

        let mut bounded = ColumnState::bind(ColumnPlan::for_text("v"));
        for value in &raw {
            bounded.observe_value(value);
        }
        let bounded_profile = bounded.finish_profile();

        let mut materialized = ColumnState::bind(
            ColumnPlan::for_text("v").with_retention(ColumnRetention::materialized(None)),
        );
        let mut present = Vec::new();
        for value in &raw {
            if let Some(p) = materialized.observe_value(value).present {
                present.push(p);
            }
        }
        let materialized_profile = materialized.finish_materialized_borrowed(&present);

        assert_eq!(
            serde_json::to_value(&materialized_profile).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&bounded_profile).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }

    #[test]
    fn try_merge_validates_plan_and_overflow_without_mutating() {
        let mut left = ColumnState::bind(ColumnPlan::for_text("v"));
        left.observe_value("10");

        let right_matcher = ColumnState::bind(
            ColumnPlan::for_text("v").with_matcher(NullValues::add(["ND"]).for_column("v").clone()),
        );
        assert_eq!(
            left.try_merge(&right_matcher),
            Err(ColumnStateMergeError::IncompatibleNullMatcher)
        );
        assert_eq!(left.total_count(), 1);

        let right_mode = ColumnState::bind(
            ColumnPlan::for_text("v").with_retention(ColumnRetention::materialized(None)),
        );
        assert_eq!(
            left.try_merge(&right_mode),
            Err(ColumnStateMergeError::IncompatiblePlan { field: "retention" })
        );
        assert_eq!(left.total_count(), 1);

        let mut overflow = ColumnState::bind(ColumnPlan::for_text("v"));
        overflow.pad_missing(usize::MAX);
        assert_eq!(
            left.try_merge(&overflow),
            Err(ColumnStateMergeError::CounterOverflow)
        );
        assert_eq!(left.total_count(), 1);
    }

    #[test]
    fn try_merge_accepts_plans_that_decide_sensitivity_for_different_reasons() {
        let plan = ColumnPlan::for_text("c").with_value_counts_limit(Some(8));
        let mut left = ColumnState::bind(plan.clone());
        let mut right = ColumnState::bind(plan.with_track_sensitivity(true));
        left.observe_value("a");
        right.observe_value("b");
        left.try_merge(&right).unwrap();

        // With nothing else to decide for, the flag does change the evidence.
        let mut plain = ColumnState::bind(ColumnPlan::for_text("c"));
        let mut tracked = ColumnState::bind(ColumnPlan::for_text("c").with_track_sensitivity(true));
        plain.observe_value("a");
        tracked.observe_value("b");
        assert!(matches!(
            plain.try_merge(&tracked),
            Err(ColumnStateMergeError::IncompatiblePlan {
                field: "track_sensitivity"
            })
        ));
    }

    #[test]
    fn try_merge_has_exact_left_and_right_empty_identity() {
        let mut state = ColumnState::bind(ColumnPlan::for_text("v"));
        for i in 0..25 {
            state.observe_value(&format!("{i}"));
        }
        let empty = ColumnState::bind(ColumnPlan::for_text("v"));

        let mut right_merged = state.clone();
        right_merged.try_merge(&empty).unwrap();
        assert_eq!(right_merged.sample_values(), state.sample_values());
        assert_eq!(
            serde_json::to_value(right_merged.finish_profile()).unwrap(),
            serde_json::to_value(state.finish_profile()).unwrap()
        );

        let mut left_merged = empty.clone();
        left_merged.try_merge(&state).unwrap();
        assert_eq!(left_merged.sample_values(), state.sample_values());
        assert_eq!(
            serde_json::to_value(left_merged.finish_profile()).unwrap(),
            serde_json::to_value(state.finish_profile()).unwrap()
        );
    }

    #[test]
    fn pure_and_mixed_containers_decide_nested_and_fingerprint() {
        let mut pure = ColumnState::bind(ColumnPlan::for_text("meta"));
        pure.observe_cell(IngestedCell::container("{\"a\":1}"));
        pure.observe_cell(IngestedCell::null());
        let pure_profile = pure.finish_profile();
        assert_eq!(pure_profile.data_type, DataType::Nested);
        assert_eq!((pure_profile.total_count, pure_profile.null_count), (2, 1));
        assert_eq!(pure_profile.fingerprint, None);
        assert!(matches!(pure_profile.stats, ColumnStats::None));

        let mut mixed = ColumnState::bind(ColumnPlan::for_text("meta"));
        mixed.observe_cell(IngestedCell::container("{\"a\":1}"));
        mixed.observe_cell(IngestedCell::present_text("plain"));
        let mixed_profile = mixed.finish_profile();
        assert_eq!(mixed_profile.data_type, DataType::String);
        assert_eq!(mixed_profile.fingerprint, None);
    }
}
