use dataprof_metrics::stats::canonical_value::{RowCells, RowFingerprint};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::ops::Deref;

use dataprof_core::ingested::{CellKind, IngestedCell};
use dataprof_core::{
    AnalysisOptions, ColumnProfile, DataProfilerError, GROUP_EXACT_DISTINCT_LIMIT,
    IsoQualityConfig, Locale, ProfileGroups, SemanticHints,
};
use dataprof_metrics::{
    CardinalityEstimator, ColumnCounters, ColumnPlan, ColumnRetention, ColumnState,
    DateTimeAccumulator, DualDate, EXACT_CARDINALITY_THRESHOLD, ExactNumericAggregates,
    GroupTracker, LexicalTally, RowCompletenessSummary, RowDuplicateSummary, TemporalPairTracker,
    TimelinessClockMode, TimelinessTallies, TimelinessWindow,
};

pub use dataprof_metrics::{COLUMN_SAMPLE_CAPACITY, StreamReservoirSampler, TextLengthStats};

/// Compatibility forwarding wrapper over [`ColumnState`].
///
/// Exposes read-only access to [`ColumnCounters::count`] and
/// [`ColumnCounters::null_count`] via [`Deref`] without keeping a second copy
/// of any counter.
#[derive(Debug, Clone)]
pub struct StreamingStatistics {
    state: ColumnState,
}

impl Deref for StreamingStatistics {
    type Target = ColumnCounters;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.state.counters()
    }
}

impl StreamingStatistics {
    pub fn new() -> Self {
        Self::from_state(ColumnState::bind(ColumnPlan::for_text("")))
    }

    pub(crate) fn from_state(state: ColumnState) -> Self {
        Self { state }
    }

    pub(crate) fn as_state(&self) -> &ColumnState {
        &self.state
    }

    fn into_state(self) -> ColumnState {
        self.state
    }

    #[cfg(test)]
    fn with_sample_capacity(max_sample: usize) -> Self {
        Self::from_state(ColumnState::bind(ColumnPlan::for_text("").with_retention(
            ColumnRetention::Bounded {
                sample_capacity: max_sample,
                distinct_exact_limit: None,
            },
        )))
    }

    pub fn update(&mut self, value: &str) {
        self.state.observe_value(value);
    }

    /// Cells that arrived missing at ingestion (source-declared null, absent
    /// field, or float NaN), before text null-vocabulary matching.
    #[doc(hidden)]
    pub fn missing_count(&self) -> usize {
        self.state.missing_count()
    }

    /// Cells that arrived present at ingestion (including present empty strings
    /// and text null markers).
    #[doc(hidden)]
    pub fn present_count(&self) -> usize {
        self.state.present_count()
    }

    pub fn merge(&mut self, other: &StreamingStatistics) {
        self.state.merge(&other.state);
    }

    pub fn mean(&self) -> f64 {
        self.state.mean()
    }

    pub fn variance(&self) -> f64 {
        self.state.variance()
    }

    pub fn std_dev(&self) -> f64 {
        self.state.std_dev()
    }

    pub fn min(&self) -> f64 {
        self.state.numeric_min().unwrap_or(f64::INFINITY)
    }

    pub fn max(&self) -> f64 {
        self.state.numeric_max().unwrap_or(f64::NEG_INFINITY)
    }

    /// Distinct non-null values, exact until the estimator spills.
    pub fn unique_count(&self) -> usize {
        self.state.unique_count()
    }

    pub fn unique_count_is_approximate(&self) -> bool {
        self.state.unique_count_is_approximate()
    }

    /// See [`CardinalityEstimator::distinct_lower_bound`].
    pub fn unique_count_lower_bound(&self) -> usize {
        self.state.unique_count_lower_bound()
    }

    pub fn sample_values(&self) -> &[String] {
        self.state.sample_values()
    }

    /// Values over the full stream accepted by the temporal calculator.
    pub fn date_match_count(&self) -> usize {
        self.state.date_match_count()
    }

    /// Date statistics over every non-null value this column has streamed.
    pub fn date_statistics(&self) -> &DateTimeAccumulator {
        self.state.date_statistics()
    }

    /// Lexical facts over every non-null value this column has streamed.
    pub fn lexical_tally(&self) -> &LexicalTally {
        self.state.lexical_tally()
    }

    /// Exact aggregates over every numeric value this column has streamed,
    /// or `None` when no value parsed as a finite number.
    pub fn exact_numeric_aggregates(&self) -> Option<ExactNumericAggregates> {
        self.state.exact_numeric_aggregates()
    }

    pub fn text_length_stats(&self) -> TextLengthStats {
        self.state.text_length_stats()
    }

    #[cfg(test)]
    fn memory_usage_bytes(&self) -> usize {
        self.state.memory_usage_bytes()
    }
}

impl Default for StreamingStatistics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[test]
fn column_fingerprint_merges_full_stream_and_null_counts() {
    let mut whole = StreamingStatistics::with_sample_capacity(1);
    for value in ["1.50", "1", "1.5", "NULL"] {
        whole.update(value);
    }
    let mut left = StreamingStatistics::with_sample_capacity(1);
    left.update("1.5");
    left.update("NULL");
    let mut right = StreamingStatistics::with_sample_capacity(1);
    right.update("1");
    right.update("1.50");
    left.merge(&right);
    let expected = Some("b145fdfd90a4bc5933a166681c5adb88");
    assert_eq!(whole.state.fingerprint().as_deref(), expected);
    assert_eq!(left.state.fingerprint().as_deref(), expected);
}

/// Canonical encoding of one row, for duplicate detection.
///
/// Fields are length-prefixed so their boundaries are unambiguous:
/// `["ab", "c"]` and `["a", "bc"]` must not sign alike. Trailing absent
/// fields are then dropped, which makes the signature independent of how wide
/// the schema had grown when the row was read. A JSON key discovered
/// mid-stream appends a column, and without the trim every row that predates
/// it signs one field shorter than an identical row read afterwards, so the
/// two count as distinct and the duplicate total comes up silently short.
///
/// The trim is safe because an absent field and an explicitly empty one are
/// the same null to this profiler: it collapses only rows that already hold
/// equal values in every column they share. On a fixed schema it applies
/// uniformly to every row, so it changes no count there.
#[derive(Debug, Default)]
pub struct RowSignature {
    buffer: String,
    /// Length of `buffer` through the last field that held a value.
    len_through_last_present: usize,
}

impl RowSignature {
    /// Largest buffer kept between rows; a bigger one is freed after its row.
    const RETAINED_CAPACITY: usize = 64 * 1024;

    /// Append one field. An absent field is the empty string, the same
    /// representation [`StreamingColumnCollection::process_record`] gives a
    /// missing trailing value and an Arrow null.
    ///
    /// Only an exactly empty value counts as absent here, deliberately: the
    /// broader `is_null_like_token` rule that decides `null_count` also matches
    /// `null`, `nan` and whitespace, and trimming on it would collapse a row
    /// ending in one of those against a row that ends in no field at all,
    /// inventing a duplicate.
    pub fn push_field(&mut self, value: &str) {
        self.push_tagged(value, ':');
    }

    /// Keep marker spellings in duplicate signatures. An empty field
    /// that survives classification also occupies a position at row end.
    #[doc(hidden)]
    pub fn push_cell(&mut self, cell: IngestedCell<'_>, present: bool) {
        match cell {
            IngestedCell::Missing(_) => self.push_missing_field(),
            IngestedCell::Present {
                value,
                kind: CellKind::Container,
            } => self.push_container_field(value),
            IngestedCell::Present { value: "", .. } if present => {
                self.buffer.push_str("0!");
                self.len_through_last_present = self.buffer.len();
            }
            IngestedCell::Present { value, .. } => self.push_field(value),
        }
    }

    /// Append a source-missing field (SQL NULL, JSON null, Python None, Arrow
    /// null, missing key, or padded short CSV field). Under the default
    /// vocabulary this encodes identically to an empty field and does not
    /// advance the last-present boundary.
    #[doc(hidden)]
    pub fn push_missing_field(&mut self) {
        self.buffer.push_str("0:");
    }

    /// Append one field holding a JSON object or array, given as its text.
    ///
    /// A container crosses as its compact JSON, which a string can spell, so
    /// it is tagged apart from a scalar: `"{\"x\":1}"` and `{"x": 1}` are two
    /// values and must not sign alike (#945).
    pub fn push_container_field(&mut self, text: &str) {
        self.push_tagged(text, '#');
    }

    /// Append one field as its length, `tag`, then the text.
    fn push_tagged(&mut self, value: &str, tag: char) {
        let _ = write!(self.buffer, "{}{tag}", value.len());
        self.buffer.push_str(value);
        if !value.is_empty() {
            self.len_through_last_present = self.buffer.len();
        }
    }

    /// The signature, with trailing absent fields dropped.
    pub fn finish(mut self) -> String {
        self.buffer.truncate(self.len_through_last_present);
        self.buffer
    }
}

/// Full-stream row-duplicate tracking with bounded memory.
///
/// Every record's fields are folded into a [`RowSignature`] and fed to a
/// [`CardinalityEstimator`]: duplicates are counted exactly while the
/// distinct-row signatures fit the estimator's exact set, and estimated
/// (flagged approximate) once it spills to its HLL sketch. Unlike the
/// per-column reservoirs, this sees whole rows — including null-like values —
/// so the count is row-aligned by construction.
///
/// The exact set holds 64-bit fingerprints of the signatures. Two different
/// rows share one with probability about `n^2 / 2^65` over `n` distinct rows:
/// 3e-8 at the default limit of one million, 2e-5 at 27 million, 2e-3 at 300
/// million. A shared fingerprint counts one duplicate that is not there, so
/// on a large raised limit a `max_duplicate_rows 0` failure on a count of one
/// carries that chance of being wrong (#1292).
#[derive(Debug, Clone)]
pub struct RowUniquenessTracker {
    rows_seen: usize,
    distinct: CardinalityEstimator,
    /// Distinct rows counted exactly before the count becomes an estimate.
    exact_limit: usize,
    /// Set when the caller chose `exact_limit`: memory pressure then leaves
    /// the exact set alone, so the verdict does not depend on the machine.
    limit_requested: bool,
    /// Set once signatures made under different schemas have been folded in.
    ///
    /// A signature encodes length-prefixed values and nothing else, so a row
    /// `{a: "x"}` and a row `{b: "x"}` both sign as `1:x` while the union
    /// schema makes them different rows; a differing field *order* collides
    /// the same way. The signatures are already folded into the estimator and
    /// cannot be rebuilt against the union schema, so the count is withheld
    /// rather than reported as a plausible number. Defaults to false, which is
    /// what a tracker fed from a single schema is.
    incomparable_signatures: bool,
}

impl Default for RowUniquenessTracker {
    fn default() -> Self {
        Self::with_exact_limit(None)
    }
}

impl RowUniquenessTracker {
    /// A tracker that counts exactly up to `limit` distinct rows, or up to
    /// [`EXACT_CARDINALITY_THRESHOLD`] when `None`. A limit given here is
    /// kept under memory pressure; see [`Self::spill`].
    pub fn with_exact_limit(limit: Option<usize>) -> Self {
        let exact_limit = limit.unwrap_or(EXACT_CARDINALITY_THRESHOLD);
        Self {
            rows_seen: 0,
            distinct: CardinalityEstimator::with_threshold(exact_limit),
            exact_limit,
            limit_requested: limit.is_some(),
            incomparable_signatures: false,
        }
    }

    /// Distinct rows this tracker counts exactly before estimating.
    pub fn exact_limit(&self) -> usize {
        self.exact_limit
    }

    pub fn observe(&mut self, signature: String) {
        self.rows_seen += 1;
        self.distinct.insert_owned(signature);
    }

    fn observe_buffer(&mut self, signature: &mut RowSignature) {
        self.rows_seen += 1;
        self.distinct
            .insert(&signature.buffer[..signature.len_through_last_present]);
        // Reuse the buffer across ordinary rows, but do not keep the
        // allocation of one oversized record for the rest of the scan: the
        // memory budget does not count it.
        if signature.buffer.capacity() > RowSignature::RETAINED_CAPACITY {
            signature.buffer = String::new();
        } else {
            signature.buffer.clear();
        }
        signature.len_through_last_present = 0;
    }

    pub fn rows_seen(&self) -> usize {
        self.rows_seen
    }

    /// Rows minus distinct rows; exact until the estimator spills.
    pub fn duplicate_rows(&self) -> usize {
        self.rows_seen.saturating_sub(self.distinct.estimate())
    }

    pub fn is_approximate(&self) -> bool {
        self.distinct.is_approximate()
    }

    /// Record that the signatures folded in so far were not all made against
    /// the same schema, so they cannot be compared with each other.
    pub fn mark_incomparable(&mut self) {
        self.incomparable_signatures = true;
    }

    pub fn merge(&mut self, other: &RowUniquenessTracker) {
        self.rows_seen += other.rows_seen;
        self.distinct.merge(&other.distinct);
        self.incomparable_signatures |= other.incomparable_signatures;
    }

    /// Heap held by the exact set of row signatures. [`Self::spill`] frees it
    /// unless the caller set the limit.
    pub fn exact_bytes(&self) -> usize {
        self.distinct.exact_bytes()
    }

    /// The part of [`Self::exact_bytes`] a memory budget answers for: all of
    /// it, unless the caller set the limit. That set is the caller's choice
    /// of memory and stays outside the budget (#1292).
    pub fn budgeted_exact_bytes(&self) -> usize {
        if self.limit_requested {
            0
        } else {
            self.exact_bytes()
        }
    }

    /// Answer the duplicate count from the sketch from here on, freeing the
    /// exact set. For memory pressure; the count is then reported approximate.
    /// Returns the bytes freed.
    ///
    /// A tracker whose limit the caller set keeps its exact set and frees
    /// nothing: the limit is the caller's choice of memory for an exact
    /// count, and a count that ended where the machine's budget did would
    /// make the verdict depend on the machine (#1292).
    pub fn spill(&mut self) -> usize {
        if self.limit_requested {
            return 0;
        }
        let freed = self.distinct.exact_bytes();
        self.distinct.spill();
        freed
    }

    /// Summary for quality metrics, or `None` when no rows were observed
    /// (e.g. an engine that never fed whole records through this tracker) or
    /// when the signatures seen are not comparable with one another.
    pub fn summary(&self) -> Option<RowDuplicateSummary> {
        if self.rows_seen == 0 || self.incomparable_signatures {
            return None;
        }
        Some(RowDuplicateSummary {
            duplicate_rows: self.duplicate_rows(),
            rows_checked: self.rows_seen,
            approximate: self.is_approximate(),
            exact_limit: self.exact_limit,
            max_duplicate_rows: self
                .rows_seen
                .saturating_sub(self.distinct.distinct_lower_bound()),
        })
    }
}

/// Full-stream count of records in which every field is present.
///
/// Completeness of a *record* is not recoverable from per-column null
/// totals: those say how many nulls exist, not whether two of them shared a
/// row. One counter fed whole rows answers it exactly, at any scale and
/// regardless of sampling.
#[derive(Debug, Clone, Default)]
pub struct RowCompletenessTracker {
    rows_seen: usize,
    complete_rows: usize,
}

impl RowCompletenessTracker {
    /// Record one row. `had_null` is true when any of its fields was absent.
    pub fn observe(&mut self, had_null: bool) {
        self.rows_seen += 1;
        if !had_null {
            self.complete_rows += 1;
        }
    }

    /// A column appeared after rows had already been counted, so every row
    /// counted so far is missing it and none of them was complete after all.
    pub fn invalidate_completed_rows(&mut self) {
        self.complete_rows = 0;
    }

    pub fn merge(&mut self, other: &RowCompletenessTracker) {
        self.rows_seen += other.rows_seen;
        self.complete_rows += other.complete_rows;
    }

    /// Exact complete-record counts, or `None` when no rows were observed.
    pub fn summary(&self) -> Option<RowCompletenessSummary> {
        if self.rows_seen == 0 {
            return None;
        }
        Some(RowCompletenessSummary {
            complete_rows: self.complete_rows,
            rows_checked: self.rows_seen,
        })
    }
}

/// Outputs moved out of a consumed [`StreamingColumnCollection`], avoiding
/// per-column clones of retained samples, lexical tallies, and date
/// accumulators when assembling a file report.
#[derive(Debug)]
#[non_exhaustive]
pub struct FinishedStreamingCollection {
    pub profiles: Vec<ColumnProfile>,
    pub samples: HashMap<String, Vec<String>>,
    pub lexical_tallies: HashMap<String, LexicalTally>,
    pub timeliness_tallies: TimelinessTallies,
    pub row_fingerprint: Option<String>,
    pub row_duplicates: Option<RowDuplicateSummary>,
    pub row_completeness: Option<RowCompletenessSummary>,
    pub composite_keys: Vec<crate::CompositeKeySummary>,
    pub groups: Option<ProfileGroups>,
    /// Columns whose whole-table scan matched a sensitive pattern (#1711).
    pub sensitive_columns: HashMap<String, String>,
}

/// Per-group accumulator for row-oriented streaming (`StreamingColumnCollection`).
#[derive(Default)]
struct RowGroupState {
    rows: usize,
    columns: HashMap<String, ColumnState>,
}

impl RowGroupState {
    fn restrict_value_counts(&mut self, value_counts: &BTreeMap<String, usize>) {
        for (name, state) in &mut self.columns {
            state.restrict_value_counts(value_counts.get(name).copied());
        }
    }

    fn restrict_value_bounds(
        &mut self,
        bounds: impl Fn(&str) -> Option<dataprof_core::ValueBounds>,
    ) {
        for (name, state) in &mut self.columns {
            state.restrict_value_bounds(bounds(name));
        }
    }

    fn merge_from(&mut self, other: Self) {
        let self_rows = self.rows;
        let other_rows = other.rows;
        for (name, state) in &mut self.columns {
            if !other.columns.contains_key(name) {
                state.pad_missing(other_rows);
            }
        }
        for (name, mut other_state) in other.columns {
            match self.columns.get_mut(&name) {
                Some(existing) => existing.merge(&other_state),
                None => {
                    other_state.pad_missing(self_rows);
                    self.columns.insert(name, other_state);
                }
            }
        }
        self.rows += other_rows;
    }
}

pub struct StreamingColumnCollection {
    null_values: dataprof_core::NullValues,
    columns: HashMap<String, StreamingStatistics>,
    ordered_names: Vec<String>,
    row_cells: RowCells,
    row_fingerprint: RowFingerprint,
    row_tracker: RowUniquenessTracker,
    row_signature: Option<RowSignature>,
    // Merge needs row counts even for fieldless records without quality.
    rows_seen: usize,
    include_statistics: bool,
    include_patterns: bool,
    include_value_quality: bool,
    locale: Option<Locale>,
    semantic_hints: SemanticHints,
    completeness_tracker: RowCompletenessTracker,
    /// Rows with no source-missing cell (before text null-token matching).
    typed_completeness_tracker: RowCompletenessTracker,
    unique_count_exact_limits: BTreeMap<String, usize>,
    /// Limits for the whole table only, below any explicit one (#1673).
    optional_unique_count_exact_limits: BTreeMap<String, usize>,
    value_counts: BTreeMap<String, usize>,
    value_bounds: BTreeMap<String, dataprof_core::ValueBounds>,
    group_value_bounds: BTreeMap<String, dataprof_core::ValueBounds>,
    composite_keys: crate::CompositeKeyTracker,
    groups: Option<GroupTracker<RowGroupState>>,
    row_ignore_columns: Vec<String>,
    timeliness_window: TimelinessWindow,
    timeliness_clock_mode: TimelinessClockMode,
    temporal_pairs: TemporalPairTracker,
    /// The parsed dates of the record being processed, by position, kept so
    /// a record that introduces a column can replay them into the pair
    /// tracker once every column of the record is registered.
    row_dates: Vec<Option<DualDate>>,
}

impl StreamingColumnCollection {
    pub fn new() -> Self {
        let (timeliness_window, timeliness_clock_mode) =
            TimelinessWindow::from_config(&IsoQualityConfig::default(), None);
        Self {
            columns: HashMap::new(),
            null_values: Default::default(),
            ordered_names: Vec::new(),
            row_cells: RowCells::default(),
            row_fingerprint: RowFingerprint::default(),
            row_tracker: RowUniquenessTracker::default(),
            row_signature: Some(RowSignature::default()),
            rows_seen: 0,
            include_statistics: true,
            include_patterns: true,
            include_value_quality: true,
            locale: None,
            semantic_hints: SemanticHints::default(),
            completeness_tracker: RowCompletenessTracker::default(),
            typed_completeness_tracker: RowCompletenessTracker::default(),
            unique_count_exact_limits: BTreeMap::new(),
            optional_unique_count_exact_limits: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            value_bounds: BTreeMap::new(),
            group_value_bounds: BTreeMap::new(),
            composite_keys: crate::CompositeKeyTracker::default(),
            groups: None,
            row_ignore_columns: Vec::new(),
            timeliness_window,
            timeliness_clock_mode,
            temporal_pairs: TemporalPairTracker::default(),
            row_dates: Vec::new(),
        }
    }

    /// A collection configured from `options`, the one setup every streaming
    /// reader shares, so an option reaches all of them. Register columns after.
    pub fn from_options(options: &AnalysisOptions) -> Self {
        Self::new()
            .with_metric_packs(options)
            .with_locale(options.locale())
            .with_semantic_hints(options.semantic_hints().clone())
            .with_duplicate_rows_exact_limit(options.duplicate_rows_exact_limit())
            .with_null_values(options.null_values().clone())
            .with_unique_count_exact_limits(options.unique_count_exact_limits())
            .with_optional_unique_count_exact_limits(options.optional_unique_count_exact_limits())
            .with_value_counts(options.value_counts())
            .with_value_bounds(options.value_bounds())
            .with_unique_keys(options)
            .with_group_by(options)
            .with_row_ignore_columns(options.row_ignore_columns())
            .with_timeliness(options)
    }

    /// Select scan work before initializing columns. Positive hint bindings
    /// read the numeric rule counts even outside a quality assessment.
    pub fn with_metric_packs(mut self, options: &AnalysisOptions) -> Self {
        let quality = options.include_quality();
        self.include_statistics = options.include_statistics();
        self.include_patterns = options.include_patterns();
        self.include_value_quality =
            quality || !options.semantic_hints().positive_columns.is_empty();
        self.row_signature = quality.then(RowSignature::default);
        self
    }

    fn with_locale(mut self, locale: Option<Locale>) -> Self {
        self.locale = locale;
        self
    }

    fn with_semantic_hints(mut self, hints: SemanticHints) -> Self {
        self.semantic_hints = hints;
        self
    }

    /// Count duplicate rows exactly up to `limit` distinct rows, before any
    /// record is processed. See [`RowUniquenessTracker::with_exact_limit`].
    pub fn with_duplicate_rows_exact_limit(mut self, limit: Option<usize>) -> Self {
        self.row_tracker = RowUniquenessTracker::with_exact_limit(limit);
        self
    }

    /// Configure exact distinct sets before any columns are initialized.
    pub fn with_unique_count_exact_limits(mut self, limits: &BTreeMap<String, usize>) -> Self {
        self.unique_count_exact_limits = limits.clone();
        self
    }

    fn with_optional_unique_count_exact_limits(mut self, limits: &BTreeMap<String, usize>) -> Self {
        self.optional_unique_count_exact_limits = limits.clone();
        self
    }

    /// Configure exact value-counts caps before any columns are initialized.
    pub fn with_value_counts(mut self, limits: &BTreeMap<String, usize>) -> Self {
        self.value_counts = limits.clone();
        self
    }

    pub fn with_value_bounds(
        mut self,
        bounds: &BTreeMap<String, dataprof_core::ValueBounds>,
    ) -> Self {
        self.value_bounds = bounds.clone();
        self
    }

    /// Configure null matching before any columns are initialized.
    pub fn with_null_values(mut self, values: dataprof_core::NullValues) -> Self {
        self.null_values = values;
        self
    }

    /// Configure key tracking before any records are processed.
    pub fn with_unique_keys(mut self, options: &dataprof_core::AnalysisOptions) -> Self {
        self.composite_keys = crate::CompositeKeyTracker::new(options);
        self
    }

    /// Configure grouped profiling before any records are processed (#1154).
    pub fn with_group_by(mut self, options: &dataprof_core::AnalysisOptions) -> Self {
        self.group_value_bounds
            .clone_from(options.group_value_bounds());
        self.groups = options.group_by().map(|column| {
            let tracker = GroupTracker::new(column, options.group_limit());
            if self.columns.contains_key(column) {
                // The column's plan is set, and may record no patterns.
                tracker
            } else {
                tracker.without_written_patterns()
            }
        });
        self
    }

    /// Exclude named columns from whole-row measures (`duplicate_rows` and
    /// `row_fingerprint`) before any records are processed (#1661, #1710).
    pub fn with_row_ignore_columns(mut self, columns: &[String]) -> Self {
        let mut ignored = columns.to_vec();
        ignored.sort();
        ignored.dedup();
        self.row_ignore_columns = ignored;
        self
    }

    fn is_row_ignored(&self, column: &str) -> bool {
        self.row_ignore_columns
            .binary_search_by(|name| name.as_str().cmp(column))
            .is_ok()
    }

    /// Configure the timeliness clock window and declared `temporal_pairs`
    /// before any columns or records are processed (#788 step 4).
    pub fn with_timeliness(mut self, options: &dataprof_core::AnalysisOptions) -> Self {
        let (window, mode) =
            TimelinessWindow::from_config(&IsoQualityConfig::default(), options.reference_date());
        self.timeliness_window = window;
        self.timeliness_clock_mode = mode;
        self.temporal_pairs = TemporalPairTracker::new(&options.semantic_hints().temporal_pairs);
        self
    }

    /// Full-stream repeat counts for the requested groups.
    pub fn composite_key_summaries(
        &self,
    ) -> Result<Vec<crate::CompositeKeySummary>, dataprof_core::DataProfilerError> {
        self.composite_keys.summaries()
    }

    fn track_sensitivity(&self, name: &str) -> bool {
        self.value_counts.contains_key(name)
            || self.value_bounds.contains_key(name)
            || self.group_value_bounds.contains_key(name)
            || self.groups.as_ref().is_some_and(|g| g.column() == name)
            || self.composite_keys.contains(name)
    }

    fn column_plan(&self, name: &str) -> ColumnPlan {
        self.column_plan_with_distinct_limit(
            name,
            self.unique_count_exact_limits
                .get(name)
                .or_else(|| self.optional_unique_count_exact_limits.get(name))
                .copied(),
        )
        .with_track_sensitivity(self.track_sensitivity(name))
    }

    fn group_column_plan(&self, name: &str) -> ColumnPlan {
        self.column_plan_with_distinct_limit(
            name,
            self.unique_count_exact_limits
                .get(name)
                .copied()
                .or(Some(GROUP_EXACT_DISTINCT_LIMIT)),
        )
        .with_value_bounds(self.bounds_in_groups(name))
    }

    /// A group counts against its own rule, or the table's when it has none.
    fn bounds_in_groups(&self, name: &str) -> Option<dataprof_core::ValueBounds> {
        self.group_value_bounds
            .get(name)
            .or_else(|| self.value_bounds.get(name))
            .copied()
    }

    fn column_plan_with_distinct_limit(
        &self,
        name: &str,
        distinct_exact_limit: Option<usize>,
    ) -> ColumnPlan {
        ColumnPlan::for_text(name)
            .with_matcher(self.null_values.for_column(name).clone())
            .with_packs(
                self.include_statistics,
                self.include_patterns,
                self.include_value_quality,
            )
            .with_locale(self.locale)
            .with_identifier(self.semantic_hints.is_identifier_column(name))
            .with_timeliness_window(Some(self.timeliness_window))
            .with_retention(ColumnRetention::bounded(distinct_exact_limit))
            .with_value_counts_limit(self.value_counts.get(name).copied())
            .with_value_bounds(self.value_bounds.get(name).copied())
    }

    fn new_column(&self, name: &str) -> StreamingStatistics {
        StreamingStatistics::from_state(ColumnState::bind(self.column_plan(name)))
    }

    pub fn init_columns(&mut self, headers: &[String]) {
        for header in headers {
            if !self.columns.contains_key(header) {
                self.columns.insert(header.clone(), self.new_column(header));
                self.ordered_names.push(header.clone());
            }
        }
        self.temporal_pairs.register_columns(headers);
    }

    /// Add a column discovered after `prior_rows` records have already passed.
    ///
    /// JSON objects may introduce keys at any point in a stream. Those earlier
    /// objects are missing the new key, so the column must start with matching
    /// total/null counters rather than looking shorter and more complete than
    /// the dataset.
    pub fn init_column_with_missing(&mut self, header: &str, prior_rows: usize) {
        if self.insert_missing_column(header, prior_rows) {
            self.temporal_pairs.register_column(header);
        }
    }

    /// [`Self::init_column_with_missing`] for every column one record
    /// introduces, registering them with the start/end pair tracker in one
    /// call, so a wide record recomputes the candidate pairs once rather
    /// than once per column.
    pub fn init_columns_with_missing(&mut self, headers: &[String], prior_rows: usize) {
        let mut added = false;
        for header in headers {
            added |= self.insert_missing_column(header, prior_rows);
        }
        if added {
            self.temporal_pairs.register_columns(headers);
        }
    }

    /// Insert a column padded with `prior_rows` missing values; `false` when
    /// it already exists.
    fn insert_missing_column(&mut self, header: &str, prior_rows: usize) -> bool {
        if self.columns.contains_key(header) {
            return false;
        }

        let stats = StreamingStatistics::from_state(ColumnState::bind_with_missing(
            self.column_plan(header),
            prior_rows,
        ));
        self.columns.insert(header.to_string(), stats);
        self.ordered_names.push(header.to_string());
        if prior_rows > 0 {
            self.completeness_tracker.invalidate_completed_rows();
            self.typed_completeness_tracker.invalidate_completed_rows();
        }
        true
    }

    pub fn process_record<I>(&mut self, headers: &[String], values: I)
    where
        I: IntoIterator<Item = String>,
    {
        self.process_record_with_containers(headers, values, &[]);
    }

    /// [`process_record`](Self::process_record) for a record whose fields at
    /// `containers` (positions in `headers`) were JSON objects or arrays,
    /// given as their text. Their statistics read the text like any other
    /// value; only the row signature tells them apart from a string that
    /// spells the same text (#945).
    pub fn process_record_with_containers<I>(
        &mut self,
        headers: &[String],
        values: I,
        containers: &[usize],
    ) where
        I: IntoIterator<Item = String>,
    {
        if self.groups.is_none() {
            let mut row_has_null = false;
            let mut row_has_missing = false;
            let mut values = values.into_iter();
            let track_pairs = self.temporal_pairs.is_enabled();
            let mut introduced_column = false;
            self.row_dates.clear();

            // Headers define the row schema. A missing trailing field beyond the
            // iterator is structural absence rather than a present empty string.
            for (position, header) in headers.iter().enumerate() {
                let owned = values.next();
                let cell = match owned.as_deref() {
                    Some(value) => {
                        if containers.contains(&position) {
                            IngestedCell::container(value)
                        } else {
                            IngestedCell::present_text(value)
                        }
                    }
                    None => IngestedCell::absent(),
                };
                self.observe_record_cell(
                    header,
                    cell,
                    track_pairs,
                    &mut row_has_null,
                    &mut row_has_missing,
                    &mut introduced_column,
                );
            }

            self.finish_record_row(headers, row_has_null, row_has_missing, introduced_column);
            return;
        }

        let owned: Vec<String> = values.into_iter().take(headers.len()).collect();
        let cells: Vec<IngestedCell<'_>> = (0..headers.len())
            .map(|position| match owned.get(position) {
                Some(value) if containers.contains(&position) => IngestedCell::container(value),
                Some(value) => IngestedCell::present_text(value),
                None => IngestedCell::absent(),
            })
            .collect();
        self.process_ingested_record_slice(headers, &cells);
    }

    /// Process one record of borrowed [`IngestedCell`] values aligned to
    /// `headers`, without per-cell allocation. Trailing columns past `cells`
    /// are recorded as [`IngestedCell::absent`].
    #[doc(hidden)]
    pub fn process_ingested_record<'a, I>(&mut self, headers: &[String], cells: I)
    where
        I: IntoIterator<Item = IngestedCell<'a>>,
    {
        if self.groups.is_none() {
            let mut row_has_null = false;
            let mut row_has_missing = false;
            let mut cells = cells.into_iter();
            let track_pairs = self.temporal_pairs.is_enabled();
            let mut introduced_column = false;
            self.row_dates.clear();

            for header in headers {
                let cell = cells.next().unwrap_or_else(IngestedCell::absent);
                self.observe_record_cell(
                    header,
                    cell,
                    track_pairs,
                    &mut row_has_null,
                    &mut row_has_missing,
                    &mut introduced_column,
                );
            }

            self.finish_record_row(headers, row_has_null, row_has_missing, introduced_column);
            return;
        }

        let mut iter = cells.into_iter();
        let row_cells: Vec<IngestedCell<'a>> = (0..headers.len())
            .map(|_| iter.next().unwrap_or_else(IngestedCell::absent))
            .collect();
        self.process_ingested_record_slice(headers, &row_cells);
    }

    fn process_ingested_record_slice(
        &mut self,
        headers: &[String],
        row_cells: &[IngestedCell<'_>],
    ) {
        let mut row_has_null = false;
        let mut row_has_missing = false;
        let track_pairs = self.temporal_pairs.is_enabled();
        let mut introduced_column = false;
        self.row_dates.clear();

        for (header, &cell) in headers.iter().zip(row_cells) {
            self.observe_record_cell(
                header,
                cell,
                track_pairs,
                &mut row_has_null,
                &mut row_has_missing,
                &mut introduced_column,
            );
        }

        self.finish_record_row(headers, row_has_null, row_has_missing, introduced_column);

        let Some(mut groups) = self.groups.take() else {
            return;
        };
        let key_cell = headers
            .iter()
            .position(|name| name == groups.column())
            .map_or_else(IngestedCell::absent, |idx| row_cells[idx]);

        if key_cell.is_container() {
            groups.mark_unsupported();
        } else if groups.is_active() {
            let matcher = self.null_values.for_column(groups.column());
            let bucket = match matcher.as_present(key_cell) {
                None => groups.observe_null(RowGroupState::default),
                Some(raw) => groups.observe_present_text(raw, RowGroupState::default),
            };
            if let Some(bucket_idx) = bucket {
                let group = groups.group_mut(bucket_idx);
                let prior_rows = group.rows;
                for (header, &cell) in headers.iter().zip(row_cells) {
                    let col = group.columns.entry(header.clone()).or_insert_with(|| {
                        ColumnState::bind_with_missing(self.group_column_plan(header), prior_rows)
                    });
                    col.observe_cell(cell);
                }
                if group.columns.len() > headers.len() {
                    let present: HashSet<&str> = headers.iter().map(String::as_str).collect();
                    for (name, col) in &mut group.columns {
                        if !present.contains(name.as_str()) {
                            col.pad_missing(1);
                        }
                    }
                }
                group.rows += 1;
            }
        }
        self.groups = Some(groups);
    }

    fn observe_record_cell(
        &mut self,
        header: &String,
        cell: IngestedCell<'_>,
        track_pairs: bool,
        row_has_null: &mut bool,
        row_has_missing: &mut bool,
        introduced_column: &mut bool,
    ) {
        let ignored_for_row = self.is_row_ignored(header);
        let stats = if let Some(stats) = self.columns.get_mut(header) {
            stats
        } else {
            self.ordered_names.push(header.clone());
            self.temporal_pairs.register_column(header);
            *introduced_column = true;
            let stats = self.new_column(header);
            self.columns.entry(header.clone()).or_insert(stats)
        };
        let observation = stats.state.observe_cell(cell);
        let present = observation.present;
        if present.is_some() && !ignored_for_row {
            self.row_cells.observe(&stats.state);
        }
        if let Some(signature) = &mut self.row_signature {
            *row_has_missing |= cell.is_missing();
            *row_has_null |= present.is_none();
            if !ignored_for_row {
                signature.push_cell(cell, present.is_some());
            }
        }
        if self.composite_keys.is_enabled() {
            if cell.is_container() {
                self.composite_keys.unsupported_field(header);
            } else {
                self.composite_keys
                    .present_text_field(header, present, false);
            }
        }
        let parsed_date = observation.parsed_date;
        self.row_dates.push(parsed_date);
        if track_pairs || self.temporal_pairs.is_enabled() {
            self.temporal_pairs.record_date(header, parsed_date);
        }
    }

    fn finish_record_row(
        &mut self,
        headers: &[String],
        row_has_null: bool,
        row_has_missing: bool,
        introduced_column: bool,
    ) {
        // A fieldless JSON object is still a record. If a column appears
        // later, init_column_with_missing marks these earlier rows incomplete;
        // their empty signatures already match rows of trailing absent fields.
        self.rows_seen += 1;
        self.row_fingerprint.observe(&mut self.row_cells);
        if let Some(signature) = &mut self.row_signature {
            self.row_tracker.observe_buffer(signature);
            self.completeness_tracker.observe(row_has_null);
            self.typed_completeness_tracker.observe(row_has_missing);
        }
        self.composite_keys.finish_row();
        // A column registered mid-record can form a pair with a column read
        // earlier in the same record, whose date had no slot yet: replay the
        // record's dates so its first row is compared too.
        if introduced_column && self.temporal_pairs.is_enabled() {
            for (header, date) in headers.iter().zip(&self.row_dates) {
                self.temporal_pairs.record_date(header, *date);
            }
        }
        self.temporal_pairs.finish_row();
    }

    /// Full-stream complete-record counts based on source presence alone
    /// (before text null-vocabulary matching).
    #[doc(hidden)]
    pub fn typed_row_completeness_summary(&self) -> Option<RowCompletenessSummary> {
        self.typed_completeness_tracker.summary()
    }

    /// The whole-row fingerprint of the rows observed so far, as
    /// [`Self::finish_with_options`] would record it.
    pub fn row_fingerprint(&self) -> Option<String> {
        self.row_fingerprint.clone().finish(
            self.columns
                .iter()
                .filter(|(name, _)| !self.is_row_ignored(name))
                .map(|(_, stats)| &stats.state),
        )
    }

    /// Full-stream row-duplicate counts, or `None` when no rows were seen.
    pub fn row_duplicate_summary(&self) -> Option<RowDuplicateSummary> {
        self.row_tracker.summary()
    }

    /// Full-stream complete-record counts, or `None` when no rows were seen.
    pub fn row_completeness_summary(&self) -> Option<RowCompletenessSummary> {
        self.completeness_tracker.summary()
    }

    /// Per-column lexical and quality counters accumulated over every scanned
    /// value (#788 steps 2–3).
    pub fn lexical_tallies(&self) -> HashMap<String, LexicalTally> {
        self.columns
            .iter()
            .map(|(name, stats)| (name.clone(), stats.lexical_tally().clone()))
            .collect()
    }

    /// Full-stream timeliness accumulators (per-column date accumulators and
    /// row-level start/end pair counts) over every scanned value and row
    /// (#788 step 4).
    pub fn timeliness_tallies(&self) -> TimelinessTallies {
        TimelinessTallies {
            columns: self
                .columns
                .iter()
                .map(|(name, stats)| (name.clone(), stats.date_statistics().clone()))
                .collect(),
            pairs: self.temporal_pairs.finish(),
            clock_mode: self.timeliness_clock_mode,
            window: self.timeliness_window,
        }
    }

    pub fn get_column_stats(&self, column_name: &str) -> Option<&StreamingStatistics> {
        self.columns.get(column_name)
    }

    #[doc(hidden)]
    pub fn get_column_state(&self, column_name: &str) -> Option<&ColumnState> {
        self.columns
            .get(column_name)
            .map(StreamingStatistics::as_state)
    }

    /// Consume this collection and finish every column in source order, moving
    /// retained samples, lexical tallies and date accumulators without cloning.
    pub fn finish_with_options(
        mut self,
        options: &AnalysisOptions,
    ) -> Result<FinishedStreamingCollection, DataProfilerError> {
        let composite_keys = self.composite_keys.summaries()?;
        for stats in self.columns.values() {
            stats.state.validate_value_counts()?;
        }
        let groups = if let Some(groups) = self.groups.take() {
            let ordered_names = self.ordered_names.clone();
            let skip_statistics = !options.include_statistics();
            let skip_patterns = !options.include_patterns();
            let locale = options.locale();
            let hints = options.semantic_hints();
            let plans: HashMap<String, ColumnPlan> = ordered_names
                .iter()
                .map(|name| (name.clone(), self.group_column_plan(name)))
                .collect();
            let group_sensitive = self
                .columns
                .get(groups.column())
                .and_then(|stats| stats.state.sensitive_pattern(locale));
            Some(groups.finish_with_sensitive(
                locale,
                group_sensitive.as_deref(),
                RowGroupState::merge_from,
                |mut group| {
                    let profiles = ordered_names
                        .iter()
                        .map(|name| {
                            let state = group.columns.remove(name).unwrap_or_else(|| {
                                ColumnState::bind_with_missing(plans[name].clone(), group.rows)
                            });
                            state
                                .finish_with(
                                    name,
                                    skip_statistics,
                                    skip_patterns,
                                    locale,
                                    hints.is_identifier_column(name),
                                )
                                .profile
                        })
                        .collect();
                    (group.rows, profiles)
                },
            )?)
        } else {
            None
        };
        let row_duplicates = self.row_tracker.summary();
        let row_completeness = self.completeness_tracker.summary();
        let ignored = &self.row_ignore_columns;
        let row_fingerprint = self.row_fingerprint.finish(
            self.columns
                .iter()
                .filter(|(name, _)| {
                    ignored
                        .binary_search_by(|col| col.as_str().cmp(name.as_str()))
                        .is_err()
                })
                .map(|(_, stats)| &stats.state),
        );
        let states = self.ordered_names.into_iter().filter_map(|name| {
            self.columns
                .remove(&name)
                .map(|stats| (name, stats.into_state()))
        });
        let mut finished = FinishedStreamingCollection::from_states(
            states,
            options,
            true,
            TimelinessTallies {
                columns: HashMap::new(),
                pairs: self.temporal_pairs.finish(),
                clock_mode: self.timeliness_clock_mode,
                window: self.timeliness_window,
            },
            row_duplicates,
            row_completeness,
            composite_keys,
        );
        finished.row_fingerprint = row_fingerprint;
        finished.groups = groups;
        Ok(finished)
    }

    pub fn column_names(&self) -> Vec<String> {
        self.ordered_names.clone()
    }

    /// Number of group buckets currently retained in memory (0 when not
    /// grouping or once the group cap is exceeded).
    #[doc(hidden)]
    pub fn groups_held_count(&self) -> usize {
        self.groups
            .as_ref()
            .map_or(0, GroupTracker::held_bucket_count)
    }

    /// Retain only the selected columns, preserving their source order.
    ///
    /// Parsers call this after validating the selection against the complete
    /// source schema. Row-level trackers intentionally remain unchanged; a
    /// projected report withholds the row-level quality dimensions because
    /// their meaning changes when columns are removed.
    pub fn retain_columns(&mut self, names: &[String]) {
        let selected = names.iter().map(String::as_str).collect::<HashSet<_>>();
        self.columns
            .retain(|name, _| selected.contains(name.as_str()));
        self.ordered_names
            .retain(|name| selected.contains(name.as_str()));
        self.temporal_pairs.retain_columns(names);
        if let Some(groups) = &mut self.groups {
            for group in groups.groups_mut() {
                group
                    .columns
                    .retain(|name, _| selected.contains(name.as_str()));
            }
        }
    }

    /// Fold another collection into this one, as if a single pass had read
    /// both sides.
    ///
    /// The merged profile describes the union of the two schemas, and three
    /// consequences of that are each a silently wrong number when skipped:
    ///
    /// - A column only one side saw has to join `ordered_names`, or
    ///   [`Self::column_names`] omits it and the column vanishes from the
    ///   report while its statistics sit unreachable in the map.
    /// - That column is absent from every record the *other* side read, so it
    ///   is padded with those rows as missing values, the way
    ///   [`Self::init_column_with_missing`] pads a key that appears mid-stream.
    ///   Skipping the padding leaves the column looking shorter and more
    ///   complete than the dataset.
    /// - Rows counted complete against the narrower schema are not complete
    ///   against the union, so that side's complete-row count is invalidated
    ///   for the same reason.
    ///
    /// Row signatures are built per record from that record's own headers, and
    /// encode values only. Two sides that read different columns, or the same
    /// columns in a different order, therefore sign different rows identically.
    /// Those signatures cannot be rebuilt against the union schema once folded
    /// into the estimator, so the merged duplicate count is withheld rather
    /// than reported wrong.
    pub fn merge(&mut self, other: StreamingColumnCollection) {
        self.row_fingerprint.merge(other.row_fingerprint);
        let self_rows = self.rows_seen;
        let other_rows = other.rows_seen;
        assert_eq!(self.row_signature.is_some(), other.row_signature.is_some());
        assert_eq!(self.include_patterns, other.include_patterns);
        assert_eq!(self.include_value_quality, other.include_value_quality);

        assert_eq!(
            self.null_values, other.null_values,
            "cannot merge different null vocabularies"
        );
        if self_rows > 0 && other_rows > 0 {
            assert_eq!(
                self.row_ignore_columns, other.row_ignore_columns,
                "cannot merge different row_ignore_columns"
            );
        }
        let StreamingColumnCollection {
            null_values: _,
            columns,
            ordered_names,
            row_tracker,
            include_statistics,
            include_patterns: _,
            include_value_quality: _,
            locale,
            semantic_hints,
            mut completeness_tracker,
            mut typed_completeness_tracker,
            unique_count_exact_limits,
            optional_unique_count_exact_limits,
            value_counts,
            value_bounds,
            group_value_bounds,
            composite_keys,
            groups,
            row_ignore_columns,
            timeliness_window,
            timeliness_clock_mode,
            temporal_pairs,
            ..
        } = other;

        // The merged row hashes and signatures were made under the lists of the side with rows.
        if self_rows == 0 && (other_rows > 0 || self.row_ignore_columns.is_empty()) {
            self.row_ignore_columns = row_ignore_columns;
        }

        if self_rows == 0 && self.columns.is_empty() && self.unique_count_exact_limits.is_empty() {
            self.include_statistics = include_statistics;
            self.unique_count_exact_limits = unique_count_exact_limits;
            self.optional_unique_count_exact_limits = optional_unique_count_exact_limits;
            if self.group_value_bounds.is_empty() {
                self.group_value_bounds = group_value_bounds;
            }
            if self.value_bounds.is_empty() {
                self.value_bounds = value_bounds;
            }
            if self.value_counts.is_empty() {
                self.value_counts = value_counts;
            }
            self.timeliness_window = timeliness_window;
            self.timeliness_clock_mode = timeliness_clock_mode;
            self.locale = locale;
            self.semantic_hints = semantic_hints;
        }

        // Signatures are positional over the record's own non-ignored headers,
        // so they only mean the same thing on both sides when both signed the
        // same columns in the same order. Captured before the orders are joined.
        let is_ignored = |name: &String| {
            self.row_ignore_columns
                .binary_search_by(|col| col.as_str().cmp(name.as_str()))
                .is_ok()
        };
        let schemas_match = self
            .ordered_names
            .iter()
            .filter(|name| !is_ignored(name))
            .eq(ordered_names.iter().filter(|name| !is_ignored(name)));

        // Captured before the incoming columns are inserted below.
        let self_was_fresh = self_rows == 0 && self.columns.is_empty();

        // A column this side saw and the other did not is absent from every
        // record the other side read.
        let mut other_lacks_columns = false;
        for (column_name, stats) in self.columns.iter_mut() {
            if columns.contains_key(column_name) {
                continue;
            }
            other_lacks_columns = true;
            stats.state.pad_missing(other_rows);
        }

        // Columns the other side introduces keep its discovery order, appended
        // after the ones already known here. Names carry the order; the map
        // carries the statistics, and the two always hold the same keys.
        let mut self_lacks_columns = false;
        for column_name in &ordered_names {
            if !self.columns.contains_key(column_name) {
                self.ordered_names.push(column_name.clone());
                self_lacks_columns = true;
            }
        }

        for (column_name, other_stats) in columns {
            match self.columns.get_mut(&column_name) {
                Some(existing_stats) => existing_stats.merge(&other_stats),
                None => {
                    let mut stats = other_stats;
                    // Records this side already read had no such field.
                    stats.state.pad_missing(self_rows);
                    stats
                        .state
                        .restrict_value_counts(self.value_counts.get(&column_name).copied());
                    stats
                        .state
                        .restrict_value_bounds(self.value_bounds.get(&column_name).copied());
                    self.columns.insert(column_name, stats);
                }
            }
        }

        if self_lacks_columns && self_rows > 0 {
            self.completeness_tracker.invalidate_completed_rows();
            self.typed_completeness_tracker.invalidate_completed_rows();
        }
        if other_lacks_columns && other_rows > 0 {
            completeness_tracker.invalidate_completed_rows();
            typed_completeness_tracker.invalidate_completed_rows();
        }

        self.completeness_tracker.merge(&completeness_tracker);
        self.typed_completeness_tracker
            .merge(&typed_completeness_tracker);
        self.rows_seen += other_rows;
        self.row_tracker.merge(&row_tracker);
        if self_rows == 0 && !self.composite_keys.is_enabled() {
            self.composite_keys = composite_keys;
        } else {
            self.composite_keys.merge(composite_keys);
        }
        let own_value_counts = self.value_counts.clone();
        let mut groups = groups;
        if let Some(incoming) = &mut groups {
            // Every incoming group takes this side's requests, also one whose
            // key is new here and is adopted without a merge.
            for group in incoming.groups_mut() {
                group.restrict_value_counts(&own_value_counts);
                group.restrict_value_bounds(|name| self.bounds_in_groups(name));
            }
        }
        if self_was_fresh && self.groups.is_none() {
            self.groups = groups;
        } else {
            match (&mut self.groups, groups) {
                (Some(left), Some(right)) if left.column() == right.column() => {
                    left.merge(right, RowGroupState::merge_from);
                }
                (Some(_), None) if other_rows == 0 => {}
                // Rows read without grouping (or under another grouping column)
                // leave no complete grouped list.
                _ => self.groups = None,
            }
        }
        self.temporal_pairs.merge(&temporal_pairs);
        // Only a side that signed rows can make them incomparable, so folding
        // a partition into a fresh accumulator stays a plain accumulation.
        if self_rows > 0 && other_rows > 0 && !schemas_match {
            self.row_tracker.mark_incomparable();
        }
    }
}

impl Default for StreamingColumnCollection {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod row_tracker_tests {
    use super::*;

    fn record(collection: &mut StreamingColumnCollection, headers: &[String], values: &[&str]) {
        collection.process_record(headers, values.iter().map(|v| v.to_string()));
    }

    fn completeness(collection: &StreamingColumnCollection) -> (usize, usize) {
        let summary = collection
            .row_completeness_summary()
            .expect("rows were observed");
        (summary.complete_rows, summary.rows_checked)
    }

    /// Include the date statistics' year maps in the heap estimate.
    #[test]
    fn memory_usage_counts_the_date_statistics() {
        let mut stats = StreamingStatistics::new();
        for year in 1000..3000 {
            stats.update(&format!("{year}-01-05"));
        }
        let dates = stats.date_statistics().heap_bytes();
        assert!(dates > 0);
        assert!(stats.memory_usage_bytes() >= std::mem::size_of::<StreamingStatistics>() + dates);
    }

    #[test]
    fn test_complete_rows_count_rows_not_null_cells() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut collection = StreamingColumnCollection::new();
        // Both nulls land in the same row, so 3 of 4 rows are complete. Per
        // column the nulls total 2, which the cell-based lower bound would
        // read as only 2 complete rows.
        record(&mut collection, &headers, &["", ""]);
        record(&mut collection, &headers, &["x", "1"]);
        record(&mut collection, &headers, &["y", "2"]);
        record(&mut collection, &headers, &["z", "3"]);

        assert_eq!(completeness(&collection), (3, 4));
    }

    #[test]
    fn test_null_like_tokens_make_a_row_incomplete() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut collection = StreamingColumnCollection::new();
        // The column counters treat these as nulls, so the record count must
        // too, or the two halves of the dimension describe different data.
        record(&mut collection, &headers, &["x", "NULL"]);
        record(&mut collection, &headers, &["y", "NaN"]);
        record(&mut collection, &headers, &["z", "  "]);
        record(&mut collection, &headers, &["w", "3"]);

        assert_eq!(completeness(&collection), (1, 4));
    }

    #[test]
    fn test_ragged_rows_are_incomplete() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut collection = StreamingColumnCollection::new();
        record(&mut collection, &headers, &["x"]);
        record(&mut collection, &headers, &["y", "1"]);

        assert_eq!(completeness(&collection), (1, 2));
    }

    #[test]
    fn test_a_late_column_makes_earlier_rows_incomplete() {
        let mut collection = StreamingColumnCollection::new();
        let first = vec!["a".to_string()];
        record(&mut collection, &first, &["x"]);
        record(&mut collection, &first, &["y"]);
        assert_eq!(completeness(&collection), (2, 2));

        // A JSON object introduces `b` on the third record. The first two
        // records never carried it, so neither of them was complete.
        collection.init_column_with_missing("b", 2);
        let both = vec!["a".to_string(), "b".to_string()];
        record(&mut collection, &both, &["z", "1"]);

        assert_eq!(completeness(&collection), (1, 3));
    }

    #[test]
    fn test_no_rows_means_no_completeness_summary() {
        let collection = StreamingColumnCollection::new();
        assert!(collection.row_completeness_summary().is_none());
    }

    #[test]
    fn test_exact_duplicates_including_null_rows() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut collection = StreamingColumnCollection::new();
        record(&mut collection, &headers, &["x", ""]);
        record(&mut collection, &headers, &["x", ""]);
        record(&mut collection, &headers, &["x", "1"]);
        record(&mut collection, &headers, &["", ""]);

        let summary = collection
            .row_duplicate_summary()
            .expect("rows were observed");
        assert_eq!(summary.rows_checked, 4);
        // Null-like values are part of the row identity: the per-column
        // reservoirs drop them, but the row tracker must not.
        assert_eq!(summary.duplicate_rows, 1);
        assert!(!summary.approximate);
    }

    #[test]
    fn test_field_boundaries_are_unambiguous() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut collection = StreamingColumnCollection::new();
        record(&mut collection, &headers, &["ab", "c"]);
        record(&mut collection, &headers, &["a", "bc"]);

        let summary = collection
            .row_duplicate_summary()
            .expect("rows were observed");
        assert_eq!(
            summary.duplicate_rows, 0,
            "different field splits must not collide"
        );
    }

    #[test]
    fn test_ragged_rows_normalize_missing_trailing_fields() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut collection = StreamingColumnCollection::new();
        record(&mut collection, &headers, &["x"]);
        record(&mut collection, &headers, &["x", ""]);

        let summary = collection
            .row_duplicate_summary()
            .expect("rows were observed");
        assert_eq!(summary.rows_checked, 2);
        assert_eq!(summary.duplicate_rows, 1);
        assert_eq!(
            collection
                .get_column_stats("b")
                .expect("column b")
                .null_count,
            2
        );
    }

    #[test]
    fn test_trailing_null_like_token_is_not_trimmed() {
        // Only an exactly empty field is absent. A trailing "null" or " " is
        // a value the row holds, and `is_null_like_token` matches both;
        // trimming on that broader rule would collapse these rows against the
        // absent-field one and report duplicates that are not there.
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut collection = StreamingColumnCollection::new();
        record(&mut collection, &headers, &["x", "null"]);
        record(&mut collection, &headers, &["x", " "]);
        record(&mut collection, &headers, &["x", ""]);

        let summary = collection
            .row_duplicate_summary()
            .expect("rows were observed");
        assert_eq!(summary.duplicate_rows, 0);
    }

    #[test]
    fn test_late_column_does_not_split_identical_rows() {
        // A JSON key discovered mid-stream appends a column. Rows read before
        // and after that point are signed against header lists of different
        // lengths, and two identical records must still count as duplicates.
        let mut collection = StreamingColumnCollection::new();
        let short = vec!["a".to_string()];
        let wide = vec!["a".to_string(), "b".to_string()];

        record(&mut collection, &short, &["x"]);
        collection.init_column_with_missing("b", 1);
        record(&mut collection, &wide, &["x", "y"]);
        record(&mut collection, &wide, &["x", ""]);

        let summary = collection
            .row_duplicate_summary()
            .expect("rows were observed");
        assert_eq!(summary.rows_checked, 3);
        assert_eq!(
            summary.duplicate_rows, 1,
            "rows 1 and 3 hold the same data; they differ only in how many \
             columns had been discovered when each was read"
        );
    }

    #[test]
    fn test_late_column_in_the_middle_does_not_split_identical_rows() {
        // A second late key pushes the first one away from the end, so the
        // absent field sits in the middle of the later signatures.
        let mut collection = StreamingColumnCollection::new();
        let one = vec!["a".to_string()];
        let two = vec!["a".to_string(), "b".to_string()];
        let three = vec!["a".to_string(), "b".to_string(), "c".to_string()];

        record(&mut collection, &one, &["1"]);
        collection.init_column_with_missing("b", 1);
        record(&mut collection, &two, &["1", "2"]);
        collection.init_column_with_missing("c", 2);
        record(&mut collection, &three, &["1", "", "3"]);
        record(&mut collection, &three, &["1", "", ""]);

        let summary = collection
            .row_duplicate_summary()
            .expect("rows were observed");
        assert_eq!(summary.rows_checked, 4);
        assert_eq!(summary.duplicate_rows, 1, "row 4 repeats row 1");
    }

    #[test]
    fn test_no_rows_means_no_summary() {
        let collection = StreamingColumnCollection::new();
        assert!(collection.row_duplicate_summary().is_none());
    }

    #[test]
    fn a_column_longer_than_the_reservoir_keeps_an_exact_count() {
        // The engine used to go approximate as soon as a column outgrew its
        // 10,000-value reservoir: a one-value column over 20,000 rows was an
        // estimate, and 50,000 unique ids read 50,755.
        let mut constant = StreamingStatistics::new();
        let mut ids = StreamingStatistics::new();
        for id in 0..50_000 {
            constant.update("v1");
            ids.update(&id.to_string());
        }
        assert!(!constant.unique_count_is_approximate());
        assert_eq!(constant.unique_count(), 1);
        assert!(!ids.unique_count_is_approximate());
        assert_eq!(ids.unique_count(), 50_000);
    }

    #[test]
    fn test_spills_to_approximate_beyond_distinct_threshold() {
        let headers = vec!["n".to_string()];
        let mut collection = StreamingColumnCollection::new();
        let distinct = dataprof_metrics::EXACT_CARDINALITY_THRESHOLD + 500;
        for i in 0..distinct {
            record(&mut collection, &headers, &[&i.to_string()]);
        }
        // Every row twice: duplicates == distinct.
        for i in 0..distinct {
            record(&mut collection, &headers, &[&i.to_string()]);
        }

        let summary = collection
            .row_duplicate_summary()
            .expect("rows were observed");
        assert!(summary.approximate, "past the threshold the count is HLL");
        assert_eq!(summary.rows_checked, distinct * 2);
        let error = (summary.duplicate_rows as f64 - distinct as f64).abs() / distinct as f64;
        assert!(
            error < 0.05,
            "estimated {} duplicates for {distinct} true, off by {error:.4}",
            summary.duplicate_rows
        );
    }

    #[test]
    fn test_merge_combines_row_trackers() {
        let headers = vec!["a".to_string()];
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &headers, &["x"]);
        record(&mut left, &headers, &["y"]);
        record(&mut right, &headers, &["x"]);

        left.merge(right);
        let summary = left.row_duplicate_summary().expect("rows were observed");
        assert_eq!(summary.rows_checked, 3);
        assert_eq!(summary.duplicate_rows, 1);
    }

    #[test]
    fn test_merge_keeps_columns_only_the_other_side_saw() {
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &["a".to_string()], &["1"]);
        record(&mut right, &["b".to_string()], &["2"]);

        left.merge(right);

        // A column reachable in the map but missing from the order is a column
        // the report never renders.
        assert_eq!(left.column_names(), vec!["a".to_string(), "b".to_string()]);
        assert!(left.get_column_stats("b").is_some());
    }

    #[test]
    fn test_merge_pads_columns_the_other_side_never_saw() {
        let left_headers = vec!["a".to_string()];
        let right_headers = vec!["a".to_string(), "b".to_string()];
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &left_headers, &["1"]);
        record(&mut left, &left_headers, &["2"]);
        record(&mut right, &right_headers, &["3", "x"]);

        left.merge(right);

        let b = left.get_column_stats("b").expect("column b survived");
        // Three records in the merged dataset, two of which had no `b` at all.
        assert_eq!(b.count, 3);
        assert_eq!(b.null_count, 2);

        let a = left.get_column_stats("a").expect("column a");
        assert_eq!(a.count, 3);
        assert_eq!(a.null_count, 0);
    }

    #[test]
    fn test_merge_combines_completeness() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &headers, &["1", "2"]);
        record(&mut left, &headers, &["3", ""]);
        record(&mut right, &headers, &["4", "5"]);

        left.merge(right);

        assert_eq!(completeness(&left), (2, 3));
    }

    #[test]
    fn test_merge_invalidates_completeness_for_the_narrower_side() {
        let left_headers = vec!["a".to_string()];
        let right_headers = vec!["a".to_string(), "b".to_string()];
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &left_headers, &["1"]);
        record(&mut right, &right_headers, &["2", "y"]);

        left.merge(right);

        // The left record has no `b`, so it is not complete against the union.
        assert_eq!(completeness(&left), (1, 2));
    }

    #[test]
    fn test_merge_withholds_duplicates_when_schemas_differ() {
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &["a".to_string()], &["x"]);
        record(&mut right, &["b".to_string()], &["x"]);

        left.merge(right);

        // Both rows sign as "1:x", so the count would claim one duplicate,
        // while under the union schema the rows differ in every field.
        assert!(left.row_duplicate_summary().is_none());
    }

    #[test]
    fn test_merge_withholds_duplicates_when_column_order_differs() {
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &["a".to_string(), "b".to_string()], &["x", "y"]);
        record(&mut right, &["b".to_string(), "a".to_string()], &["x", "y"]);

        left.merge(right);

        // Same columns, opposite order: the two signatures collide on rows
        // that hold the values the other way round.
        assert!(left.row_duplicate_summary().is_none());
    }

    #[test]
    fn test_merge_keeps_duplicates_when_schemas_match() {
        let headers = vec!["a".to_string(), "b".to_string()];
        let mut left = StreamingColumnCollection::new();
        let mut right = StreamingColumnCollection::new();
        record(&mut left, &headers, &["x", "y"]);
        record(&mut right, &headers, &["x", "y"]);

        left.merge(right);

        let summary = left
            .row_duplicate_summary()
            .expect("one schema on both sides");
        assert_eq!(summary.rows_checked, 2);
        assert_eq!(summary.duplicate_rows, 1);
    }

    #[test]
    fn test_merge_into_an_empty_accumulator_keeps_duplicates() {
        let headers = vec!["a".to_string()];
        let mut accumulator = StreamingColumnCollection::new();
        let mut partition = StreamingColumnCollection::new();
        record(&mut partition, &headers, &["x"]);
        record(&mut partition, &headers, &["x"]);

        // A reduce starts from an empty accumulator. That is not a schema
        // mismatch: the empty side signed nothing to be confused with.
        accumulator.merge(partition);

        let summary = accumulator
            .row_duplicate_summary()
            .expect("the empty side contributed no signatures");
        assert_eq!(summary.rows_checked, 2);
        assert_eq!(summary.duplicate_rows, 1);
    }

    /// Merging partitions must produce the profile a single pass would.
    ///
    /// This is the acceptance criterion for any distributed profiling path:
    /// without it, the numbers silently depend on how the input was split.
    #[test]
    fn test_merged_partitions_match_a_single_pass() {
        let headers = vec!["id".to_string(), "city".to_string(), "score".to_string()];
        let rows: Vec<[String; 3]> = (0..300)
            .map(|index| {
                [
                    format!("{}", index % 10),
                    ["Rome", "Milan", "Turin", ""][index % 4].to_string(),
                    format!("{}.5", index % 5),
                ]
            })
            .collect();

        let mut single = StreamingColumnCollection::new();
        for row in &rows {
            single.process_record(&headers, row.iter().cloned());
        }

        // Seven partitions over 300 rows, so the split is uneven.
        let mut partitions: Vec<StreamingColumnCollection> =
            (0..7).map(|_| StreamingColumnCollection::new()).collect();
        for (index, row) in rows.iter().enumerate() {
            partitions[index % 7].process_record(&headers, row.iter().cloned());
        }
        let mut merged = partitions.remove(0);
        for partition in partitions {
            merged.merge(partition);
        }

        assert_eq!(merged.column_names(), single.column_names());
        for name in single.column_names() {
            let expected = single.get_column_stats(&name).expect("single-pass column");
            let actual = merged.get_column_stats(&name).expect("merged column");
            assert_eq!(actual.count, expected.count, "count for {name}");
            assert_eq!(actual.null_count, expected.null_count, "nulls for {name}");
            assert_eq!(
                actual.unique_count(),
                expected.unique_count(),
                "distinct for {name}"
            );
            assert_eq!(actual.min(), expected.min(), "min for {name}");
            assert_eq!(actual.max(), expected.max(), "max for {name}");
            assert!(
                (actual.mean() - expected.mean()).abs() < 1e-9,
                "mean for {name}"
            );
            assert!(
                (actual.variance() - expected.variance()).abs() < 1e-9,
                "variance for {name}"
            );
        }

        let merged_rows = merged.row_completeness_summary().expect("rows observed");
        let single_rows = single.row_completeness_summary().expect("rows observed");
        assert_eq!(merged_rows.rows_checked, single_rows.rows_checked);
        assert_eq!(merged_rows.complete_rows, single_rows.complete_rows);

        let merged_dupes = merged.row_duplicate_summary().expect("rows observed");
        let single_dupes = single.row_duplicate_summary().expect("rows observed");
        assert_eq!(merged_dupes.rows_checked, single_dupes.rows_checked);
        assert_eq!(merged_dupes.duplicate_rows, single_dupes.duplicate_rows);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof_metrics::{HyperLogLog, NumericAccumulator};

    #[test]
    fn row_signature_frees_an_oversized_buffer_and_reuses_a_small_one() {
        let mut tracker = RowUniquenessTracker::default();
        let mut signature = RowSignature::default();

        signature.buffer.push_str("1:a");
        signature.len_through_last_present = signature.buffer.len();
        tracker.observe_buffer(&mut signature);
        let small = signature.buffer.capacity();
        assert!(small > 0, "an ordinary row keeps its buffer for reuse");

        signature.buffer = "x".repeat(RowSignature::RETAINED_CAPACITY + 1);
        signature.len_through_last_present = signature.buffer.len();
        tracker.observe_buffer(&mut signature);
        assert!(signature.buffer.capacity() <= RowSignature::RETAINED_CAPACITY);
        assert_eq!(tracker.rows_seen(), 2);
    }

    #[test]
    fn a_grouping_column_registered_first_still_withholds_written_patterns() {
        // Canonical keys lose the `+` that makes these phone numbers.
        let options = AnalysisOptions::default()
            .with_metric_packs(Some(vec![dataprof_core::MetricPack::Schema]))
            .with_group_by(Some("phone".into()));
        let headers = vec!["phone".to_string()];
        for columns_first in [false, true] {
            let mut collection = StreamingColumnCollection::new().with_metric_packs(&options);
            if columns_first {
                collection.init_columns(&headers);
                collection = collection.with_group_by(&options);
            } else {
                collection = collection.with_group_by(&options);
                collection.init_columns(&headers);
            }
            for i in 0..20 {
                collection.process_record(&headers, [format!("+39333123{i:04}")]);
            }
            let finished = collection.finish_with_options(&options).unwrap();
            assert!(
                matches!(finished.groups, Some(ProfileGroups::Withheld { .. })),
                "columns first: {columns_first}, {:?}",
                finished.groups
            );
        }
    }

    #[test]
    fn test_streaming_statistics() {
        let mut stats = StreamingStatistics::new();

        stats.update("10.5");
        stats.update("20.0");
        stats.update("15.5");
        stats.update("");

        assert_eq!(stats.count, 4);
        assert_eq!(stats.null_count, 1);
        assert_eq!(stats.unique_count(), 3);
        assert!(!stats.unique_count_is_approximate());
        assert!((stats.mean() - 15.333333333333334).abs() < 1e-10);
        assert_eq!(stats.min(), 10.5);
        assert_eq!(stats.max(), 20.0);
    }

    #[test]
    fn test_streaming_statistics_merge() {
        let mut stats1 = StreamingStatistics::new();
        stats1.update("10");
        stats1.update("20");

        let mut stats2 = StreamingStatistics::new();
        stats2.update("30");
        stats2.update("40");

        stats1.merge(&stats2);

        assert_eq!(stats1.count, 4);
        assert_eq!(stats1.unique_count(), 4);
        assert!(!stats1.unique_count_is_approximate());
        assert!((stats1.mean() - 25.0).abs() < 1e-10);
        assert_eq!(stats1.min(), 10.0);
        assert_eq!(stats1.max(), 40.0);
    }

    #[test]
    fn test_column_collection() {
        let mut collection = StreamingColumnCollection::new();
        let headers = vec!["name".to_string(), "age".to_string()];

        collection.process_record(&headers, vec!["Alice".to_string(), "25".to_string()]);
        collection.process_record(&headers, vec!["Bob".to_string(), "30".to_string()]);

        let age_stats = collection.get_column_stats("age").unwrap();
        assert_eq!(age_stats.count, 2);
        assert!((age_stats.mean() - 27.5).abs() < 1e-10);
    }

    #[test]
    fn the_distinct_count_does_not_depend_on_the_reservoir() {
        // The reservoir bounds the sampled statistics, not the distinct count:
        // a column that outgrows it still counts its distinct values exactly
        // until the estimator itself spills.
        let mut stats = StreamingStatistics::with_sample_capacity(2);
        for value in ["a", "b", "c", "a"] {
            stats.update(value);
        }
        assert_eq!(stats.unique_count(), 3);
        assert!(!stats.unique_count_is_approximate());

        stats.state.force_spill_distinct();
        assert!(stats.unique_count_is_approximate());
        assert_eq!(stats.unique_count(), 3);
    }

    #[test]
    fn test_late_column_is_backfilled_as_missing() {
        let mut collection = StreamingColumnCollection::new();
        collection.init_column_with_missing("late", 3);
        collection.process_record(&["late".to_string()], ["value".to_string()]);

        let stats = collection.get_column_stats("late").unwrap();
        assert_eq!(stats.count, 4);
        assert_eq!(stats.null_count, 3);
        assert_eq!(stats.unique_count(), 1);
    }

    #[test]
    fn test_welford_accuracy() {
        let mut accumulator = NumericAccumulator::new();
        for value in 1..=1000 {
            accumulator.update(value as f64);
        }
        let expected_mean = 500.5;
        let expected_variance = (1000.0 * 1000.0 - 1.0) / 12.0;
        assert!((accumulator.mean() - expected_mean).abs() < 1e-6);
        assert!((accumulator.population_variance() - expected_variance).abs() < 1.0);
    }

    #[test]
    fn test_welford_merge() {
        let mut left = NumericAccumulator::new();
        let mut right = NumericAccumulator::new();
        let mut full = NumericAccumulator::new();

        for value in 1..=500 {
            left.update(value as f64);
            full.update(value as f64);
        }
        for value in 501..=1000 {
            right.update(value as f64);
            full.update(value as f64);
        }

        left.merge(&right);
        assert!((left.mean() - full.mean()).abs() < 1e-10);
        assert!((left.population_variance() - full.population_variance()).abs() < 1e-6);
    }

    #[test]
    fn test_hll_cardinality() {
        let mut counter = HyperLogLog::new();
        let total = 100_000;
        for index in 0..total {
            counter.insert(&format!("item_{index}"));
        }
        let estimate = counter.count();
        let error = (estimate as f64 - total as f64).abs() / total as f64;
        assert!(error < 0.05);
    }

    #[test]
    fn test_memory_usage_bounded() {
        let mut stats = StreamingStatistics::new();
        for index in 0..50_000 {
            stats.update(&format!("value_{index}"));
        }
        let usage = stats.memory_usage_bytes();
        assert!(usage < 1_000_000);
    }

    #[test]
    fn an_empty_side_takes_the_ignored_columns_of_the_side_with_rows() {
        let headers = vec!["id".to_string(), "meta".to_string()];
        let part = |id: &str, meta: &str| {
            let ignored = ["meta".to_string()];
            let mut part = StreamingColumnCollection::new().with_row_ignore_columns(&ignored);
            part.process_record(&headers, [id.to_string(), meta.to_string()]);
            part
        };
        let mut merged = StreamingColumnCollection::new();
        merged.init_columns(&headers);
        merged.merge(part("1", "x"));
        merged.merge(part("2", "y"));

        let mut whole = part("1", "other");
        whole.process_record(&headers, ["2".to_string(), "values".to_string()]);
        assert!(whole.row_fingerprint().is_some());
        assert_eq!(merged.row_fingerprint(), whole.row_fingerprint());
    }

    #[test]
    fn a_first_record_without_init_columns_compares_its_dates() {
        // A direct `process_record` caller that never registered the header:
        // `start_date` is read before `end_date` exists, so the pair forms
        // after its date was read. The first row must still be compared.
        let headers = vec!["start_date".to_string(), "end_date".to_string()];
        let mut collection = StreamingColumnCollection::new();
        for row in [["2025-02-02", "2025-02-01"], ["2025-01-01", "2025-01-02"]] {
            collection.process_record(&headers, row.iter().map(|value| value.to_string()));
        }
        let counts = collection.timeliness_tallies().pairs
            [&("start_date".to_string(), "end_date".to_string())];
        assert_eq!(counts.pairs_checked, 2);
        assert_eq!(counts.violations_for(false, false), 1);
    }
}
