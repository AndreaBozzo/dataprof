use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;

use crate::profile_builder::infer_data_type_streaming;
use dataprof_core::ingested::{CellKind, IngestedCell};
use dataprof_core::{IsoQualityConfig, char_len};
use dataprof_metrics::analysis::inference::is_null_like_token;
use dataprof_metrics::{
    CardinalityEstimator, DateTimeAccumulator, DualDate, EXACT_CARDINALITY_THRESHOLD, LexicalTally,
    NumericAccumulator, ParsedNumber, RowCompletenessSummary, RowDuplicateSummary,
    TemporalPairTracker, TimelinessClockMode, TimelinessTallies, TimelinessWindow,
};

pub use dataprof_core::COLUMN_SAMPLE_CAPACITY;

/// Incremental statistics computation for streaming data processing.
///
/// This module provides bounded-memory statistical computation using:
/// - **[`NumericAccumulator`]** for numerically stable mean/variance/stddev
///   (O(1) memory), shared with the batch paths so every engine reports the
///   same numbers
/// - **CardinalityEstimator** for distinct counts: exact up to
///   `EXACT_CARDINALITY_THRESHOLD` distinct values, then a HyperLogLog
///   estimate (~16 KB fixed registers)
/// - **Reservoir sampling** for unbiased samples (fixed capacity; total memory
///   depends on the capacity and the length of sampled strings)
/// - **Streaming text-length tracking** with min/max/mean/histogram (O(1) memory)

#[derive(Debug, Clone)]
pub struct StreamReservoirSampler {
    reservoir: Vec<String>,
    capacity: usize,
    count: u64,
    rng: SmallRng,
}

impl StreamReservoirSampler {
    const DEFAULT_SEED: u64 = 0xDA7A_900D_F00D_5EED;

    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            reservoir: Vec::with_capacity(capacity.min(1024)),
            capacity,
            count: 0,
            // Profiling the same ordered source must produce the same report.
            // Callers that need randomized admission have an explicit sampling
            // strategy; this internal bounded-memory sample is deterministic.
            rng: SmallRng::seed_from_u64(Self::DEFAULT_SEED),
        }
    }

    #[cfg(test)]
    pub fn seed(capacity: usize, seed: u64) -> Self {
        Self {
            reservoir: Vec::with_capacity(capacity.min(1024)),
            capacity,
            count: 0,
            rng: SmallRng::seed_from_u64(seed),
        }
    }

    #[inline]
    pub fn offer(&mut self, value: &str) {
        self.count += 1;
        if self.reservoir.len() < self.capacity {
            self.reservoir.push(value.to_owned());
        } else {
            let index = self.rng.random_range(0..self.count as usize);
            if index < self.capacity {
                self.reservoir[index] = value.to_owned();
            }
        }
    }

    /// Keep a uniformly chosen `new_capacity` of the retained values.
    ///
    /// A reservoir is a uniform sample as a set, not slot by slot: the values
    /// that filled it first keep their slots until replaced, so truncating
    /// kept the head of the stream. Under early memory pressure that made the
    /// quality sample the first rows of the source. A uniform subset of a
    /// uniform sample is a uniform sample, and later offers keep it one.
    pub fn shrink_to(&mut self, new_capacity: usize) {
        let new_capacity = new_capacity.max(1);
        let retained = self.reservoir.len();
        if retained > new_capacity {
            for slot in 0..new_capacity {
                let pick = self.rng.random_range(slot..retained);
                self.reservoir.swap(slot, pick);
            }
            self.reservoir.truncate(new_capacity);
        }
        self.capacity = new_capacity;
        self.reservoir.shrink_to_fit();
    }

    pub fn samples(&self) -> &[String] {
        &self.reservoir
    }

    pub fn memory_usage_bytes(&self) -> usize {
        self.reservoir
            .iter()
            .map(|value| std::mem::size_of::<String>() + value.capacity())
            .sum()
    }

    /// Fold another sampler in, leaving every value of the combined population
    /// equally likely to have survived.
    ///
    /// The two reservoirs stand for populations of very different sizes: a
    /// partition of a million rows and one of a hundred each hand over at most
    /// `capacity` values. Pooling the reservoirs and subsampling uniformly
    /// would let the small partition supply half the merged sample, so sample
    /// values, and the patterns inferred from them, would depend on how the
    /// input happened to be split. The number of survivors drawn from each
    /// side follows the hypergeometric distribution over the two population
    /// counts instead, which is the split a single pass would have produced.
    ///
    /// A sampler shrunk under memory pressure holds fewer values than its
    /// population earns it. Nothing can be conjured in their place, so the
    /// shortfall is filled from the other side rather than returning a sample
    /// shorter than the capacity allows.
    pub fn merge(&mut self, other: &StreamReservoirSampler) {
        if other.count == 0 {
            return;
        }

        let available_self = self.reservoir.len();
        let available_other = other.reservoir.len();
        let target = self.capacity.min(available_self + available_other);

        let mut take_self = 0usize;
        let mut take_other = 0usize;
        let mut population_self = self.count;
        let mut population_other = other.count;

        for _ in 0..target {
            // Fewer draws remain than the two sides hold, so at most one of
            // them is exhausted here. Each side also keeps at least one
            // unconsumed population row per unconsumed sample slot, so the
            // range below is never empty.
            let from_self = if take_self == available_self {
                false
            } else if take_other == available_other {
                true
            } else {
                self.rng.random_range(0..population_self + population_other) < population_self
            };

            if from_self {
                take_self += 1;
                population_self -= 1;
            } else {
                take_other += 1;
                population_other -= 1;
            }
        }

        // Partial Fisher-Yates over each side: the first `take_*` slots become
        // a uniform draw without replacement from that side's sample.
        let mut merged: Vec<String> = std::mem::take(&mut self.reservoir);
        for index in 0..take_self {
            let swap_with = self.rng.random_range(index..available_self);
            merged.swap(index, swap_with);
        }
        merged.truncate(take_self);

        let mut indices: Vec<usize> = (0..available_other).collect();
        for index in 0..take_other {
            let swap_with = self.rng.random_range(index..available_other);
            indices.swap(index, swap_with);
        }
        merged.extend(
            indices[..take_other]
                .iter()
                .map(|&index| other.reservoir[index].clone()),
        );

        self.reservoir = merged;
        self.count += other.count;
    }
}

#[derive(Debug, Clone)]
pub struct TextLengthStats {
    pub min_length: usize,
    pub max_length: usize,
    pub avg_length: f64,
    welford: NumericAccumulator,
    histogram: [u64; 32],
}

impl TextLengthStats {
    pub fn new() -> Self {
        Self {
            min_length: usize::MAX,
            max_length: 0,
            avg_length: 0.0,
            welford: NumericAccumulator::new(),
            histogram: [0u64; 32],
        }
    }

    pub fn update(&mut self, length: usize) {
        self.min_length = self.min_length.min(length);
        self.max_length = self.max_length.max(length);
        self.welford.update(length as f64);
        self.avg_length = self.welford.mean();

        let bucket = if length == 0 {
            0
        } else {
            (usize::BITS - length.leading_zeros()).min(31) as usize
        };
        self.histogram[bucket] += 1;
    }

    pub fn merge(&mut self, other: &TextLengthStats) {
        if other.welford.count() == 0 {
            return;
        }
        if self.welford.count() == 0 {
            *self = other.clone();
            return;
        }

        self.min_length = self.min_length.min(other.min_length);
        self.max_length = self.max_length.max(other.max_length);
        self.welford.merge(&other.welford);
        self.avg_length = self.welford.mean();

        for (left, right) in self.histogram.iter_mut().zip(other.histogram.iter()) {
            *left += *right;
        }
    }

    pub fn empty() -> Self {
        Self {
            min_length: 0,
            max_length: 0,
            avg_length: 0.0,
            welford: NumericAccumulator::new(),
            histogram: [0u64; 32],
        }
    }
}

impl Default for TextLengthStats {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
pub struct StreamingStatistics {
    matcher: dataprof_core::ColumnNullMatcher,
    pub count: usize,
    pub null_count: usize,
    /// Cells that arrived missing at ingestion (source-declared null, absent
    /// key, padded short CSV field, or float NaN), before text null-token
    /// matching.
    missing_count: usize,
    fingerprint: dataprof_metrics::stats::canonical_value::ColumnFingerprint,
    pub min: f64,
    pub max: f64,
    welford: NumericAccumulator,
    /// Distinct values over every non-null value, independent of the
    /// reservoir: exact past the reservoir's capacity, the same estimator the
    /// columnar and in-memory paths use.
    distinct: CardinalityEstimator,
    sampler: StreamReservoirSampler,
    text_length_tracker: TextLengthStats,
    /// Date statistics over every non-null value, independent of the
    /// reservoir (#1297).
    dates: DateTimeAccumulator,
    /// Lexical facts over every non-null value, independent of the
    /// reservoir: the column's type, `type_homogeneity`, consistency,
    /// precision, accuracy rules and hint binding counts (#788).
    lexical: LexicalTally,
}

impl StreamingStatistics {
    pub fn new() -> Self {
        Self::with_exact_limit(None)
    }

    fn with_exact_limit(limit: Option<usize>) -> Self {
        Self::with_exact_limit_and_timeliness(limit, None)
    }

    fn with_exact_limit_and_timeliness(
        limit: Option<usize>,
        timeliness_window: Option<TimelinessWindow>,
    ) -> Self {
        Self {
            count: 0,
            null_count: 0,
            matcher: Default::default(),
            missing_count: 0,
            fingerprint: Default::default(),
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            welford: NumericAccumulator::new(),
            distinct: CardinalityEstimator::with_exact_limit(limit),
            sampler: StreamReservoirSampler::new(COLUMN_SAMPLE_CAPACITY),
            text_length_tracker: TextLengthStats::new(),
            dates: match timeliness_window {
                Some(window) => DateTimeAccumulator::with_timeliness_window(window),
                None => DateTimeAccumulator::new(),
            },
            lexical: LexicalTally::new(),
        }
    }

    pub fn with_sample_capacity(max_sample: usize) -> Self {
        Self {
            sampler: StreamReservoirSampler::new(max_sample),
            ..Self::new()
        }
    }

    pub fn update(&mut self, value: &str) {
        self.update_returning_date(value);
    }

    /// Update statistics from an [`IngestedCell`], keeping source-missing cells
    /// distinct from present text null markers.
    #[doc(hidden)]
    pub fn update_cell(&mut self, cell: IngestedCell<'_>) {
        self.update_cell_returning_date(cell);
    }

    pub(crate) fn update_returning_date(&mut self, value: &str) -> Option<DualDate> {
        self.update_cell_returning_date(IngestedCell::present_text(value))
    }

    pub(crate) fn update_cell_returning_date(
        &mut self,
        cell: IngestedCell<'_>,
    ) -> Option<DualDate> {
        self.update_classified(cell, self.matcher.as_present(cell), true, true)
    }

    fn update_classified(
        &mut self,
        cell: IngestedCell<'_>,
        present: Option<&str>,
        patterns: bool,
        quality: bool,
    ) -> Option<DualDate> {
        self.count += 1;
        let Some(value) = present else {
            self.missing_count += usize::from(cell.is_missing());
            self.null_count += 1;
            return None;
        };

        self.distinct.insert(value);
        self.sampler.offer(value);
        // Unicode scalar values, not UTF-8 bytes: see `dataprof_core::text_units`.
        self.text_length_tracker.update(char_len(value));
        let parsed_date = self.dates.update_present_returning_date(value);
        // The tally classifies the value once; the fingerprint reuses it.
        let class = Some(
            self.lexical
                .record_present_for_packs(value, patterns, quality),
        );
        self.fingerprint.update_classified_text(value, class);

        if let Some(number) = ParsedNumber::parse(value) {
            self.welford.update_number(number);
            self.min = self.min.min(number.to_f64());
            self.max = self.max.max(number.to_f64());
        }
        parsed_date
    }

    /// Cells that arrived missing at ingestion (source-declared null, absent
    /// field, or float NaN), before text null-vocabulary matching.
    #[doc(hidden)]
    pub fn missing_count(&self) -> usize {
        self.missing_count
    }

    /// Cells that arrived present at ingestion (including present empty strings
    /// and text null markers).
    #[doc(hidden)]
    pub fn present_count(&self) -> usize {
        self.count.saturating_sub(self.missing_count)
    }

    pub fn merge(&mut self, other: &StreamingStatistics) {
        assert_eq!(
            self.matcher, other.matcher,
            "cannot merge different null vocabularies"
        );
        self.count += other.count;
        self.null_count += other.null_count;
        self.missing_count += other.missing_count;

        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }

        self.welford.merge(&other.welford);
        self.distinct.merge(&other.distinct);
        self.sampler.merge(&other.sampler);
        self.text_length_tracker.merge(&other.text_length_tracker);
        self.dates.merge(&other.dates);
        self.lexical.merge(&other.lexical);
        self.fingerprint.merge(&other.fingerprint);
    }

    pub fn mean(&self) -> f64 {
        self.welford.mean()
    }

    pub fn variance(&self) -> f64 {
        self.welford.population_variance()
    }

    pub fn std_dev(&self) -> f64 {
        self.welford.population_std_dev()
    }

    /// Distinct non-null values, exact until the estimator spills.
    ///
    /// This used to count the reservoir when it held every value and fall
    /// back to a sketch otherwise, so any column longer than the reservoir,
    /// even one with a single value, reported an approximate count, and a
    /// different one from the engines that use the shared estimator.
    pub fn unique_count(&self) -> usize {
        self.distinct.estimate()
    }

    pub fn unique_count_is_approximate(&self) -> bool {
        self.distinct.is_approximate()
    }

    /// See [`CardinalityEstimator::distinct_lower_bound`].
    pub fn unique_count_lower_bound(&self) -> usize {
        self.distinct.distinct_lower_bound()
    }

    /// Answer distinct counts from the sketch from here on, freeing the exact
    /// set, for memory pressure; the count is then reported approximate. A
    /// column named in `unique_count_exact_limits` keeps its set and stays exact.
    pub fn spill_distinct(&mut self) {
        self.distinct.spill();
    }

    /// Heap held by the exact distinct set: zero once it has spilled, and zero
    /// for a column that has seen no value, so spilling it would free nothing.
    pub fn exact_distinct_bytes(&self) -> usize {
        self.distinct.exact_bytes()
    }

    pub fn sample_values(&self) -> &[String] {
        self.sampler.samples()
    }

    /// Values over the full stream accepted by the temporal calculator.
    pub fn date_match_count(&self) -> usize {
        self.lexical.temporal_match_count()
    }

    /// Date statistics over every non-null value this column has streamed.
    pub fn date_statistics(&self) -> &DateTimeAccumulator {
        &self.dates
    }

    /// Lexical facts over every non-null value this column has streamed.
    pub fn lexical_tally(&self) -> &LexicalTally {
        &self.lexical
    }

    pub(crate) fn fingerprint(&self) -> Option<String> {
        self.fingerprint.finish(self.count, self.null_count)
    }

    /// Exact aggregates over every numeric value this column has streamed,
    /// or `None` when no value parsed as a finite number.
    ///
    /// These come from the O(1)-memory min/max fields and the Welford
    /// accumulator, so they cover the full stream even when the reservoir
    /// sample no longer does.
    pub fn exact_numeric_aggregates(
        &self,
    ) -> Option<crate::profile_builder::ExactNumericAggregates> {
        let count = self.welford.count();
        if count == 0 {
            return None;
        }
        Some(crate::profile_builder::ExactNumericAggregates {
            min: self.min,
            max: self.max,
            mean: self.welford.mean(),
            std_dev: self.welford.sample_std_dev(),
            variance: self.welford.sample_variance(),
            count: count as usize,
            min_value: self.welford.min_value(),
            max_value: self.welford.max_value(),
        })
    }

    pub fn text_length_stats(&self) -> TextLengthStats {
        if self.text_length_tracker.welford.count() == 0 {
            return TextLengthStats::empty();
        }
        self.text_length_tracker.clone()
    }

    pub fn reduce_sample_capacity(&mut self) {
        self.sampler.shrink_to(self.sampler.capacity / 2);
    }

    pub fn memory_usage_bytes(&self) -> usize {
        let struct_size = std::mem::size_of::<Self>();
        let distinct_size = self.distinct.memory_usage_bytes();
        let reservoir_size = self.sampler.memory_usage_bytes();
        // The year maps behind the date statistics (#1297): one entry per
        // distinct year, so small on real dates but counted all the same.
        let dates_size = self.dates.heap_bytes();
        let lexical_size = self.lexical.heap_bytes();

        struct_size
            + distinct_size
            + reservoir_size
            + dates_size
            + lexical_size
            + self.fingerprint.heap_bytes()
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
    assert_eq!(whole.fingerprint().as_deref(), expected);
    assert_eq!(left.fingerprint().as_deref(), expected);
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

    pub fn memory_usage_bytes(&self) -> usize {
        self.distinct.memory_usage_bytes()
    }

    /// Heap held by the exact set of row signatures. [`Self::spill`] frees it
    /// unless the caller set the limit.
    pub fn exact_bytes(&self) -> usize {
        self.distinct.exact_bytes()
    }

    /// The part of [`Self::exact_bytes`] a memory budget answers for: all of
    /// it, unless the caller set the limit. That set is the caller's choice
    /// of memory and stays outside the budget, so it neither spills the
    /// column sets nor shrinks the reservoirs on every chunk (#1292).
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

    /// Count complete records across columns that are already row-aligned
    /// and hold every value, as the database and ad-hoc input paths do.
    ///
    /// A row shorter than `total_rows` in some column is missing that field,
    /// which is the same as holding a null there — the reading
    /// [`StreamingColumnCollection::process_record`] gives ragged records.
    pub fn observe_aligned_columns(&mut self, columns: &[&[String]], total_rows: usize) {
        if columns.is_empty() {
            return;
        }
        for row_index in 0..total_rows {
            let had_null = columns.iter().any(|cells| {
                cells
                    .get(row_index)
                    .is_none_or(|value| is_null_like_token(value))
            });
            self.observe(had_null);
        }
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

pub struct StreamingColumnCollection {
    null_values: dataprof_core::NullValues,
    columns: HashMap<String, StreamingStatistics>,
    ordered_names: Vec<String>,
    memory_limit_bytes: usize,
    row_tracker: RowUniquenessTracker,
    row_signature: Option<RowSignature>,
    // Merge needs row counts even for fieldless records without quality.
    rows_seen: usize,
    include_patterns: bool,
    include_value_quality: bool,
    completeness_tracker: RowCompletenessTracker,
    /// Rows with no source-missing cell (before text null-token matching).
    typed_completeness_tracker: RowCompletenessTracker,
    unique_count_exact_limits: BTreeMap<String, usize>,
    composite_keys: crate::CompositeKeyTracker,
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
            memory_limit_bytes: 100 * 1024 * 1024,
            row_tracker: RowUniquenessTracker::default(),
            row_signature: Some(RowSignature::default()),
            rows_seen: 0,
            include_patterns: true,
            include_value_quality: true,
            completeness_tracker: RowCompletenessTracker::default(),
            typed_completeness_tracker: RowCompletenessTracker::default(),
            unique_count_exact_limits: BTreeMap::new(),
            composite_keys: crate::CompositeKeyTracker::default(),
            timeliness_window,
            timeliness_clock_mode,
            temporal_pairs: TemporalPairTracker::default(),
            row_dates: Vec::new(),
        }
    }

    pub fn memory_limit(limit_mb: usize) -> Self {
        Self {
            memory_limit_bytes: limit_mb * 1024 * 1024,
            ..Self::new()
        }
    }

    /// Select scan work before initializing columns. Positive hint bindings
    /// read the numeric rule counts even outside a quality assessment.
    pub fn with_metric_packs(mut self, options: &dataprof_core::AnalysisOptions) -> Self {
        let quality = options.include_quality();
        self.include_patterns = options.include_patterns();
        self.include_value_quality =
            quality || !options.semantic_hints().positive_columns.is_empty();
        self.row_signature = quality.then(RowSignature::default);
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

    fn new_column(&self, name: &str) -> StreamingStatistics {
        let mut stats = StreamingStatistics::with_exact_limit_and_timeliness(
            self.unique_count_exact_limits.get(name).copied(),
            Some(self.timeliness_window),
        );
        stats.matcher = self.null_values.for_column(name).clone();
        stats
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

        let stats = StreamingStatistics {
            count: prior_rows,
            null_count: prior_rows,
            missing_count: prior_rows,
            ..self.new_column(header)
        };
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
    }

    /// Process one record of borrowed [`IngestedCell`] values aligned to
    /// `headers`, without per-cell allocation. Trailing columns past `cells`
    /// are recorded as [`IngestedCell::absent`].
    #[doc(hidden)]
    pub fn process_ingested_record<'a, I>(&mut self, headers: &[String], cells: I)
    where
        I: IntoIterator<Item = IngestedCell<'a>>,
    {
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
        let stats = if let Some(stats) = self.columns.get_mut(header) {
            stats
        } else {
            self.ordered_names.push(header.clone());
            self.temporal_pairs.register_column(header);
            *introduced_column = true;
            let stats = self.new_column(header);
            self.columns.entry(header.clone()).or_insert(stats)
        };
        let present = stats.matcher.as_present(cell);
        if let Some(signature) = &mut self.row_signature {
            *row_has_missing |= cell.is_missing();
            *row_has_null |= present.is_none();
            signature.push_cell(cell, present.is_some());
        }
        if self.composite_keys.is_enabled() {
            if cell.is_container() {
                self.composite_keys.unsupported_field(header);
            } else {
                self.composite_keys
                    .present_text_field(header, present, false);
            }
        }
        let parsed_date = stats.update_classified(
            cell,
            present,
            self.include_patterns,
            self.include_value_quality,
        );
        let parsed_date = (!cell.is_container()).then_some(parsed_date).flatten();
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

    pub fn column_names(&self) -> Vec<String> {
        self.ordered_names.clone()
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
    }

    pub fn memory_usage_bytes(&self) -> usize {
        self.columns
            .values()
            .map(|stats| stats.memory_usage_bytes())
            .sum::<usize>()
            + self.row_tracker.memory_usage_bytes()
    }

    pub fn is_memory_pressure(&self) -> bool {
        self.budgeted_usage_bytes() > (self.memory_limit_bytes * 80 / 100)
    }

    /// Caller-pinned row and column sets do not spend the memory budget.
    fn budgeted_usage_bytes(&self) -> usize {
        self.columns
            .values()
            .map(|stats| {
                stats.memory_usage_bytes() - stats.distinct.exact_bytes()
                    + stats.distinct.budgeted_exact_bytes()
            })
            .sum::<usize>()
            + self.row_tracker.memory_usage_bytes()
            - self.row_tracker.exact_bytes()
            + self.row_tracker.budgeted_exact_bytes()
    }

    pub fn reduce_memory_usage(&mut self) {
        // Exact distinct sets grow with the data and are spilled first: the
        // largest first, and only while still over the line, so the columns
        // that stay exact are the ones that cost least to keep. Ties go by
        // column order, so the choice does not depend on hash order. The row
        // tracker goes last of the exact sets: its duplicate count feeds the
        // score, and once spilled it is reported approximate.
        //
        // The reservoirs are shrunk only if spilling was not enough. They are
        // small by comparison, and halving them on every chunk under pressure
        // degrades every sampled statistic, which is too high a price to pay
        // for memory the distinct sets can give back.
        //
        // Usage is measured once and each spill subtracts what it frees:
        // measuring walks every reservoir, too slow to repeat per column.
        let limit = self.memory_limit_bytes * 80 / 100;
        let mut usage = self.budgeted_usage_bytes();
        if usage <= limit {
            return;
        }
        usage -= self.spill_distinct_sets(usage - limit);
        if usage > limit {
            usage -= self.row_tracker.spill();
        }
        if usage > limit {
            for stats in self.columns.values_mut() {
                stats.reduce_sample_capacity();
            }
        }
    }

    /// Spill column exact sets, largest first, until at least `excess` bytes
    /// are freed or none is left. Returns the bytes freed.
    fn spill_distinct_sets(&mut self, excess: usize) -> usize {
        let mut by_size: Vec<(usize, usize)> = self
            .ordered_names
            .iter()
            .enumerate()
            .filter_map(|(position, name)| {
                let bytes = self.columns.get(name)?.distinct.budgeted_exact_bytes();
                (bytes > 0).then_some((position, bytes))
            })
            .collect();
        by_size.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(&right.0)));
        let mut freed = 0;
        for (position, bytes) in by_size {
            if freed >= excess {
                break;
            }
            let name = &self.ordered_names[position];
            if let Some(stats) = self.columns.get_mut(name) {
                stats.spill_distinct();
                freed += bytes;
            }
        }
        freed
    }

    /// Fingerprint of each column's currently inferred data type.
    ///
    /// Returns a `u64` hash suitable for cheap comparison in a schema
    /// stability tracker.
    pub fn column_type_fingerprint(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        let mut names: Vec<&String> = self.columns.keys().collect();
        names.sort();
        for name in names {
            let stats = &self.columns[name];
            let data_type = infer_data_type_streaming(stats);
            name.hash(&mut hasher);
            std::mem::discriminant(&data_type).hash(&mut hasher);
        }
        hasher.finish()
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
        let self_rows = self.rows_seen;
        let other_rows = other.rows_seen;
        assert_eq!(self.row_signature.is_some(), other.row_signature.is_some());
        assert_eq!(self.include_patterns, other.include_patterns);
        assert_eq!(self.include_value_quality, other.include_value_quality);

        assert_eq!(
            self.null_values, other.null_values,
            "cannot merge different null vocabularies"
        );
        let StreamingColumnCollection {
            null_values: _,
            columns,
            ordered_names,
            memory_limit_bytes: _,
            row_tracker,
            mut completeness_tracker,
            mut typed_completeness_tracker,
            unique_count_exact_limits,
            composite_keys,
            timeliness_window,
            timeliness_clock_mode,
            temporal_pairs,
            ..
        } = other;

        if self_rows == 0 && self.columns.is_empty() && self.unique_count_exact_limits.is_empty() {
            self.unique_count_exact_limits = unique_count_exact_limits;
            self.timeliness_window = timeliness_window;
            self.timeliness_clock_mode = timeliness_clock_mode;
        }

        // Signatures are positional over the record's own headers, so they
        // only mean the same thing on both sides when both read the same
        // columns in the same order. Captured before the orders are joined.
        let schemas_match = self.ordered_names == ordered_names;

        // A column this side saw and the other did not is absent from every
        // record the other side read.
        let mut other_lacks_columns = false;
        for (column_name, stats) in self.columns.iter_mut() {
            if columns.contains_key(column_name) {
                continue;
            }
            other_lacks_columns = true;
            stats.count += other_rows;
            stats.null_count += other_rows;
            stats.missing_count += other_rows;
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
                    stats.count += self_rows;
                    stats.null_count += self_rows;
                    stats.missing_count += self_rows;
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

    /// The date statistics' year maps count toward the memory the incremental
    /// and async engines limit (Copilot review on #1301).
    #[test]
    fn memory_usage_counts_the_date_statistics() {
        let mut stats = StreamingStatistics::new();
        for year in 1000..3000 {
            stats.update(&format!("{year}-01-05"));
        }
        let dates = stats.date_statistics().heap_bytes();
        assert!(dates > 0);
        assert!(
            stats.memory_usage_bytes()
                >= std::mem::size_of::<StreamingStatistics>()
                    + stats.distinct.memory_usage_bytes()
                    + stats.sampler.memory_usage_bytes()
                    + dates
        );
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
    fn test_aligned_columns_count_the_same_complete_rows() {
        let a: Vec<String> = ["", "x", "y"].iter().map(|v| v.to_string()).collect();
        let b: Vec<String> = ["", "1", "2"].iter().map(|v| v.to_string()).collect();
        let mut tracker = RowCompletenessTracker::default();
        tracker.observe_aligned_columns(&[a.as_slice(), b.as_slice()], 3);

        let summary = tracker.summary().expect("rows were observed");
        assert_eq!((summary.complete_rows, summary.rows_checked), (2, 3));
    }

    #[test]
    fn test_aligned_columns_treat_a_short_column_as_missing() {
        let a: Vec<String> = ["x", "y"].iter().map(|v| v.to_string()).collect();
        let b: Vec<String> = ["1"].iter().map(|v| v.to_string()).collect();
        let mut tracker = RowCompletenessTracker::default();
        tracker.observe_aligned_columns(&[a.as_slice(), b.as_slice()], 2);

        let summary = tracker.summary().expect("rows were observed");
        assert_eq!((summary.complete_rows, summary.rows_checked), (1, 2));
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
    fn memory_pressure_spills_the_largest_exact_set_first() {
        let headers = vec!["id".to_string(), "flag".to_string()];
        // 300,000 fingerprints per exact set is ~4.7 MB; the row tracker
        // holds as much again. At 8 MB (pressure above 6.4 MB), spilling `id`
        // alone brings the collection back under the line.
        let mut collection = StreamingColumnCollection::memory_limit(8);
        for id in 0..300_000 {
            let flag = if id % 2 == 0 { "yes" } else { "no" };
            record(&mut collection, &headers, &[&id.to_string(), flag]);
        }
        assert!(
            collection.is_memory_pressure(),
            "300,000 exact fingerprints no longer exceed the limit; this test reaches nothing"
        );
        collection.reduce_memory_usage();

        let id = collection.get_column_stats("id").unwrap();
        let flag = collection.get_column_stats("flag").unwrap();
        assert!(id.unique_count_is_approximate(), "the large set spills");
        assert!(!flag.unique_count_is_approximate(), "the small one is kept");
        assert_eq!(flag.unique_count(), 2);
        // Spilling was enough, so the sampled statistics keep their full
        // reservoirs rather than being halved on every chunk under pressure.
        assert_eq!(id.sample_values().len(), 10_000);
        assert_eq!(flag.sample_values().len(), 10_000);
    }

    #[test]
    fn memory_pressure_spills_the_row_tracker_before_shrinking_reservoirs() {
        let headers = vec!["id".to_string(), "flag".to_string(), "blank".to_string()];
        // At 5 MB (pressure above 4 MB) spilling every column set still
        // leaves the row tracker's ~4.1 MB plus the reservoirs over the line.
        let mut collection = StreamingColumnCollection::memory_limit(5);
        for id in 0..300_000 {
            let flag = if id % 2 == 0 { "yes" } else { "no" };
            record(&mut collection, &headers, &[&id.to_string(), flag, ""]);
        }
        collection.reduce_memory_usage();

        let rows = collection.row_duplicate_summary().unwrap();
        assert!(rows.approximate, "the row tracker spills");
        assert!(!collection.is_memory_pressure());
        // A column that has seen no value holds no exact set to give back,
        // so it keeps its exact count of zero.
        let blank = collection.get_column_stats("blank").unwrap();
        assert!(!blank.unique_count_is_approximate());
        assert_eq!(blank.unique_count(), 0);
        for name in ["id", "flag"] {
            let stats = collection.get_column_stats(name).unwrap();
            assert!(stats.unique_count_is_approximate(), "{name} spills first");
            assert_eq!(stats.sample_values().len(), 10_000, "{name} reservoir kept");
        }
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
            assert_eq!(actual.min, expected.min, "min for {name}");
            assert_eq!(actual.max, expected.max, "max for {name}");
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
    use dataprof_metrics::HyperLogLog;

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
        assert_eq!(stats.min, 10.5);
        assert_eq!(stats.max, 20.0);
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
        assert_eq!(stats1.min, 10.0);
        assert_eq!(stats1.max, 40.0);
    }

    #[test]
    fn test_reservoir_merge_weights_sides_by_population() {
        let mut large = StreamReservoirSampler::new(100);
        for index in 0..10_000 {
            large.offer(&format!("large-{index}"));
        }
        let mut small = StreamReservoirSampler::new(100);
        for index in 0..100 {
            small.offer(&format!("small-{index}"));
        }

        large.merge(&small);

        assert_eq!(large.samples().len(), 100);
        let from_small = large
            .samples()
            .iter()
            .filter(|value| value.starts_with("small-"))
            .count();
        // The small side is 100 rows of 10,100, so it earns about one slot.
        // Pooling both reservoirs and subsampling uniformly would hand it
        // roughly half of them, making the sample depend on the partitioning.
        assert!(
            from_small <= 10,
            "small partition took {from_small} of 100 slots"
        );
    }

    #[test]
    fn test_reservoir_merge_keeps_every_value_when_capacity_allows() {
        let mut left = StreamReservoirSampler::new(100);
        left.offer("a");
        left.offer("b");
        let mut right = StreamReservoirSampler::new(100);
        right.offer("c");

        left.merge(&right);

        let mut samples: Vec<String> = left.samples().to_vec();
        samples.sort();
        assert_eq!(samples, vec!["a", "b", "c"]);
        assert_eq!(left.count, 3);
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

        stats.spill_distinct();
        assert!(stats.unique_count_is_approximate());
        assert_eq!(stats.unique_count(), 3);
    }

    #[test]
    fn test_default_reservoir_sampling_is_deterministic() {
        let mut left = StreamReservoirSampler::new(10);
        let mut right = StreamReservoirSampler::new(10);
        for value in 0..1_000 {
            left.offer(&value.to_string());
            right.offer(&value.to_string());
        }

        assert_eq!(left.samples(), right.samples());
    }

    #[test]
    fn shrinking_a_reservoir_keeps_a_uniform_subset_not_its_head() {
        // A full reservoir that has not replaced anything yet holds the stream
        // in order, so truncating it kept exactly the first values.
        let mut sampler = StreamReservoirSampler::new(1_000);
        for value in 0..1_000 {
            sampler.offer(&value.to_string());
        }
        sampler.shrink_to(100);

        let retained: Vec<usize> = sampler
            .samples()
            .iter()
            .map(|value| value.parse().unwrap())
            .collect();
        assert_eq!(retained.len(), 100);
        let mean = retained.iter().sum::<usize>() as f64 / retained.len() as f64;
        assert!(
            (350.0..650.0).contains(&mean),
            "mean {mean} of {retained:?}"
        );
        let mut distinct = retained.clone();
        distinct.sort_unstable();
        distinct.dedup();
        assert_eq!(distinct.len(), 100, "a value was kept twice");
    }

    #[test]
    fn test_reservoir_zero_capacity_still_retains_a_sample() {
        let mut sampler = StreamReservoirSampler::new(0);
        sampler.offer("value");

        assert_eq!(sampler.samples(), ["value"]);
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
    fn test_reservoir_uniformity() {
        let mut sampler = StreamReservoirSampler::seed(1000, 42);
        let total = 100_000;
        for index in 0..total {
            sampler.offer(&index.to_string());
        }

        assert_eq!(sampler.samples().len(), 1000);
        let values: Vec<usize> = sampler
            .samples()
            .iter()
            .map(|value| value.parse().unwrap())
            .collect();
        let max_value = *values.iter().max().unwrap();
        assert!(max_value > total / 2);
    }

    #[test]
    fn test_text_length_stats_streaming() {
        let mut stats = TextLengthStats::new();
        for &length in &[3, 5, 10, 1, 7] {
            stats.update(length);
        }
        assert_eq!(stats.min_length, 1);
        assert_eq!(stats.max_length, 10);
        assert!((stats.avg_length - 5.2).abs() < 1e-10);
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
