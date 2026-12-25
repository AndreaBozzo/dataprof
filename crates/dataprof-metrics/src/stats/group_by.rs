//! Bounded grouped-profile key tracker shared by row and batch engines (#1154).
//!
//! Maps each row's grouping column cell through the canonical cell encoding
//! (`canonical_value`), tracks distinct keys up to a configured cap
//! (`1..=1,024`), resolves ambiguous slash-date keys once the column's final
//! day/month order is known, and withholds sensitive columns using the same
//! predicate as `value_counts` (#1067).
//!
//! For slash-date keys, each row is routed to a single bucket keyed by
//! `(day_first, optional_month_first)` rather than duplicating every group's
//! column accumulators across two maps. At finish, once `SlashTally` settles
//! the column's day/month order, any pair of buckets that share a date under
//! the winning order (for example `"03/04/2026"` and `"2026-03-04"` under
//! month-first) is merged via `ColumnState::merge`. Cap tracking maintains
//! lightweight distinct-key sets for both readings so a column whose winning
//! order fits within `limit` never exceeds prematurely, while still dropping
//! all group states immediately once both readings pass `limit`.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

#[cfg(feature = "arrow")]
use arrow_array::{Array, cast::AsArray};
use dataprof_core::{
    ColumnProfile, DataProfilerError, GroupProfile, Locale, ProfileGroups, ValueCountItem,
};

use super::canonical_value::{
    NULL_TAG, encode_classified_cell, encode_float, encode_text_month_first,
    normalize_padded_float_encoding_with_f64, sample_value,
};
#[cfg(feature = "arrow")]
use super::canonical_value::{encode_present_arrow, supports_arrow_type};
use super::datetime::{SlashReading, SlashTally, reads_month_first, slash_reading};
use super::value_counts::detect_sensitive_value_pattern;
use crate::analysis::inference::{ClassifiedCell, LexicalTally, NumericToken};
use crate::analysis::patterns::PatternTallies;

/// Bounded set of distinct canonical key encodings.
#[derive(Debug, Clone)]
enum KeySet {
    Complete(HashSet<Vec<u8>>),
    Exceeded,
}

impl KeySet {
    fn new() -> Self {
        Self::Complete(HashSet::new())
    }

    fn is_exceeded(&self) -> bool {
        matches!(self, Self::Exceeded)
    }

    fn observe(&mut self, encoded: &[u8], limit: usize) {
        let Self::Complete(set) = self else {
            return;
        };
        if set.contains(encoded) {
            return;
        }
        if set.len() < limit {
            set.insert(encoded.to_vec());
        } else {
            *self = Self::Exceeded;
        }
    }

    fn restrict(&mut self, limit: usize) {
        if let Self::Complete(set) = self
            && set.len() > limit
        {
            *self = Self::Exceeded;
        }
    }

    fn merge(&mut self, other: &Self, limit: usize) {
        let (Self::Complete(own), Self::Complete(incoming)) = (&mut *self, other) else {
            *self = Self::Exceeded;
            return;
        };
        for key in incoming {
            if own.contains(key) {
                continue;
            }
            if own.len() < limit {
                own.insert(key.clone());
            } else {
                *self = Self::Exceeded;
                return;
            }
        }
    }
}

/// Bucket key: day-first canonical bytes plus optional distinct month-first
/// bytes for an ambiguous slash date whose two readings differ.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BucketKey {
    day_first: Vec<u8>,
    month_first: Option<Vec<u8>>,
}

struct BucketEntry<G> {
    key: BucketKey,
    group: G,
}

/// Shared key-routing, cap-enforcement, slash-date resolution, and sensitivity
/// tracker for grouped profiles (#1154).
///
/// Generic over `G`, the engine-specific per-group accumulator (row-based or
/// batch-based).
pub struct GroupTracker<G> {
    column: String,
    limit: usize,
    day_first_keys: KeySet,
    month_first_keys: Option<KeySet>,
    slash: SlashTally,
    /// Patterns over the grouping column's text rows as written, matching
    /// `ValueCountsAccumulator` (canonicalization drops a leading `+`).
    written: PatternTallies,
    written_rows: usize,
    unsupported: bool,
    buckets: Vec<BucketEntry<G>>,
    /// Fast zero-allocation lookup for keys with `month_first == None`.
    plain_index: HashMap<Vec<u8>, usize>,
    /// Lookup for ambiguous slash-date keys where `month_first != day_first`.
    ambiguous_index: HashMap<(Vec<u8>, Vec<u8>), usize>,
    buf: Vec<u8>,
    month_buf: Vec<u8>,
}

impl<G> GroupTracker<G> {
    /// Create a new group tracker for `column` bounded by `limit` distinct groups.
    pub fn new(column: impl Into<String>, limit: usize) -> Self {
        Self {
            column: column.into(),
            limit,
            day_first_keys: KeySet::new(),
            month_first_keys: None,
            slash: SlashTally::default(),
            written: PatternTallies::default(),
            written_rows: 0,
            unsupported: false,
            buckets: Vec::new(),
            plain_index: HashMap::new(),
            ambiguous_index: HashMap::new(),
            buf: Vec::new(),
            month_buf: Vec::new(),
        }
    }

    /// Name of the grouping column.
    pub fn column(&self) -> &str {
        &self.column
    }

    /// Configured cap on distinct groups.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Mark that the grouping column observed a value without a canonical
    /// scalar encoding (for example a container or unsupported Arrow type).
    pub fn mark_unsupported(&mut self) {
        self.unsupported = true;
        self.day_first_keys = KeySet::Exceeded;
        self.month_first_keys = None;
        self.clear_buckets();
    }

    /// True if an unsupported value type was observed in the grouping column.
    pub fn is_unsupported(&self) -> bool {
        self.unsupported
    }

    /// True once every tracked reading has exceeded `limit` and dropped its state.
    pub fn is_exceeded(&self) -> bool {
        self.day_first_keys.is_exceeded()
            && self
                .month_first_keys
                .as_ref()
                .is_none_or(KeySet::is_exceeded)
    }

    /// True while this tracker is still accumulating per-group states.
    pub fn is_active(&self) -> bool {
        !self.unsupported && !self.is_exceeded()
    }

    /// Number of group buckets currently retained in memory (0 once exceeded
    /// or unsupported).
    pub fn held_bucket_count(&self) -> usize {
        self.buckets.len()
    }

    /// Validate that the grouping column did not observe an unsupported type.
    pub fn validate(&self) -> Result<(), DataProfilerError> {
        if self.unsupported {
            return Err(DataProfilerError::invalid_config(
                &format!(
                    "group_by names column {:?} with an unsupported value type",
                    self.column
                ),
                "Choose a scalar column for group_by.",
            ));
        }
        Ok(())
    }

    /// Borrow a bucket's group state mutably by index.
    pub fn group_mut(&mut self, index: usize) -> &mut G {
        &mut self.buckets[index].group
    }

    /// Iterate over all currently retained group states mutably.
    pub fn groups_mut(&mut self) -> impl Iterator<Item = &mut G> {
        self.buckets.iter_mut().map(|entry| &mut entry.group)
    }

    /// Route a null key cell (native null, null token, or absent field) to the
    /// `[null]` bucket, creating it if needed. Returns `None` once exceeded or
    /// unsupported.
    pub fn observe_null(&mut self, new_group: impl FnOnce() -> G) -> Option<usize> {
        if !self.is_active() {
            return None;
        }
        let null_bytes = [NULL_TAG];
        self.day_first_keys.observe(&null_bytes, self.limit);
        if let Some(month_first) = &mut self.month_first_keys {
            month_first.observe(&null_bytes, self.limit);
        }
        if self.drop_if_exceeded() {
            return None;
        }
        Some(self.get_or_insert_plain(&null_bytes, new_group))
    }

    /// Route one pre-classified present text cell, reusing the same canonical
    /// encoding, slash-date order, and written-row pattern tally as
    /// `ValueCountsAccumulator`.
    pub fn observe_classified_cell(
        &mut self,
        raw: &str,
        cell: ClassifiedCell<'_>,
        declared_decimal: bool,
        float32_values: bool,
        new_group: impl FnOnce() -> G,
    ) -> Option<usize> {
        if !self.is_active() {
            return None;
        }
        self.buf.clear();
        if float32_values {
            // decode-audit: fallback — if a declared float4 column carries
            // non-f32 text, fall through to the generic cell encoder.
            if let Ok(number) = raw.trim().parse::<f32>() {
                encode_float(f64::from(number), format_args!("{number}"), &mut self.buf);
            } else {
                encode_classified_cell(raw, cell, &mut self.buf);
            }
        } else {
            encode_classified_cell(raw, cell, &mut self.buf);
            if !declared_decimal {
                let parsed_float = match cell.numeric {
                    NumericToken::Float(f) => Some(f),
                    _ => None,
                };
                normalize_padded_float_encoding_with_f64(cell.trimmed, parsed_float, &mut self.buf);
            }
        }
        if self.buf.is_empty() || self.buf.as_slice() == [NULL_TAG] {
            return self.observe_null(new_group);
        }

        let parsed_integer = matches!(
            cell.numeric,
            NumericToken::IntegerI64 { .. } | NumericToken::IntegerU64(_)
        );
        self.written.record(cell.trimmed, parsed_integer, None);
        self.written_rows += 1;

        if !float32_values && cell.trimmed.contains('/') {
            let reading = slash_reading(cell.trimmed);
            self.slash.record(reading);
            if reading == SlashReading::Ambiguous {
                self.month_buf.clear();
                encode_text_month_first(raw, &mut self.month_buf);
                if self.month_buf != self.buf {
                    if self.month_first_keys.is_none() {
                        self.month_first_keys = Some(self.day_first_keys.clone());
                    }
                    self.day_first_keys.observe(&self.buf, self.limit);
                    if let Some(month_first) = &mut self.month_first_keys {
                        month_first.observe(&self.month_buf, self.limit);
                    }
                    if self.drop_if_exceeded() {
                        return None;
                    }
                    return Some(self.get_or_insert_ambiguous(new_group));
                }
            }
        }

        self.day_first_keys.observe(&self.buf, self.limit);
        if let Some(month_first) = &mut self.month_first_keys {
            month_first.observe(&self.buf, self.limit);
        }
        if self.drop_if_exceeded() {
            return None;
        }
        Some(self.get_or_insert_plain_from_buf(new_group))
    }

    /// Classify and route one present text cell.
    pub fn observe_present_text(
        &mut self,
        raw: &str,
        new_group: impl FnOnce() -> G,
    ) -> Option<usize> {
        if !self.is_active() {
            return None;
        }
        let mut lexical = LexicalTally::new();
        let cell = lexical.record_present_for_packs_classified(raw, false, false, true);
        self.observe_classified_cell(raw, cell, false, false, new_group)
    }

    /// Route every row of a decoded, null-classified Arrow array into its
    /// bucket, returning per-bucket row indices (in source row order).
    ///
    /// Returns `Ok(None)` if the column is unsupported, already exceeded,
    /// exceeds during this batch, or the array is empty.
    #[cfg(feature = "arrow")]
    pub fn classify_arrow_column(
        &mut self,
        array: &dyn Array,
        container_markers: Option<&[bool]>,
        mut new_group: impl FnMut() -> G,
    ) -> Result<Option<Vec<Vec<u32>>>, arrow_schema::ArrowError> {
        if !supports_arrow_type(array.data_type()) {
            self.mark_unsupported();
            return Ok(None);
        }
        if container_markers.is_some_and(|markers| {
            markers
                .iter()
                .enumerate()
                .any(|(row, &marked)| marked && array.is_valid(row))
        }) {
            self.mark_unsupported();
            return Ok(None);
        }
        if !self.is_active() || array.is_empty() {
            return Ok(None);
        }

        if matches!(array.data_type(), arrow_schema::DataType::Null) {
            let Some(bucket) = self.observe_null(&mut new_group) else {
                return Ok(None);
            };
            let mut per_bucket = vec![Vec::new(); self.buckets.len()];
            per_bucket[bucket] = (0..array.len() as u32).collect();
            return Ok(Some(per_bucket));
        }

        let mut per_bucket: Vec<Vec<u32>> = vec![Vec::new(); self.buckets.len()];
        let push_row = |per_bucket: &mut Vec<Vec<u32>>, bucket: usize, row: usize| {
            if bucket >= per_bucket.len() {
                per_bucket.resize_with(bucket + 1, Vec::new);
            }
            per_bucket[bucket].push(row as u32);
        };

        match array.data_type() {
            arrow_schema::DataType::Utf8 => {
                let strings = array.as_string::<i32>();
                let mut lexical = LexicalTally::new();
                for row in 0..strings.len() {
                    let bucket = if strings.is_null(row) {
                        self.observe_null(&mut new_group)
                    } else {
                        let raw = strings.value(row);
                        let cell =
                            lexical.record_present_for_packs_classified(raw, false, false, true);
                        self.observe_classified_cell(raw, cell, false, false, &mut new_group)
                    };
                    let Some(bucket) = bucket else {
                        return Ok(None);
                    };
                    push_row(&mut per_bucket, bucket, row);
                }
                return Ok(Some(per_bucket));
            }
            arrow_schema::DataType::LargeUtf8 => {
                let strings = array.as_string::<i64>();
                let mut lexical = LexicalTally::new();
                for row in 0..strings.len() {
                    let bucket = if strings.is_null(row) {
                        self.observe_null(&mut new_group)
                    } else {
                        let raw = strings.value(row);
                        let cell =
                            lexical.record_present_for_packs_classified(raw, false, false, true);
                        self.observe_classified_cell(raw, cell, false, false, &mut new_group)
                    };
                    let Some(bucket) = bucket else {
                        return Ok(None);
                    };
                    push_row(&mut per_bucket, bucket, row);
                }
                return Ok(Some(per_bucket));
            }
            arrow_schema::DataType::Utf8View => {
                let strings = array.as_string_view();
                let mut lexical = LexicalTally::new();
                for row in 0..strings.len() {
                    let bucket = if strings.is_null(row) {
                        self.observe_null(&mut new_group)
                    } else {
                        let raw = strings.value(row);
                        let cell =
                            lexical.record_present_for_packs_classified(raw, false, false, true);
                        self.observe_classified_cell(raw, cell, false, false, &mut new_group)
                    };
                    let Some(bucket) = bucket else {
                        return Ok(None);
                    };
                    push_row(&mut per_bucket, bucket, row);
                }
                return Ok(Some(per_bucket));
            }
            _ => {}
        }

        for row in 0..array.len() {
            let bucket = if array.is_null(row) {
                self.observe_null(&mut new_group)
            } else {
                self.buf.clear();
                encode_present_arrow(array, row, &mut self.buf)?;
                if self.buf.is_empty() || self.buf.as_slice() == [NULL_TAG] {
                    self.observe_null(&mut new_group)
                } else {
                    self.day_first_keys.observe(&self.buf, self.limit);
                    if let Some(month_first) = &mut self.month_first_keys {
                        month_first.observe(&self.buf, self.limit);
                    }
                    if self.drop_if_exceeded() {
                        None
                    } else {
                        Some(self.get_or_insert_plain_from_buf(&mut new_group))
                    }
                }
            };
            let Some(bucket) = bucket else {
                return Ok(None);
            };
            push_row(&mut per_bucket, bucket, row);
        }

        Ok(Some(per_bucket))
    }

    /// Lower the group cap to `limit`, dropping any reading that no longer
    /// fits. A higher `limit` changes nothing: groups past the old cap were
    /// never held.
    pub fn restrict(&mut self, limit: usize) {
        if limit >= self.limit {
            return;
        }
        self.limit = limit;
        self.day_first_keys.restrict(limit);
        if let Some(month_first) = &mut self.month_first_keys {
            month_first.restrict(limit);
        }
        self.drop_if_exceeded();
    }

    /// Fold another partition's tracker into `self`. Under different caps the
    /// lower cap governs both sides. Merging an exceeded tracker always leaves
    /// the result exceeded so a partial list is never marked complete.
    pub fn merge(&mut self, other: Self, mut merge_group: impl FnMut(&mut G, G)) {
        self.restrict(other.limit);
        if self.unsupported || other.unsupported {
            self.mark_unsupported();
            return;
        }
        self.slash.merge(&other.slash);
        self.written.merge(&other.written);
        self.written_rows += other.written_rows;
        if self.month_first_keys.is_some() || other.month_first_keys.is_some() {
            let other_mf = other
                .month_first_keys
                .as_ref()
                .unwrap_or(&other.day_first_keys);
            self.month_first_keys
                .get_or_insert_with(|| self.day_first_keys.clone())
                .merge(other_mf, self.limit);
        }
        self.day_first_keys.merge(&other.day_first_keys, self.limit);
        if self.drop_if_exceeded() {
            return;
        }

        for entry in other.buckets {
            match entry.key.month_first {
                None => {
                    if let Some(&idx) = self.plain_index.get(&entry.key.day_first) {
                        merge_group(&mut self.buckets[idx].group, entry.group);
                    } else {
                        let idx = self.buckets.len();
                        self.plain_index.insert(entry.key.day_first.clone(), idx);
                        self.buckets.push(entry);
                    }
                }
                Some(ref month_first) => {
                    let pair = (entry.key.day_first.clone(), month_first.clone());
                    if let Some(&idx) = self.ambiguous_index.get(&pair) {
                        merge_group(&mut self.buckets[idx].group, entry.group);
                    } else {
                        let idx = self.buckets.len();
                        self.ambiguous_index.insert(pair, idx);
                        self.buckets.push(entry);
                    }
                }
            }
        }
    }

    /// Finalize into [`ProfileGroups`]: resolve slash-date order, merge any
    /// buckets that map to the same canonical key under the final order, run
    /// the sensitivity check, and sort groups deterministically by key.
    pub fn finish(
        mut self,
        locale: Option<Locale>,
        mut merge_group: impl FnMut(&mut G, G),
        mut finish_group: impl FnMut(G) -> (usize, Vec<ColumnProfile>),
    ) -> Result<ProfileGroups, DataProfilerError> {
        self.validate()?;
        let columns = vec![self.column];
        let use_month_first =
            self.month_first_keys.is_some() && reads_month_first(self.slash.order());
        let active_exceeded = if use_month_first {
            self.month_first_keys
                .as_ref()
                .is_none_or(KeySet::is_exceeded)
        } else {
            self.day_first_keys.is_exceeded()
        };
        if active_exceeded {
            // Both key sets are dropped once both pass the cap, so
            // `month_first_keys.is_some()` here means the other reading stayed
            // within `limit`.
            let slash_order = if self.month_first_keys.is_some() {
                self.slash.order()
            } else {
                None
            };
            return Ok(ProfileGroups::exceeded(columns, self.limit, slash_order));
        }

        // Fold buckets under the winning day/month reading. Without ambiguous
        // slash dates every bucket already has a distinct final key.
        let mut resolved: HashMap<Vec<u8>, G> = HashMap::with_capacity(self.buckets.len());
        for entry in self.buckets.drain(..) {
            let final_key = if use_month_first {
                entry.key.month_first.unwrap_or(entry.key.day_first)
            } else {
                entry.key.day_first
            };
            match resolved.get_mut(&final_key) {
                Some(existing) => merge_group(existing, entry.group),
                None => {
                    resolved.insert(final_key, entry.group);
                }
            }
        }

        let mut items: Vec<GroupProfile> = Vec::with_capacity(resolved.len());
        let mut sensitivity_values: Vec<ValueCountItem> = Vec::with_capacity(resolved.len());
        for (encoded_key, group) in resolved {
            let (rows, column_profiles) = finish_group(group);
            let decoded = sample_value(&encoded_key);
            if let Some(ref value) = decoded {
                sensitivity_values.push(ValueCountItem::new(value.clone(), rows));
            }
            items.push(GroupProfile::new(vec![decoded], rows, column_profiles));
        }

        if let Some(reason) = detect_sensitive_value_pattern(
            &self.written,
            self.written_rows,
            &sensitivity_values,
            locale,
        ) {
            return Ok(ProfileGroups::withheld(columns, self.limit, reason));
        }

        items.sort_by(|a, b| compare_group_keys(&a.key, &b.key));
        Ok(ProfileGroups::complete(
            columns,
            self.limit,
            items,
            self.slash.order(),
        ))
    }

    fn get_or_insert_plain(&mut self, encoded: &[u8], new_group: impl FnOnce() -> G) -> usize {
        if let Some(&idx) = self.plain_index.get(encoded) {
            return idx;
        }
        let owned = encoded.to_vec();
        let idx = self.buckets.len();
        self.plain_index.insert(owned.clone(), idx);
        self.buckets.push(BucketEntry {
            key: BucketKey {
                day_first: owned,
                month_first: None,
            },
            group: new_group(),
        });
        idx
    }

    fn get_or_insert_plain_from_buf(&mut self, new_group: impl FnOnce() -> G) -> usize {
        if let Some(&idx) = self.plain_index.get(self.buf.as_slice()) {
            return idx;
        }
        let owned = self.buf.clone();
        let idx = self.buckets.len();
        self.plain_index.insert(owned.clone(), idx);
        self.buckets.push(BucketEntry {
            key: BucketKey {
                day_first: owned,
                month_first: None,
            },
            group: new_group(),
        });
        idx
    }

    fn get_or_insert_ambiguous(&mut self, new_group: impl FnOnce() -> G) -> usize {
        let pair = (self.buf.clone(), self.month_buf.clone());
        if let Some(&idx) = self.ambiguous_index.get(&pair) {
            return idx;
        }
        let idx = self.buckets.len();
        self.ambiguous_index.insert(pair.clone(), idx);
        self.buckets.push(BucketEntry {
            key: BucketKey {
                day_first: pair.0,
                month_first: Some(pair.1),
            },
            group: new_group(),
        });
        idx
    }

    fn clear_buckets(&mut self) {
        self.buckets.clear();
        self.buckets.shrink_to_fit();
        self.plain_index.clear();
        self.plain_index.shrink_to_fit();
        self.ambiguous_index.clear();
        self.ambiguous_index.shrink_to_fit();
        self.buf = Vec::new();
        self.month_buf = Vec::new();
    }

    fn drop_if_exceeded(&mut self) -> bool {
        if self.is_exceeded() {
            self.month_first_keys = None;
            self.clear_buckets();
            return true;
        }
        false
    }
}

/// Compare two group keys deterministically: non-null values in lexicographic
/// order, with `None` (`null`) sorted after every present value.
pub fn compare_group_keys(a: &[Option<String>], b: &[Option<String>]) -> Ordering {
    for (left, right) in a.iter().zip(b.iter()) {
        let ord = match (left, right) {
            (Some(l), Some(r)) => l.cmp(r),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof_core::SlashDateOrder;

    fn observe_text(tracker: &mut GroupTracker<usize>, values: &[Option<&str>]) {
        for value in values {
            let bucket = match value {
                Some(raw) => tracker.observe_present_text(raw, || 0),
                None => tracker.observe_null(|| 0),
            };
            if let Some(idx) = bucket {
                *tracker.group_mut(idx) += 1;
            }
        }
    }

    fn finish_counts(tracker: GroupTracker<usize>) -> ProfileGroups {
        tracker
            .finish(None, |a, b| *a += b, |rows| (rows, Vec::new()))
            .unwrap()
    }

    #[test]
    fn canonical_keys_null_counts_toward_cap_and_sorts_last() {
        let mut tracker = GroupTracker::new("k", 64);
        observe_text(
            &mut tracker,
            &[
                None,
                Some("1"),
                Some("1.0"),
                Some("1e0"),
                Some("01"),
                Some("true"),
                Some("TRUE"),
                Some("EMEA"),
                Some("emea"),
                Some(" EMEA"),
                Some("EMEA "),
            ],
        );
        let ProfileGroups::Complete { items, .. } = finish_counts(tracker) else {
            panic!("expected complete");
        };
        let summary: Vec<(Option<String>, usize)> = items
            .into_iter()
            .map(|g| (g.key[0].clone(), g.rows))
            .collect();
        assert_eq!(
            summary,
            vec![
                (Some(" EMEA".into()), 1),
                (Some("01".into()), 1),
                (Some("1".into()), 3),
                (Some("EMEA".into()), 1),
                (Some("EMEA ".into()), 1),
                (Some("emea".into()), 1),
                (Some("true".into()), 2),
                (None, 1),
            ]
        );
    }

    #[test]
    fn cap_exact_is_complete_and_one_more_drops_all_buckets() {
        let mut tracker = GroupTracker::new("k", 2);
        observe_text(&mut tracker, &[Some("a"), None, Some("a")]);
        assert!(!tracker.is_exceeded());
        assert_eq!(tracker.held_bucket_count(), 2);

        observe_text(&mut tracker, &[Some("b")]);
        assert!(tracker.is_exceeded());
        assert_eq!(tracker.held_bucket_count(), 0);
        let res = finish_counts(tracker);
        assert!(matches!(res, ProfileGroups::Exceeded { limit: 2, .. }));
    }

    #[test]
    fn slash_dates_merge_under_final_order_and_respect_cap() {
        // Under month-first (decided by 12/31/2026), 03/04/2026 == 2026-03-04,
        // so only 2 groups exist and cap 2 is complete.
        let mut tracker = GroupTracker::new("d", 2);
        observe_text(
            &mut tracker,
            &[Some("03/04/2026"), Some("2026-03-04"), Some("12/31/2026")],
        );
        let ProfileGroups::Complete {
            items,
            slash_date_order,
            ..
        } = finish_counts(tracker)
        else {
            panic!("expected complete under month-first");
        };
        assert_eq!(slash_date_order, Some(SlashDateOrder::MonthFirst));
        let summary: Vec<(Option<String>, usize)> = items
            .into_iter()
            .map(|g| (g.key[0].clone(), g.rows))
            .collect();
        assert_eq!(
            summary,
            vec![
                (Some("2026-03-04".into()), 2),
                (Some("2026-12-31".into()), 1),
            ]
        );

        // Under day-first (decided by 31/12/2026), 03/04/2026 == 2026-04-03 !=
        // 2026-03-04, so 3 groups exist and cap 2 is exceeded.
        let mut tracker = GroupTracker::new("d", 2);
        observe_text(
            &mut tracker,
            &[Some("03/04/2026"), Some("2026-03-04"), Some("31/12/2026")],
        );
        assert!(matches!(
            finish_counts(tracker),
            ProfileGroups::Exceeded {
                limit: 2,
                slash_date_order: Some(SlashDateOrder::DayFirst),
                ..
            }
        ));
    }

    #[test]
    fn merge_uses_lower_cap_and_never_marks_partial_complete() {
        let mut wide = GroupTracker::new("k", 64);
        observe_text(&mut wide, &[Some("a"), Some("b"), Some("c")]);
        let mut narrow = GroupTracker::new("k", 2);
        observe_text(&mut narrow, &[Some("a")]);
        wide.merge(narrow, |a, b| *a += b);
        assert!(wide.is_exceeded());
        assert_eq!(wide.held_bucket_count(), 0);
        assert!(matches!(
            finish_counts(wide),
            ProfileGroups::Exceeded { limit: 2, .. }
        ));
    }

    #[test]
    fn email_and_plus_phone_are_withheld() {
        let mut rows = vec![Some("alice@example.com"); 95];
        rows.extend([Some("w"), Some("x"), Some("y"), Some("z")]);
        let mut tracker = GroupTracker::new("contact", 64);
        observe_text(&mut tracker, &rows);
        assert!(matches!(
            finish_counts(tracker),
            ProfileGroups::Withheld { ref reason, .. } if reason == "Email"
        ));

        let mut phone = GroupTracker::new("phone", 64);
        observe_text(
            &mut phone,
            &[
                Some("+393331234567"),
                Some("+393331234568"),
                Some("+393331234569"),
            ],
        );
        assert!(matches!(
            finish_counts(phone),
            ProfileGroups::Withheld { ref reason, .. } if reason == "Phone (IT)"
        ));
    }
}
