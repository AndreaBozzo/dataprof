//! Bounded exact value counts for caller-named columns (#1067).
//!
//! Accumulates canonical non-null cell encodings up to a configured cap
//! (`1..=1,024`). Once a `(limit + 1)`-th distinct canonical value is observed,
//! the map is dropped immediately so no values remain in memory and the state
//! becomes [`ColumnValueCounts::Exceeded`].
//!
//! Pattern detection runs independently of the `patterns` metric pack, over the
//! rows as written (the `sensitive_pattern` finding's own reading) and over the
//! distinct values held. If either matches a pattern that finding treats as
//! sensitive, the values are dropped and the state becomes
//! [`ColumnValueCounts::Withheld`].

use std::collections::HashMap;

#[cfg(feature = "arrow")]
use arrow_array::{Array, cast::AsArray};
use dataprof_core::{
    ColumnValueCounts, DataProfilerError, Locale, SENSITIVE_PATTERN_MIN_CONFIDENCE, ValueCountItem,
    is_sensitive_pattern,
};

use super::canonical_value::{
    NULL_TAG, encode_classified_cell, encode_float, encode_text_month_first,
    normalize_padded_float_encoding_with_f64, sample_value,
};
#[cfg(feature = "arrow")]
use super::canonical_value::{encode_present_arrow, supports_arrow_type};
use super::datetime::{SlashReading, SlashTally, reads_month_first, slash_reading};
#[cfg(feature = "arrow")]
use crate::analysis::inference::LexicalTally;
use crate::analysis::inference::{ClassifiedCell, NumericToken};
use crate::analysis::patterns::PatternTallies;

/// Bounded map from canonical cell encoding bytes to row count.
#[derive(Debug, Clone)]
enum CountMap {
    Complete(HashMap<Vec<u8>, usize>),
    Exceeded,
}

impl CountMap {
    fn new() -> Self {
        Self::Complete(HashMap::new())
    }

    fn is_exceeded(&self) -> bool {
        matches!(self, Self::Exceeded)
    }

    fn len(&self) -> usize {
        match self {
            Self::Complete(map) => map.len(),
            Self::Exceeded => 0,
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Complete(map) => {
                map.capacity() * (size_of::<Vec<u8>>() + size_of::<usize>())
                    + map.keys().map(Vec::capacity).sum::<usize>()
            }
            Self::Exceeded => 0,
        }
    }

    fn observe(&mut self, encoded: &[u8], limit: usize) {
        let Self::Complete(map) = self else {
            return;
        };
        if let Some(count) = map.get_mut(encoded) {
            *count += 1;
            return;
        }
        if map.len() < limit {
            map.insert(encoded.to_vec(), 1);
        } else {
            // Release all held values immediately once the cap is passed.
            *self = Self::Exceeded;
        }
    }

    fn merge(&mut self, other: &Self, limit: usize) {
        let (Self::Complete(own), Self::Complete(incoming)) = (&mut *self, other) else {
            *self = Self::Exceeded;
            return;
        };
        for (key, &count) in incoming {
            if count == 0 {
                continue;
            }
            if let Some(existing) = own.get_mut(key) {
                *existing += count;
            } else if own.len() < limit {
                own.insert(key.clone(), count);
            } else {
                *self = Self::Exceeded;
                return;
            }
        }
    }
}

/// Per-column bounded exact value-counts accumulator.
#[derive(Debug, Clone)]
pub struct ValueCountsAccumulator {
    limit: usize,
    day_first: CountMap,
    month_first: Option<CountMap>,
    slash: SlashTally,
    /// Patterns over the text rows as written: the canonical form drops a
    /// leading `+`, which some phone patterns need.
    written: PatternTallies,
    written_rows: usize,
    unsupported: bool,
    buf: Vec<u8>,
    month_buf: Vec<u8>,
}

impl ValueCountsAccumulator {
    /// Create a new accumulator bounded by `limit` distinct canonical values.
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            day_first: CountMap::new(),
            month_first: None,
            slash: SlashTally::default(),
            written: PatternTallies::default(),
            written_rows: 0,
            unsupported: false,
            buf: Vec::new(),
            month_buf: Vec::new(),
        }
    }

    /// Configured cap on distinct canonical values.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Mark that this column received a value without a canonical scalar
    /// encoding (e.g. a JSON container or an unsupported Arrow type).
    pub fn mark_unsupported(&mut self) {
        self.unsupported = true;
        self.day_first = CountMap::Exceeded;
        self.month_first = None;
    }

    /// True if an unsupported value type was observed.
    pub fn is_unsupported(&self) -> bool {
        self.unsupported
    }

    /// Validate that no unsupported value type was observed for `column`.
    pub fn validate(&self, column: &str) -> Result<(), DataProfilerError> {
        if self.unsupported {
            return Err(DataProfilerError::invalid_config(
                &format!("value_counts names column {column:?} with an unsupported value type"),
                "Choose scalar columns for value_counts.",
            ));
        }
        Ok(())
    }

    /// True once every tracked map has exceeded the cap and dropped its values.
    pub fn is_exceeded(&self) -> bool {
        self.day_first.is_exceeded() && self.month_first.as_ref().is_none_or(CountMap::is_exceeded)
    }

    /// Number of distinct values currently held in memory (0 once exceeded).
    pub fn held_value_count(&self) -> usize {
        self.day_first.len() + self.month_first.as_ref().map_or(0, CountMap::len)
    }

    /// Approximate heap bytes currently held by the value maps and buffers.
    pub fn heap_bytes(&self) -> usize {
        self.day_first.heap_bytes()
            + self.month_first.as_ref().map_or(0, CountMap::heap_bytes)
            + self.written.heap_bytes()
            + self.buf.capacity()
            + self.month_buf.capacity()
    }

    /// Observe one pre-classified present text cell, reusing the [`ClassifiedCell`]
    /// already computed by `LexicalTally`.
    pub fn observe_classified_cell(
        &mut self,
        raw: &str,
        cell: ClassifiedCell<'_>,
        declared_decimal: bool,
        float32_values: bool,
    ) {
        if self.unsupported || self.is_exceeded() {
            return;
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
            return;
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
                    if self.month_first.is_none() {
                        self.month_first = Some(self.day_first.clone());
                    }
                    self.day_first.observe(&self.buf, self.limit);
                    if let Some(month_first) = &mut self.month_first {
                        month_first.observe(&self.month_buf, self.limit);
                    }
                    self.drop_if_exceeded();
                    return;
                }
            }
        }

        self.day_first.observe(&self.buf, self.limit);
        if let Some(month_first) = &mut self.month_first {
            month_first.observe(&self.buf, self.limit);
        }
        self.drop_if_exceeded();
    }

    /// Observe all valid cells of a decoded, null-classified Arrow array.
    #[cfg(feature = "arrow")]
    pub fn observe_arrow(&mut self, array: &dyn Array) -> Result<(), arrow_schema::ArrowError> {
        if !supports_arrow_type(array.data_type()) {
            self.mark_unsupported();
            return Ok(());
        }
        if self.unsupported
            || self.is_exceeded()
            || matches!(array.data_type(), arrow_schema::DataType::Null)
        {
            return Ok(());
        }
        // Text needs the slash-date order and the patterns of its written form.
        match array.data_type() {
            arrow_schema::DataType::Utf8 => {
                self.observe_strings(array.as_string::<i32>().iter());
                return Ok(());
            }
            arrow_schema::DataType::LargeUtf8 => {
                self.observe_strings(array.as_string::<i64>().iter());
                return Ok(());
            }
            arrow_schema::DataType::Utf8View => {
                self.observe_strings(array.as_string_view().iter());
                return Ok(());
            }
            _ => {}
        }
        for index in 0..array.len() {
            if array.is_valid(index) {
                self.buf.clear();
                encode_present_arrow(array, index, &mut self.buf)?;
                if !self.buf.is_empty() && self.buf.as_slice() != [NULL_TAG] {
                    self.day_first.observe(&self.buf, self.limit);
                    if let Some(month_first) = &mut self.month_first {
                        month_first.observe(&self.buf, self.limit);
                    }
                    if self.is_exceeded() {
                        self.drop_if_exceeded();
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "arrow")]
    fn observe_strings<'a>(&mut self, values: impl Iterator<Item = Option<&'a str>>) {
        let mut lexical = LexicalTally::new();
        for value in values.flatten() {
            let cell = lexical.record_present_for_packs_classified(value, false, false, true);
            self.observe_classified_cell(value, cell, false, false);
        }
    }

    /// Lower the cap to `limit`, dropping a map that no longer fits. A higher
    /// `limit` changes nothing: values past the old cap were never held.
    pub fn restrict(&mut self, limit: usize) {
        if limit >= self.limit {
            return;
        }
        self.limit = limit;
        for map in std::iter::once(&mut self.day_first).chain(&mut self.month_first) {
            if map.len() > limit {
                *map = CountMap::Exceeded;
            }
        }
        self.drop_if_exceeded();
    }

    /// Fold another partition's accumulator into `self`. Under different caps
    /// the lower one holds for both.
    pub fn merge(&mut self, other: &Self) {
        self.restrict(other.limit);
        if self.unsupported || other.unsupported {
            self.mark_unsupported();
            return;
        }
        self.slash.merge(&other.slash);
        self.written.merge(&other.written);
        self.written_rows += other.written_rows;
        if self.month_first.is_some() || other.month_first.is_some() {
            let other_mf = other.month_first.as_ref().unwrap_or(&other.day_first);
            self.month_first
                .get_or_insert_with(|| self.day_first.clone())
                .merge(other_mf, self.limit);
        }
        self.day_first.merge(&other.day_first, self.limit);
        self.drop_if_exceeded();
    }

    fn drop_if_exceeded(&mut self) {
        if self.is_exceeded() {
            self.month_first = None;
            self.buf = Vec::new();
            self.month_buf = Vec::new();
        }
    }

    /// Finalize into the report representation, applying the sensitivity check
    /// over the rows and over the held distinct values.
    pub fn finish(&self, locale: Option<Locale>) -> ColumnValueCounts {
        let active = match &self.month_first {
            Some(month_first) if reads_month_first(self.slash.order()) => month_first,
            _ => &self.day_first,
        };
        let CountMap::Complete(map) = active else {
            // Both maps are dropped once both pass the cap, so a second one
            // still here means the other reading stayed within it.
            return if self.month_first.is_some() {
                ColumnValueCounts::exceeded_in_order(self.limit, self.slash.order())
            } else {
                ColumnValueCounts::exceeded(self.limit)
            };
        };

        let mut values: Vec<ValueCountItem> = map
            .iter()
            .filter_map(|(encoded, &count)| {
                sample_value(encoded).map(|value| ValueCountItem::new(value, count))
            })
            .collect();
        values.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.value.cmp(&b.value)));

        let reason =
            detect_sensitive_value_pattern(&self.written, self.written_rows, &values, locale);
        if let Some(pattern_name) = reason {
            return ColumnValueCounts::withheld(self.limit, pattern_name);
        }

        ColumnValueCounts::complete(self.limit, values, self.slash.order())
    }
}

/// Check whether written text rows or held canonical `(value, count)` entries
/// match a pattern treated as sensitive by `sensitive_pattern`. Shared by
/// `value_counts` (#1067) and `group_by` (#1154).
pub(crate) fn detect_sensitive_value_pattern(
    written: &PatternTallies,
    written_rows: usize,
    values: &[ValueCountItem],
    locale: Option<Locale>,
) -> Option<String> {
    sensitive_pattern(written, written_rows, locale)
        .or_else(|| sensitive_value_pattern(values, locale))
}

/// The sensitive pattern the held values match, weighing them by row and then
/// each once. The first covers typed columns, whose rows have no written form;
/// the second a column where a few plain values fill most rows.
fn sensitive_value_pattern(values: &[ValueCountItem], locale: Option<Locale>) -> Option<String> {
    let mut by_row = PatternTallies::default();
    let mut by_value = PatternTallies::default();
    let mut rows = 0;
    for item in values {
        let value = item.value.trim();
        by_row.record_times(value, false, locale, item.count);
        by_value.record(value, false, locale);
        rows += item.count;
    }
    sensitive_pattern(&by_row, rows, locale)
        .or_else(|| sensitive_pattern(&by_value, values.len(), locale))
}

/// The highest-confidence pattern of `tallies` that the `sensitive_pattern`
/// finding reports, if any.
fn sensitive_pattern(
    tallies: &PatternTallies,
    total: usize,
    locale: Option<Locale>,
) -> Option<String> {
    let mut sensitive: Vec<_> = tallies
        .detect(total, locale)
        .into_iter()
        .filter(|pattern| {
            pattern.confidence >= SENSITIVE_PATTERN_MIN_CONFIDENCE
                && is_sensitive_pattern(&pattern.category, &pattern.name)
        })
        .collect();
    sensitive.sort_by(|a, b| {
        b.confidence
            .total_cmp(&a.confidence)
            .then_with(|| a.name.cmp(&b.name))
    });
    sensitive.into_iter().next().map(|pattern| pattern.name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::inference::LexicalTally;

    fn observe_text(acc: &mut ValueCountsAccumulator, values: &[&str]) {
        let mut tally = LexicalTally::new();
        for &raw in values {
            let cell = tally.record_present_for_packs_classified(raw, false, false, true);
            acc.observe_classified_cell(raw, cell, false, false);
        }
    }

    #[test]
    fn canonical_equivalences_and_distinctions() {
        let mut acc = ValueCountsAccumulator::new(64);
        observe_text(
            &mut acc,
            &[
                "1", "1.0", "1e0", "01", "true", "True", "TRUE", "EMEA", "emea", " EMEA", "EMEA ",
            ],
        );
        let ColumnValueCounts::Complete { limit, values, .. } = acc.finish(None) else {
            panic!("expected complete");
        };
        assert_eq!(limit, 64);
        assert_eq!(
            values,
            vec![
                ValueCountItem::new("1", 3),
                ValueCountItem::new("true", 3),
                ValueCountItem::new(" EMEA", 1),
                ValueCountItem::new("01", 1),
                ValueCountItem::new("EMEA", 1),
                ValueCountItem::new("EMEA ", 1),
                ValueCountItem::new("emea", 1),
            ]
        );
    }

    #[test]
    fn exact_cap_is_complete_and_one_more_exceeds_and_drops_values() {
        let mut exact = ValueCountsAccumulator::new(3);
        observe_text(&mut exact, &["a", "b", "c", "a"]);
        assert!(!exact.is_exceeded());
        assert_eq!(exact.held_value_count(), 3);
        assert!(matches!(
            exact.finish(None),
            ColumnValueCounts::Complete { limit: 3, .. }
        ));

        observe_text(&mut exact, &["d"]);
        assert!(exact.is_exceeded());
        assert_eq!(exact.held_value_count(), 0);
        assert_eq!(exact.finish(None), ColumnValueCounts::exceeded(3));
    }

    #[test]
    fn merging_two_complete_states_past_cap_exceeds_and_drops_values() {
        let mut left = ValueCountsAccumulator::new(3);
        observe_text(&mut left, &["a", "b"]);
        let mut right = ValueCountsAccumulator::new(3);
        observe_text(&mut right, &["c", "d"]);
        left.merge(&right);
        assert!(left.is_exceeded());
        assert_eq!(left.held_value_count(), 0);
        assert_eq!(left.finish(None), ColumnValueCounts::exceeded(3));
    }

    #[test]
    fn email_column_is_withheld_with_reason() {
        let mut acc = ValueCountsAccumulator::new(64);
        observe_text(
            &mut acc,
            &["alice@example.com", "bob@example.org", "carol@test.net"],
        );
        assert_eq!(acc.finish(None), ColumnValueCounts::withheld(64, "Email"));
    }

    /// The finding weighs rows as written, so a column it reports is withheld
    /// even when few of its distinct values match, or when the canonical form
    /// drops the sign the pattern needs.
    #[test]
    fn a_column_the_finding_reports_is_withheld() {
        let mut rows = vec!["alice@example.com"; 95];
        rows.extend(["w", "x", "y", "z"]);
        let mut acc = ValueCountsAccumulator::new(64);
        observe_text(&mut acc, &rows);
        assert_eq!(acc.finish(None), ColumnValueCounts::withheld(64, "Email"));

        let mut acc = ValueCountsAccumulator::new(64);
        observe_text(&mut acc, &["+393331234567", "+393331234568"]);
        let mut other = ValueCountsAccumulator::new(64);
        observe_text(&mut other, &["+393331234569"]);
        acc.merge(&other);
        assert_eq!(
            acc.finish(None),
            ColumnValueCounts::withheld(64, "Phone (IT)")
        );
    }

    /// A typed column has no written rows, so its values are weighed by count.
    #[cfg(feature = "arrow")]
    #[test]
    fn a_typed_column_is_withheld_by_row_share() {
        let mut rows = vec![4_111_111_111_111_111_i64; 95];
        rows.extend([1, 2, 3, 4]);
        let mut acc = ValueCountsAccumulator::new(64);
        acc.observe_arrow(&arrow_array::Int64Array::from(rows))
            .unwrap();
        assert_eq!(
            acc.finish(None),
            ColumnValueCounts::withheld(64, "Credit Card")
        );
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn arrow_strings_read_slash_dates_as_text_does() {
        let rows = ["01/02/2024", "12/31/2024"];
        let mut text = ValueCountsAccumulator::new(64);
        observe_text(&mut text, &rows);
        for array in [
            std::sync::Arc::new(arrow_array::StringArray::from(rows.to_vec()))
                as arrow_array::ArrayRef,
            std::sync::Arc::new(arrow_array::LargeStringArray::from(rows.to_vec())),
            std::sync::Arc::new(arrow_array::StringViewArray::from(rows.to_vec())),
        ] {
            let mut arrow = ValueCountsAccumulator::new(64);
            arrow.observe_arrow(&array).unwrap();
            assert_eq!(arrow.finish(None), text.finish(None));
        }
    }

    #[test]
    fn different_caps_merge_under_the_lower_one() {
        let mut wide = ValueCountsAccumulator::new(64);
        observe_text(&mut wide, &["a", "b", "c"]);
        let mut narrow = ValueCountsAccumulator::new(2);
        observe_text(&mut narrow, &["a"]);
        let mut other_way = narrow.clone();
        other_way.merge(&wide);
        wide.merge(&narrow);
        assert_eq!(wide.finish(None), ColumnValueCounts::exceeded(2));
        assert_eq!(other_way.finish(None), ColumnValueCounts::exceeded(2));
    }

    #[test]
    fn identifier_and_geographic_codes_are_not_withheld() {
        let mut acc = ValueCountsAccumulator::new(64);
        observe_text(
            &mut acc,
            &[
                "550e8400-e29b-41d4-a716-446655440000",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "6ba7b811-9dad-11d1-80b4-00c04fd430c8",
            ],
        );
        assert!(matches!(
            acc.finish(None),
            ColumnValueCounts::Complete { .. }
        ));
    }
}
