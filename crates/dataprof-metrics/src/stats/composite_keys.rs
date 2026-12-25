//! Bounded repeat counts for explicitly requested groups of columns.

use std::collections::{HashMap, hash_map::Entry};

#[cfg(feature = "arrow")]
use arrow_array::Array;
use dataprof_core::{
    AnalysisOptions, DataProfilerError, Locale, ValueCountItem, is_null_like_token,
};
use twox_hash::XxHash3_128;

use super::canonical_value::{
    NULL_TAG, encode_present_text, encode_text_month_first, normalize_padded_float_encoding,
    sample_value,
};
#[cfg(feature = "arrow")]
use super::canonical_value::{arrow_text, encode_arrow, encode_present_arrow, pattern_text};
use super::datetime::{SlashReading, SlashTally, reads_month_first, slash_reading};
use super::value_counts::detect_sensitive_value_pattern;
use crate::analysis::patterns::PatternTallies;

const SAMPLE_LIMIT: usize = 5;
const LENGTH_BYTES: usize = size_of::<u64>();

/// Why a key group lists no sample keys.
#[derive(
    Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct KeySamplesWithheld {
    /// The first column of the group that holds sensitive values.
    pub column: String,
    /// The pattern its values match, one the `sensitive_pattern` finding reports.
    pub reason: String,
}

/// Duplicate evidence for one ordered group of key columns.
#[derive(
    Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct CompositeKeySummary {
    /// Column names in tuple order.
    pub columns: Vec<String>,
    /// Rows with at least one non-null key cell.
    pub rows_counted: usize,
    /// Rows skipped because every key cell is null.
    pub rows_skipped_all_null: usize,
    /// Distinct keys observed, or a lower bound once the limit is exceeded.
    pub distinct_keys: usize,
    /// Extra occurrences after the first occurrence of a key.
    /// A lower bound once the limit is exceeded.
    pub repeated_rows: usize,
    /// Keys seen at least twice. A lower bound once the limit is exceeded.
    pub distinct_repeated_keys: usize,
    /// Whether all the counted rows fit the distinct limit.
    /// Counts depend on 128-bit hash equality.
    pub is_exact: bool,
    /// Up to five repeated keys in canonical form, with null cells preserved.
    /// Empty when `samples_withheld` is set.
    pub sample_repeated_keys: Vec<Vec<Option<String>>>,
    /// Set when repeated keys were found and not listed, because a column of
    /// the group matches a sensitive pattern. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "KeySamplesWithheld")]
    pub samples_withheld: Option<KeySamplesWithheld>,
    /// Whether two columns of the group hold ambiguous slash dates and settle
    /// on opposite orders (#1470). The counts then read every ambiguous date
    /// day first and decide nothing. Omitted when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub slash_order_conflict: bool,
    /// Whether the counts witness a repeat under every possible extension of
    /// the observed slash-date orders. Absent without a repeat or on older
    /// reports. Multiple ambiguous columns with a changeable order are
    /// treated conservatively because only the two uniform readings are counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat_survives_slash_order: Option<bool>,
}

impl CompositeKeySummary {
    #[doc(hidden)]
    pub fn withhold_samples(&mut self, withheld: &HashMap<String, String>) {
        if self.sample_repeated_keys.is_empty() {
            return;
        }
        for column in &self.columns {
            if let Some(reason) = withheld.get(column) {
                self.sample_repeated_keys.clear();
                self.samples_withheld = Some(KeySamplesWithheld {
                    column: column.clone(),
                    reason: reason.clone(),
                });
                break;
            }
        }
    }
}

/// Reuses one buffer per requested column and one for the framed key.
/// Only the requested columns accumulate evidence.
#[derive(Default)]
pub struct CompositeKeyTracker {
    fields: HashMap<String, usize>,
    values: Vec<Cell>,
    keys: Vec<Key>,
    frame: Vec<u8>,
    limit: usize,
    locale: Option<Locale>,
    unsupported_field: Option<String>,
}

/// One requested column: its cell in the current row, and the evidence its
/// slash order is decided from.
#[derive(Default)]
struct Cell {
    /// The encoded cell, an ambiguous slash date read day first.
    day_first: Vec<u8>,
    /// The same cell read month first. Empty when the two readings are equal.
    month_first: Vec<u8>,
    /// How the cell reads as a slash date, counted once the row is finished.
    reading: Option<SlashReading>,
    slash: SlashTally,
    /// Whether some cell of the column differed between its two readings.
    ambiguous: bool,
    /// Patterns over the text cells as written and the canonical text of typed
    /// cells, which decide whether the column's values may appear in a sample.
    written: PatternTallies,
    written_rows: usize,
}

impl Cell {
    fn clear(&mut self) {
        self.day_first.clear();
        self.month_first.clear();
        self.reading = None;
    }

    fn read_text(&mut self, text: &str) {
        let trimmed = text.trim();
        self.record_patterns(trimmed);
        let reading = slash_reading(trimmed);
        self.reading = Some(reading);
        if reading == SlashReading::Ambiguous {
            encode_text_month_first(text, &mut self.month_first);
            if self.month_first == self.day_first {
                self.month_first.clear();
            }
        }
    }

    #[cfg(feature = "arrow")]
    fn record_typed_patterns(&mut self) {
        if let Some(text) = pattern_text(&self.day_first) {
            self.written.record(&text, false, None);
        }
        self.written_rows += 1;
    }

    fn record_patterns(&mut self, trimmed: &str) {
        self.written.record(trimmed, false, None);
        self.written_rows += 1;
    }

    fn finish_row(&mut self) {
        if let Some(reading) = self.reading {
            self.slash.record(reading);
        }
        self.ambiguous |= !self.month_first.is_empty();
        self.clear();
    }

    fn encoded(&self, month_first: bool) -> &[u8] {
        if month_first && !self.month_first.is_empty() {
            &self.month_first
        } else {
            &self.day_first
        }
    }
}

struct Key {
    columns: Vec<String>,
    fields: Vec<usize>,
    counted: usize,
    skipped: usize,
    /// The keys with every ambiguous slash date read day first.
    day_first: Counts,
    /// The same rows read month first. Kept from the first row whose key
    /// differs between the two, so a group without such a row counts once.
    month_first: Option<Counts>,
}

#[derive(Clone, Default)]
struct Counts {
    occurrences: HashMap<u128, usize>,
    overflowed: bool,
    samples: Vec<Vec<u8>>,
}

impl CompositeKeyTracker {
    /// Prepare the groups before the first row. Column names may be discovered
    /// later, as in JSON streams.
    pub fn new(options: &AnalysisOptions) -> Self {
        let mut tracker = Self {
            limit: options.unique_keys_exact_limit(),
            locale: options.locale(),
            ..Self::default()
        };
        for columns in options.unique_keys() {
            let fields = columns
                .iter()
                .map(|name| {
                    let next = tracker.fields.len();
                    *tracker.fields.entry(name.clone()).or_insert(next)
                })
                .collect();
            tracker.keys.push(Key {
                columns: columns.clone(),
                fields,
                counted: 0,
                skipped: 0,
                day_first: Counts::default(),
                month_first: None,
            });
        }
        tracker
            .values
            .resize_with(tracker.fields.len(), Cell::default);
        tracker
    }

    /// True when the profile has requested this column in any key.
    pub fn contains(&self, name: &str) -> bool {
        self.fields.contains_key(name)
    }

    /// True when at least one group was requested.
    pub fn is_enabled(&self) -> bool {
        !self.keys.is_empty()
    }

    /// Record a text cell. A missing field in the row is implicitly null.
    pub fn text_field(&mut self, name: &str, value: Option<&str>) {
        self.encode_text_field(name, value, false);
    }

    /// Record a text cell from a column declared as an exact decimal
    /// (PostgreSQL `NUMERIC`, MySQL `DECIMAL`). Keeps the literal digits
    /// instead of normalizing padded binary-float spellings.
    pub fn decimal_text_field(&mut self, name: &str, value: Option<&str>) {
        self.encode_text_field(name, value, true);
    }

    /// Record a text cell that has already been classified as present (`Some`)
    /// or null (`None`) by the caller's shared null matcher.
    #[doc(hidden)]
    pub fn present_text_field(&mut self, name: &str, value: Option<&str>, declared_decimal: bool) {
        if let Some(&index) = self.fields.get(name) {
            let cell = &mut self.values[index];
            cell.clear();
            let Some(text) = value else {
                cell.day_first.push(NULL_TAG);
                return;
            };
            encode_present_text(text, &mut cell.day_first);
            if declared_decimal || !normalize_padded_float_encoding(text, &mut cell.day_first) {
                cell.read_text(text);
            } else {
                cell.record_patterns(text.trim());
            }
        }
    }

    fn encode_text_field(&mut self, name: &str, value: Option<&str>, declared_decimal: bool) {
        self.present_text_field(
            name,
            value.filter(|v| !is_null_like_token(v)),
            declared_decimal,
        );
    }

    #[cfg(feature = "arrow")]
    /// Record an Arrow cell whose type has already been validated.
    pub fn arrow_field(
        &mut self,
        name: &str,
        array: &dyn Array,
        row: usize,
    ) -> Result<(), DataProfilerError> {
        self.encode_arrow_field(name, array, row, false)
    }

    #[cfg(feature = "arrow")]
    #[doc(hidden)]
    pub fn present_arrow_field(
        &mut self,
        name: &str,
        array: &dyn Array,
        row: usize,
    ) -> Result<(), DataProfilerError> {
        self.encode_arrow_field(name, array, row, true)
    }

    #[cfg(feature = "arrow")]
    fn encode_arrow_field(
        &mut self,
        name: &str,
        array: &dyn Array,
        row: usize,
        classified: bool,
    ) -> Result<(), DataProfilerError> {
        let encode = if classified {
            encode_present_arrow
        } else {
            encode_arrow
        };

        if let Some(&index) = self.fields.get(name) {
            let cell = &mut self.values[index];
            cell.clear();
            encode(array, row, &mut cell.day_first).map_err(|error| {
                DataProfilerError::invalid_config(
                    &format!("unique_keys cannot read column {name:?}: {error}"),
                    "Choose scalar key columns.",
                )
            })?;
            if cell.day_first.as_slice() != [NULL_TAG] {
                match arrow_text(array, row) {
                    Some(text) if normalize_padded_float_encoding(text, &mut cell.day_first) => {
                        cell.record_patterns(text.trim());
                    }
                    Some(text) => cell.read_text(text),
                    None => cell.record_typed_patterns(),
                }
            }
        }
        Ok(())
    }

    /// Record that the source supplied a value without a scalar encoding.
    pub fn unsupported_field(&mut self, name: &str) {
        if self.unsupported_field.is_none() && self.contains(name) {
            self.unsupported_field = Some(name.to_owned());
        }
    }

    /// Count the row and clear its cells.
    pub fn finish_row(&mut self) {
        for key in &mut self.keys {
            let ambiguous = key
                .fields
                .iter()
                .any(|&index| !self.values[index].month_first.is_empty());
            let all_null = frame_key(&key.fields, &self.values, false, &mut self.frame);
            if all_null {
                key.skipped += 1;
                continue;
            }
            key.counted += 1;
            if ambiguous && key.month_first.is_none() {
                key.month_first = Some(key.day_first.clone());
            }
            key.day_first.observe(&self.frame, self.limit);
            if let Some(month_first) = &mut key.month_first {
                if ambiguous {
                    frame_key(&key.fields, &self.values, true, &mut self.frame);
                }
                month_first.observe(&self.frame, self.limit);
            }
        }
        for value in &mut self.values {
            value.finish_row();
        }
    }

    /// Add evidence from another partition with the same configured groups.
    /// Samples are kept from repeats witnessed within each partition.
    pub fn merge(&mut self, other: Self) {
        if self.unsupported_field.is_none() {
            self.unsupported_field = other.unsupported_field;
        }
        for (own, incoming) in self.values.iter_mut().zip(&other.values) {
            own.slash.merge(&incoming.slash);
            own.ambiguous |= incoming.ambiguous;
            own.written.merge(&incoming.written);
            own.written_rows += incoming.written_rows;
        }
        for (own, incoming) in self.keys.iter_mut().zip(other.keys) {
            debug_assert_eq!(own.columns, incoming.columns);
            own.counted += incoming.counted;
            own.skipped += incoming.skipped;
            // A side without a month-first copy read the same keys either way.
            if own.month_first.is_some() || incoming.month_first.is_some() {
                let month_first = incoming
                    .month_first
                    .unwrap_or_else(|| incoming.day_first.clone());
                own.month_first
                    .get_or_insert_with(|| own.day_first.clone())
                    .merge(month_first, self.limit);
            }
            own.day_first.merge(incoming.day_first, self.limit);
        }
    }

    /// Summarize each requested group, including groups on empty input.
    pub fn summaries(&self) -> Result<Vec<CompositeKeySummary>, DataProfilerError> {
        if let Some(name) = &self.unsupported_field {
            return Err(DataProfilerError::invalid_config(
                &format!("unique_keys names column {name:?} with an unsupported value type"),
                "Choose scalar key columns.",
            ));
        }
        Ok(self
            .keys
            .iter()
            .map(|key| key.summary(&self.values, self.locale))
            .collect())
    }
}

/// Write a key with the tag and byte length of each payload, which delimit
/// values even when text and binary contain separators. Returns whether every
/// cell is null.
fn frame_key(fields: &[usize], cells: &[Cell], month_first: bool, frame: &mut Vec<u8>) -> bool {
    let mut all_null = true;
    frame.clear();
    for &index in fields {
        let cell = cells[index].encoded(month_first);
        let (tag, payload) = cell.split_first().unwrap_or((&NULL_TAG, &[]));
        all_null &= *tag == NULL_TAG;
        frame.push(*tag);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        frame.extend_from_slice(payload);
    }
    all_null
}

impl Key {
    /// The counts under the order the group's columns settle on. Only a column
    /// with a date that differs between the readings has a say. A `Mixed`
    /// column reads its ambiguous dates day first, as its statistics do.
    fn summary(&self, cells: &[Cell], locale: Option<Locale>) -> CompositeKeySummary {
        let orders = || {
            self.fields
                .iter()
                .map(|&index| &cells[index])
                .filter(|cell| cell.ambiguous)
                .filter_map(|cell| cell.slash.order())
        };
        let any_month_first = orders().any(|order| reads_month_first(Some(order)));
        let conflict = any_month_first && orders().any(|order| !reads_month_first(Some(order)));
        let counts = match &self.month_first {
            Some(month_first) if any_month_first && !conflict => month_first,
            _ => &self.day_first,
        };
        let mut summary = counts.summary(self, conflict);
        if summary.repeated_rows > 0 {
            summary.samples_withheld =
                self.sensitive_column(cells, &summary.sample_repeated_keys, locale);
        }
        if summary.samples_withheld.is_some() {
            summary.sample_repeated_keys.clear();
        }
        if summary.repeated_rows > 0 && !conflict {
            let changeable = orders().any(|order| order.alternate_reading().is_some());
            let alternate = if any_month_first {
                Some(&self.day_first)
            } else {
                self.month_first.as_ref()
            };
            summary.repeat_survives_slash_order = Some(
                !changeable
                    || (orders().count() == 1
                        && alternate.is_some_and(|counts| {
                            counts.occurrences.values().any(|&count| count > 1)
                        })),
            );
        }
        summary
    }

    /// The first column whose values a sample may not show: its rows match a
    /// sensitive pattern, or the sampled values themselves do where few rows
    /// hold them.
    fn sensitive_column(
        &self,
        cells: &[Cell],
        samples: &[Vec<Option<String>>],
        locale: Option<Locale>,
    ) -> Option<KeySamplesWithheld> {
        let columns = self.columns.iter().zip(&self.fields).enumerate();
        columns
            .into_iter()
            .find_map(|(position, (column, &index))| {
                let mut values: Vec<ValueCountItem> = Vec::new();
                for value in samples.iter().filter_map(|key| key[position].as_ref()) {
                    if !values.iter().any(|item| &item.value == value) {
                        values.push(ValueCountItem::new(value.clone(), 1));
                    }
                }
                let cell = &cells[index];
                detect_sensitive_value_pattern(&cell.written, cell.written_rows, &values, locale)
                    .map(|reason| KeySamplesWithheld {
                        column: column.clone(),
                        reason,
                    })
            })
    }
}

impl Counts {
    fn merge(&mut self, incoming: Self, limit: usize) {
        self.overflowed |= incoming.overflowed;
        for (digest, count) in incoming.occurrences {
            let room = self.occurrences.len() < limit;
            match self.occurrences.entry(digest) {
                Entry::Occupied(mut entry) => *entry.get_mut() += count,
                Entry::Vacant(entry) if room => {
                    entry.insert(count);
                }
                Entry::Vacant(_) => self.overflowed = true,
            }
        }
        for sample in incoming.samples {
            self.sample(&sample);
        }
    }

    fn observe(&mut self, frame: &[u8], limit: usize) {
        let digest = XxHash3_128::oneshot(frame);
        let room = self.occurrences.len() < limit;
        match self.occurrences.entry(digest) {
            Entry::Occupied(mut entry) => {
                *entry.get_mut() += 1;
                if *entry.get() == 2 {
                    self.sample(frame);
                }
            }
            Entry::Vacant(entry) if room => {
                entry.insert(1);
            }
            Entry::Vacant(_) => self.overflowed = true,
        }
    }

    fn sample(&mut self, frame: &[u8]) {
        if let Err(index) = self
            .samples
            .binary_search_by(|sample| sample.as_slice().cmp(frame))
            && index < SAMPLE_LIMIT
        {
            if self.samples.len() == SAMPLE_LIMIT {
                self.samples.pop();
            }
            self.samples.insert(index, frame.to_vec());
        }
    }

    fn summary(&self, key: &Key, slash_order_conflict: bool) -> CompositeKeySummary {
        let (repeated_rows, distinct_repeated_keys) = self
            .occurrences
            .values()
            .fold((0, 0), |(rows, distinct), &count| {
                (rows + count - 1, distinct + usize::from(count > 1))
            });
        CompositeKeySummary {
            columns: key.columns.clone(),
            rows_counted: key.counted,
            rows_skipped_all_null: key.skipped,
            distinct_keys: self.occurrences.len(),
            repeated_rows,
            distinct_repeated_keys,
            is_exact: !self.overflowed,
            sample_repeated_keys: self
                .samples
                .iter()
                .map(|frame| read_sample(frame))
                .collect(),
            samples_withheld: None,
            slash_order_conflict,
            repeat_survives_slash_order: None,
        }
    }
}

fn read_sample(mut frame: &[u8]) -> Vec<Option<String>> {
    let mut sample = Vec::new();
    let mut cell = Vec::new();
    while let Some((tag, tail)) = frame.split_first() {
        let (length, tail) = tail.split_at(LENGTH_BYTES);
        let length = u64::from_be_bytes(length.try_into().expect("key length width")) as usize;
        let (payload, rest) = tail.split_at(length);
        cell.clear();
        cell.push(*tag);
        cell.extend_from_slice(payload);
        sample.push(sample_value(&cell));
        frame = rest;
    }
    sample
}

/// Settings recorded for key comparisons. Empty requests omit this setting.
#[derive(
    Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[non_exhaustive]
pub struct UniqueKeySettings {
    /// Requested ordered groups.
    pub groups: Vec<Vec<String>>,
    /// Retained distinct keys per group.
    pub exact_limit: usize,
}

impl Default for UniqueKeySettings {
    fn default() -> Self {
        Self {
            groups: Vec::new(),
            exact_limit: AnalysisOptions::default().unique_keys_exact_limit(),
        }
    }
}

impl UniqueKeySettings {
    /// Record the effective settings, including the default limit.
    pub fn from_options(options: &AnalysisOptions) -> Option<Self> {
        (!options.unique_keys().is_empty()).then(|| Self {
            groups: options.unique_keys().to_vec(),
            exact_limit: options.unique_keys_exact_limit(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracker() -> CompositeKeyTracker {
        CompositeKeyTracker::new(
            &AnalysisOptions::default().with_unique_keys(vec![vec!["a".into(), "b".into()]]),
        )
    }

    fn count(tracker: &mut CompositeKeyTracker, rows: &[(&str, &str)]) {
        for (a, b) in rows {
            tracker.text_field("a", Some(a));
            tracker.text_field("b", Some(b));
            tracker.finish_row();
        }
    }

    fn only(tracker: &CompositeKeyTracker) -> CompositeKeySummary {
        tracker.summaries().unwrap().remove(0)
    }

    /// Every rotation of the rows, whole and cut in two at every point.
    fn every_split(rows: &[(&str, &str)]) -> Vec<CompositeKeySummary> {
        let mut found = Vec::new();
        for start in 0..rows.len() {
            let mut rotated = rows.to_vec();
            rotated.rotate_left(start);
            for cut in 0..=rows.len() {
                let mut left = tracker();
                count(&mut left, &rotated[..cut]);
                let mut right = tracker();
                count(&mut right, &rotated[cut..]);
                left.merge(right);
                found.push(only(&left));
            }
        }
        found
    }

    #[test]
    fn a_sensitive_column_is_found_however_rows_are_split() {
        // The repeated key is not an email: only the merged rows tell. A cut
        // between its two copies leaves the repeat without a sample.
        let rows = [
            ("plain", "1"),
            ("plain", "1"),
            ("a@example.com", "2"),
            ("b@example.com", "3"),
            ("c@example.com", "4"),
        ];
        for summary in every_split(&rows) {
            assert_eq!(summary.repeated_rows, 1);
            assert!(summary.sample_repeated_keys.is_empty(), "{summary:?}");
            let withheld = summary.samples_withheld.expect("withheld");
            assert_eq!((&*withheld.column, &*withheld.reason), ("a", "Email"));
        }
    }

    #[test]
    fn an_ambiguous_date_is_read_in_its_columns_order_however_rows_are_split() {
        /// What it shows, the rows, the repeated rows and whether it conflicts.
        type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], usize, bool);
        let cases: [Case; 9] = [
            (
                "month first, a repeat",
                &[
                    ("12/31/2024", "Z"),
                    ("01/02/2024", "A"),
                    ("2024-01-02", "A"),
                ],
                1,
                false,
            ),
            (
                "month first, none",
                &[
                    ("12/31/2024", "Z"),
                    ("01/02/2024", "A"),
                    ("2024-02-01", "A"),
                ],
                0,
                false,
            ),
            (
                "day first",
                &[
                    ("31/12/2024", "Z"),
                    ("01/02/2024", "A"),
                    ("2024-02-01", "A"),
                ],
                1,
                false,
            ),
            (
                "assumed day first",
                &[("01/02/2024", "A"), ("2024-02-01", "A")],
                1,
                false,
            ),
            (
                "mixed reads day first",
                &[
                    ("12/31/2024", "Z"),
                    ("31/12/2024", "Z"),
                    ("01/02/2024", "A"),
                    ("2024-02-01", "A"),
                ],
                2,
                false,
            ),
            (
                "a datetime",
                &[
                    ("12/31/2024", "Z"),
                    ("01/02/2024 10:00:00", "A"),
                    ("2024-01-02T10:00:00", "A"),
                ],
                1,
                false,
            ),
            (
                "both columns month first",
                &[
                    ("12/31/2024", "12/30/2024"),
                    ("01/02/2024", "03/04/2024"),
                    ("2024-01-02", "2024-03-04"),
                ],
                1,
                false,
            ),
            (
                "opposite orders",
                &[
                    ("12/31/2024", "31/12/2024"),
                    ("01/02/2024", "03/04/2024"),
                    ("2024-01-02", "2024-04-03"),
                ],
                0,
                true,
            ),
            (
                "opposite orders, one ambiguous column",
                &[
                    ("12/31/2024", "31/12/2024"),
                    ("01/02/2024", "03/03/2024"),
                    ("2024-01-02", "2024-03-03"),
                ],
                1,
                false,
            ),
        ];
        let mut wrong = Vec::new();
        for (label, rows, repeated, conflict) in cases {
            for found in every_split(rows) {
                let got = (found.repeated_rows, found.slash_order_conflict);
                if got != (repeated, conflict) || found.rows_counted != rows.len() {
                    wrong.push(format!("{label}: {got:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn a_group_counts_twice_only_from_its_first_ambiguous_row() {
        let mut keys = tracker();
        count(
            &mut keys,
            &[
                ("2024-01-02", "A"),
                ("31/12/2024", "B"),
                ("03/03/2024", "C"),
            ],
        );
        assert!(keys.keys[0].month_first.is_none());
        count(&mut keys, &[("01/02/2024", "A")]);
        assert_eq!(
            keys.keys[0].month_first.as_ref().unwrap().occurrences.len(),
            3
        );
    }

    #[test]
    fn padded_float_spellings_count_as_one_key_in_every_split() {
        type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], usize, usize);
        let cases: [Case; 6] = [
            (
                "padded 0.1",
                &[("0.1", "x"), ("0.10000000000000001", "x")],
                1,
                1,
            ),
            (
                "integer before float",
                &[("1", "a"), ("0.1", "x"), ("0.10000000000000001", "x")],
                2,
                1,
            ),
            (
                "padded subnormal",
                &[("5e-324", "x"), ("4.9406564584124654e-324", "x")],
                1,
                1,
            ),
            ("signed zero", &[("-0.0", "x"), ("0.0", "x")], 1, 1),
            ("exponent vs decimal", &[("1e1", "x"), ("10.0", "x")], 1, 1),
            (
                "zero-padded code vs integer",
                &[("1", "x"), ("01", "x")],
                2,
                0,
            ),
        ];
        let mut wrong = Vec::new();
        for (label, rows, distinct, repeated) in cases {
            for found in every_split(rows) {
                let got = (found.distinct_keys, found.repeated_rows);
                if got != (distinct, repeated) {
                    wrong.push(format!(
                        "{label}: expected ({distinct}, {repeated}), got {got:?}"
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn declared_decimal_text_keeps_distinct_digits() {
        let mut keys = tracker();
        for (a, b) in [("0.1", "x"), ("0.10000000000000001", "x")] {
            keys.decimal_text_field("a", Some(a));
            keys.text_field("b", Some(b));
            keys.finish_row();
        }
        let summary = only(&keys);
        assert_eq!((summary.distinct_keys, summary.repeated_rows), (2, 0));

        let mut equal_decimals = tracker();
        for (a, b) in [("0.10", "x"), ("0.1", "x")] {
            equal_decimals.decimal_text_field("a", Some(a));
            equal_decimals.text_field("b", Some(b));
            equal_decimals.finish_row();
        }
        let summary = only(&equal_decimals);
        assert_eq!((summary.distinct_keys, summary.repeated_rows), (1, 1));
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn arrow_string_arrays_normalize_padded_floats_while_decimals_stay_exact() {
        use arrow_array::{Decimal128Array, LargeStringArray, StringArray, StringViewArray};

        let mut wrong = Vec::new();
        let string_arrays: [(&str, &dyn Array); 3] = [
            (
                "Utf8",
                &StringArray::from(vec!["0.1", "0.10000000000000001"]),
            ),
            (
                "LargeUtf8",
                &LargeStringArray::from(vec!["0.1", "0.10000000000000001"]),
            ),
            (
                "Utf8View",
                &StringViewArray::from(vec!["0.1", "0.10000000000000001"]),
            ),
        ];
        let keys_col = StringArray::from(vec!["x", "x"]);
        for (label, values) in string_arrays {
            let mut keys = tracker();
            for row in 0..2 {
                keys.arrow_field("a", values, row).unwrap();
                keys.arrow_field("b", &keys_col, row).unwrap();
                keys.finish_row();
            }
            let summary = only(&keys);
            if (summary.distinct_keys, summary.repeated_rows) != (1, 1) {
                wrong.push(format!("{label}: {summary:?}"));
            }
        }

        let exact =
            Decimal128Array::from(vec![100_000_000_000_000_000_i128, 100_000_000_000_000_001])
                .with_precision_and_scale(18, 17)
                .unwrap();
        let mut keys = tracker();
        for row in 0..2 {
            keys.arrow_field("a", &exact, row).unwrap();
            keys.arrow_field("b", &keys_col, row).unwrap();
            keys.finish_row();
        }
        let summary = only(&keys);
        if (summary.distinct_keys, summary.repeated_rows) != (2, 0) {
            wrong.push(format!("Decimal128 distinct: {summary:?}"));
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
