use crate::stats::NumericAccumulator;
use crate::types::{ColumnStats, FrequencyItem, TextStats};
use dataprof_core::char_len;
use std::collections::HashMap;

/// Streaming text-length tracker with min, max, mean and log-bucket histogram.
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

    pub fn count(&self) -> u64 {
        self.welford.count()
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

pub fn calculate_text_stats(data: &[String]) -> ColumnStats {
    ColumnStats::Text(compute_text_stats(data))
}

/// Borrowing variant for callers that must filter the column first.
///
/// Filtering through references keeps the caller from duplicating every string
/// in the column just to drop a few of them.
pub fn calculate_text_stats_from_refs(data: &[&String]) -> ColumnStats {
    ColumnStats::Text(compute_text_stats_from_refs(data))
}

/// Compute text length stats over values that have already survived null
/// classification (including an explicit `""` or whitespace string under a
/// replaced vocabulary that treats blanks as data).
pub fn calculate_text_stats_from_present_strs<S: AsRef<str>>(data: &[S]) -> ColumnStats {
    if data.is_empty() {
        return ColumnStats::Text(TextStats::empty());
    }
    let mut min_length = usize::MAX;
    let mut max_length = 0usize;
    let mut total_length = 0usize;
    for value in data {
        let len = char_len(value.as_ref());
        min_length = min_length.min(len);
        max_length = max_length.max(len);
        total_length += len;
    }
    let avg_length = total_length as f64 / data.len() as f64;
    ColumnStats::Text(TextStats::from_lengths(min_length, max_length, avg_length))
}

/// Compute text length stats and return the inner struct directly.
///
/// Frequencies remain unassessed, matching streaming and columnar profiles.
/// Use [`calculate_most_frequent`] or [`calculate_least_frequent`] explicitly
/// when the caller has chosen the population to count.
pub fn compute_text_stats(data: &[String]) -> TextStats {
    let borrowed: Vec<&String> = data.iter().collect();
    compute_text_stats_from_refs(&borrowed)
}

/// Compute text stats over already-borrowed values.
pub fn compute_text_stats_from_refs(data: &[&String]) -> TextStats {
    let non_empty: Vec<&String> = data
        .iter()
        .copied()
        .filter(|s| !s.trim().is_empty())
        .collect();

    if non_empty.is_empty() {
        return TextStats::empty();
    }

    // Unicode scalar values, not UTF-8 bytes: see `dataprof_core::text_units`.
    let lengths: Vec<usize> = non_empty.iter().map(|s| char_len(s)).collect();
    // decode-audit: impossible — non_empty was checked non-empty above, so
    // lengths always has a min and max.
    let min_length = lengths
        .iter()
        .min()
        .copied()
        .expect("non-empty text input has a minimum length");
    let max_length = lengths
        .iter()
        .max()
        .copied()
        .expect("non-empty text input has a maximum length");
    let avg_length = if lengths.is_empty() {
        0.0
    } else {
        lengths.iter().sum::<usize>() as f64 / lengths.len() as f64
    };

    // Match the streaming builders: absence means frequencies were not
    // analyzed. Computing them only for in-memory columns breaks the report
    // contract, while filling them from a reservoir would change the population.
    TextStats::from_lengths(min_length, max_length, avg_length)
}

/// Calculate most frequent strings
pub fn calculate_most_frequent(data: &[&String], top_n: usize) -> Option<Vec<FrequencyItem>> {
    if data.is_empty() {
        return None;
    }

    let freq_map = build_frequency_map(data);
    let total = data.len();

    let mut items = frequency_map_to_items(freq_map, total);

    // Sort by count descending
    items.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.value.cmp(&b.value)));

    // Take top N
    items.truncate(top_n);

    if items.is_empty() { None } else { Some(items) }
}

/// Calculate least frequent strings
pub fn calculate_least_frequent(data: &[&String], bottom_n: usize) -> Option<Vec<FrequencyItem>> {
    if data.is_empty() {
        return None;
    }

    let freq_map = build_frequency_map(data);
    let total = data.len();

    let mut items = frequency_map_to_items(freq_map, total);

    // Sort by count ascending (least frequent first)
    items.sort_by(|a, b| a.count.cmp(&b.count).then_with(|| a.value.cmp(&b.value)));

    // Take bottom N
    items.truncate(bottom_n);

    if items.is_empty() { None } else { Some(items) }
}

/// Build frequency map from data
fn build_frequency_map(data: &[&String]) -> HashMap<String, usize> {
    let mut freq_map = HashMap::new();
    for s in data {
        *freq_map.entry(s.to_string()).or_insert(0) += 1;
    }
    freq_map
}

/// Convert frequency map to FrequencyItem vector
fn frequency_map_to_items(map: HashMap<String, usize>, total: usize) -> Vec<FrequencyItem> {
    map.into_iter()
        .map(|(value, count)| FrequencyItem {
            value,
            count,
            percentage: (count as f64 / total as f64) * 100.0,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_most_frequent() {
        let data = [
            "apple".to_string(),
            "banana".to_string(),
            "apple".to_string(),
            "cherry".to_string(),
            "apple".to_string(),
        ];
        let refs: Vec<&String> = data.iter().collect();
        let freq = calculate_most_frequent(&refs, 2).unwrap();

        assert_eq!(freq[0].value, "apple");
        assert_eq!(freq[0].count, 3);
        assert_eq!(freq[0].percentage, 60.0);
        assert_eq!(freq.len(), 2);
    }

    #[test]
    fn test_least_frequent() {
        let data = [
            "apple".to_string(),
            "banana".to_string(),
            "apple".to_string(),
            "cherry".to_string(),
            "apple".to_string(),
        ];
        let refs: Vec<&String> = data.iter().collect();
        let freq = calculate_least_frequent(&refs, 2).unwrap();

        // Should have banana and cherry (both count 1)
        assert_eq!(freq.len(), 2);
        assert_eq!(freq[0].count, 1);
        assert_eq!(freq[1].count, 1);
    }

    #[test]
    fn test_text_lengths_ignore_empty() {
        let data = vec!["value".to_string(), "".to_string(), "  ".to_string()];
        let stats = calculate_text_stats(&data);

        match stats {
            ColumnStats::Text(t) => {
                assert_eq!(t.min_length, 5);
                assert_eq!(t.max_length, 5);
                assert_eq!(t.avg_length, 5.0);
                assert_eq!(t.most_frequent, None);
                assert_eq!(t.least_frequent, None);
            }
            _ => panic!("Expected Text stats"),
        }
    }

    #[test]
    fn test_calculate_text_stats_empty() {
        let data: Vec<String> = vec![];
        let stats = calculate_text_stats(&data);

        match stats {
            ColumnStats::Text(t) => {
                assert_eq!(t.min_length, 0);
                assert_eq!(t.max_length, 0);
                assert_eq!(t.avg_length, 0.0);
                assert_eq!(t.most_frequent, None);
                assert_eq!(t.least_frequent, None);
            }
            _ => panic!("Expected Text stats"),
        }
    }

    #[test]
    fn test_calculate_text_stats_basic() {
        let data = vec!["hello".to_string(), "world".to_string(), "test".to_string()];
        let stats = calculate_text_stats(&data);

        match stats {
            ColumnStats::Text(t) => {
                assert_eq!(t.min_length, 4); // "test"
                assert_eq!(t.max_length, 5); // "hello"/"world"
                assert!((t.avg_length - 4.666666).abs() < 0.01);
                assert_eq!(t.most_frequent, None);
                assert_eq!(t.least_frequent, None);
            }
            _ => panic!("Expected Text stats"),
        }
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
}
