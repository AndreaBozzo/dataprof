use crate::stats::accumulator::ValueKey;
use crate::stats::{ExactDecimal, NumericAccumulator, ParsedNumber};
use crate::types::{ColumnStats, ExactNumericStats, NumericStats, Quartiles};
use std::collections::HashMap;

const SAMPLE_THRESHOLD: usize = 10_000;

/// Seed for the order-statistics reservoir. Fixed so the same values always
/// yield the same median, quartiles, mode and shape statistics: a profiler
/// that answers differently on every run for identical input is not
/// deterministic, and the streaming reservoir is seeded for the same reason.
const SAMPLE_SEED: u64 = 0xDA7A_900D_F00D_5EED;

pub fn calculate_numeric_stats(data: &[String]) -> ColumnStats {
    ColumnStats::Numeric(compute_numeric_stats(data))
}

/// Compute numeric stats and return the inner struct directly.
pub fn compute_numeric_stats(data: &[String]) -> NumericStats {
    compute_numeric_stats_with_parsed_count(data).0
}

/// Compute numeric stats plus the number of values they cover — the count of
/// cells that parsed as a finite number. Lets callers derive invalid-value
/// counts without a second parse pass over the data.
pub fn compute_numeric_stats_with_parsed_count(data: &[String]) -> (NumericStats, usize) {
    compute_parsed_stats(data, ParsedNumber::parse, false)
}

/// [`compute_numeric_stats_with_parsed_count`] over already-filtered `&str`
/// values (avoiding string clones after null classification).
pub fn compute_numeric_stats_from_strs(data: &[&str]) -> (NumericStats, usize) {
    compute_parsed_stats(data, ParsedNumber::parse, false)
}

/// [`compute_numeric_stats_with_parsed_count`] for an integer column, which
/// also reports its order statistics exactly in `exact` (#1038).
pub fn compute_integer_stats_with_parsed_count(data: &[String]) -> (NumericStats, usize) {
    compute_parsed_stats(data, ParsedNumber::parse, true)
}

/// [`compute_integer_stats_with_parsed_count`] over already-filtered `&str`
/// values.
pub fn compute_integer_stats_from_strs(data: &[&str]) -> (NumericStats, usize) {
    compute_parsed_stats(data, ParsedNumber::parse, true)
}

/// [`compute_numeric_stats_with_parsed_count`] for the renderings of a column
/// typed as a decimal, read with [`ParsedNumber::parse_decimal`] (#1149), with
/// its order statistics exactly in `exact` (#1038).
pub fn compute_decimal_stats_with_parsed_count(data: &[String]) -> (NumericStats, usize) {
    compute_parsed_stats(data, ParsedNumber::parse_decimal, true)
}

/// [`compute_decimal_stats_with_parsed_count`] over already-filtered `&str`
/// values.
pub fn compute_decimal_stats_from_strs(data: &[&str]) -> (NumericStats, usize) {
    compute_parsed_stats(data, ParsedNumber::parse_decimal, true)
}

/// `exact`: the column is of a kind held exactly, an integer or a decimal one,
/// and reports [`ExactNumericStats`].
fn compute_parsed_stats<S: AsRef<str>>(
    data: &[S],
    parse: fn(&str) -> Option<ParsedNumber>,
    exact: bool,
) -> (NumericStats, usize) {
    // Cells that do not parse are non-numeric values (nulls, tokens like
    // "N/A"), excluded from numeric stats by design.
    let parsed: Vec<ParsedNumber> = data.iter().filter_map(|s| parse(s.as_ref())).collect();
    let numbers: Vec<f64> = parsed.iter().map(|number| number.to_f64()).collect();
    let parsed_count = numbers.len();

    if numbers.is_empty() {
        return (NumericStats::empty(), 0);
    }

    // An integer beyond 2^53, or a decimal beyond `f64`, is rounded in
    // `numbers`, so its spread is taken from the exact values instead (#877,
    // #1149). The SIMD path only reads `f64`.
    let wide = parsed
        .iter()
        .any(|number| !matches!(number, ParsedNumber::Float(_)));

    // Single stable pass for the base statistics, in source order through the
    // same scalar update the streaming routes use, so a column reports the same
    // variance on every route (#1594): a SIMD reduction adds in another order
    // and lands on the other side of a rounding tie. `NumericAccumulator`
    // carries Welford's mean and M2 alongside a compensated sum, so the
    // variance of a small spread on a large offset survives and the mean
    // survives both cancellation and an overflowing sum.
    let base: NumericAccumulator = parsed.iter().copied().collect();
    let min = base.min().expect("accumulator covers a non-empty column");
    let max = base.max().expect("accumulator covers a non-empty column");
    let mean = base.mean();
    let raw_variance = base.sample_variance();
    let raw_std_dev = base.sample_std_dev();
    let variance = raw_variance.is_finite().then_some(raw_variance);
    let std_dev = raw_std_dev.is_finite().then_some(raw_std_dev);

    // Determine if we need sampling for large datasets
    let (sample_data, is_approximate) = if numbers.len() > SAMPLE_THRESHOLD {
        (reservoir_sample(&numbers, SAMPLE_THRESHOLD), Some(true))
    } else {
        (numbers.clone(), Some(false))
    };

    // Statistics requiring sorted/complete data
    let mut sorted_data = sample_data.clone();
    sorted_data.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

    let median = calculate_median(&sorted_data);
    let mut quartiles = calculate_quartiles(&sorted_data);
    let coefficient_of_variation =
        std_dev.and_then(|value| calculate_coefficient_of_variation(value, mean));

    // The sample held exactly, for a wide column and for a column whose kind
    // reports exact order statistics: rounded values can tie or coincide where
    // the exact ones do not. The same indices as `sample_data`.
    let reservoir;
    let wide_sample: &[ParsedNumber] = if is_approximate == Some(true) && (wide || exact) {
        reservoir = reservoir_sample(&parsed, SAMPLE_THRESHOLD);
        &reservoir
    } else {
        &parsed
    };
    let sorted_sample = if wide || exact {
        let mut sorted = wide_sample.to_vec();
        sorted.sort_by(|a, b| a.value_cmp(*b));
        sorted
    } else {
        Vec::new()
    };
    let exact_mode = if wide || exact {
        calculate_exact_mode(wide_sample)
    } else {
        None
    };
    let pivot = if wide { exact_pivot(wide_sample) } else { None };

    // Shape estimators use moments from the same population. If a reservoir
    // was needed, its mean and sample deviation belong with its higher moments.
    // They do not depend on a shift, so a wide column takes them from exact
    // deviations: the rounded values would standardize to multiples of the
    // `f64` spacing over a spread far smaller than it.
    let deviations = if wide {
        deviations_from(wide_sample, pivot)
    } else {
        Vec::new()
    };
    let shape_data: &[f64] = if wide { &deviations } else { &sample_data };
    let shape_base = if wide || is_approximate == Some(true) {
        shape_data.iter().copied().collect()
    } else {
        base
    };
    let shape_mean = shape_base.mean();
    let shape_std_dev = shape_base.sample_std_dev();
    let skewness = std_dev.and_then(|_| calculate_skewness(shape_data, shape_mean, shape_std_dev));
    let kurtosis = std_dev.and_then(|_| calculate_kurtosis(shape_data, shape_mean, shape_std_dev));

    // Per-column outlier count using the same Tukey IQR rule as the global
    // accuracy.outlier_ratio dimension (k = 1.5). Returns `None` for tiny
    // samples to mirror the global metric's behaviour.
    //
    // A wide column counts its mode over exact values, and takes the IQR and
    // the outlier fences from exact differences between its values: rounded,
    // distinct values tie for a mode, and the quartiles of a spread narrower
    // than the `f64` spacing coincide (#1038).
    let (mode, outlier_count) = if wide {
        let tukey = ExactTukey::new(&sorted_sample, TUKEY_K);
        if let (Some(reported), Some(tukey)) = (quartiles.as_mut(), tukey.as_ref()) {
            reported.iqr = tukey.iqr;
        }
        let outliers = tukey
            .filter(|_| parsed.len() >= 4)
            .map(|tukey| tukey.count_outliers(&parsed));
        (exact_mode.map(ParsedNumber::to_f64), outliers)
    } else {
        (
            calculate_mode(&sample_data),
            count_outliers_iqr(&numbers, quartiles.as_ref(), 4),
        )
    };

    // An integer or decimal column's values are held exactly, so its median
    // and quartiles are interpolated on them and rounded to `f64` once.
    // Rounding the two values first cancels their difference: the midpoint of
    // -2^53 and 2^53 + 1 is 0.5, and of their nearest `f64` values 0 (#1334).
    //
    // A float column stays on `f64` even when it is wide. Its text may be an
    // Arrow double written out in digits (`44918740094933100000` for
    // 4.49187400949331e19), which reads as an exact integer that is not the
    // double, so interpolating on it would move a correct median.
    //
    // A column whose values all fit `f64` also stays on it: there the two
    // agree up to the last bit, which can still decide a serialized digit
    // (0.145 against 0.14500000000000002), and its CSV and `Float64` twins
    // are interpolated in `f64`.
    let order = if exact {
        exact_order_stats(
            &sorted_sample,
            (base.min_value(), base.max_value()),
            exact_mode,
        )
    } else {
        None
    };
    let mut median = median;
    if let Some(order) = order.as_ref().filter(|_| wide) {
        if let Some(exact_median) = order.median.as_deref() {
            median = Some(rounded(exact_median));
        }
        if let Some(reported) = quartiles.as_mut() {
            for (field, exact_value) in [
                (&mut reported.q1, &order.q1),
                (&mut reported.q2, &order.q2),
                (&mut reported.q3, &order.q3),
            ] {
                if let Some(exact_value) = exact_value.as_deref() {
                    *field = rounded(exact_value);
                }
            }
        }
    }

    let mut stats = NumericStats::empty();
    stats.min = min;
    stats.max = max;
    stats.mean = mean;
    stats.std_dev = std_dev;
    stats.variance = variance;
    stats.median = median;
    stats.quartiles = quartiles;
    stats.mode = mode;
    stats.coefficient_of_variation = coefficient_of_variation;
    stats.skewness = skewness;
    stats.kurtosis = kurtosis;
    stats.is_approximate = is_approximate;
    stats.outlier_count = outlier_count;
    stats.exact = if exact { order } else { None };
    (stats, parsed_count)
}

/// The `f64` nearest an exact order statistic. The text is a canonical
/// decimal [`exact_order_stats`] wrote, digits with an optional sign and
/// point, which `f64` parsing reads correctly rounded.
fn rounded(canonical: &str) -> f64 {
    canonical
        .parse()
        .expect("a canonical decimal string parses as f64")
}

/// The order statistics of a sample sorted by value, exactly (#1038): Type 7
/// quartiles, as the `f64` ones, interpolated in quarters, and the median as
/// the second quartile, which is the midpoint of the middle two for an even
/// count. `extremes` cover every value, as `min` and `max` do, where the
/// sample may not. `None` when a value has no exact form; a median or
/// quartile whose two values cannot share one scale in `i128` is left out on
/// its own.
fn exact_order_stats(
    sorted: &[ParsedNumber],
    extremes: (Option<ParsedNumber>, Option<ParsedNumber>),
    mode: Option<ParsedNumber>,
) -> Option<ExactNumericStats> {
    let values: Vec<ExactDecimal> = sorted
        .iter()
        .map(|number| number.exact_value())
        .collect::<Option<_>>()?;
    if values.is_empty() {
        return None;
    }
    // The `quarter`-th quartile: position `(n - 1) × quarter / 4`, counted in
    // quarters so that it stays an integer.
    let quartile = |quarter: usize| -> Option<String> {
        let position = (values.len() - 1) * quarter;
        let (lower, weight) = (position / 4, (position % 4) as u128);
        let base = values[lower];
        if weight == 0 {
            return Some(base.canonical());
        }
        base.interpolated(values[lower + 1], weight)
    };
    let quartiles = values.len() >= 4;
    let mut exact =
        ExactNumericStats::new(extremes.0?.exact_string()?, extremes.1?.exact_string()?);
    exact.median = quartile(2);
    exact.q1 = quartiles.then(|| quartile(1)).flatten();
    exact.q2 = quartiles.then(|| quartile(2)).flatten();
    exact.q3 = quartiles.then(|| quartile(3)).flatten();
    exact.mode = match mode {
        Some(number) => Some(number.exact_value()?.canonical()),
        None => None,
    };
    Some(exact)
}

/// Count IQR outliers given pre-computed quartiles. Returns `None` when the
/// sample is too small to produce a meaningful estimate.
fn count_outliers_iqr(
    values: &[f64],
    quartiles: Option<&Quartiles>,
    min_samples: usize,
) -> Option<usize> {
    if values.len() < min_samples {
        return None;
    }
    let q = quartiles?;
    // An IQR beyond the `f64` range puts both fences beyond it too, so no
    // finite value can fall outside them.
    let Some(iqr) = q.iqr else {
        return Some(0);
    };
    let lower = q.q1 - 1.5 * iqr;
    let upper = q.q3 + 1.5 * iqr;
    Some(values.iter().filter(|&&v| v < lower || v > upper).count())
}

/// Calculate median from sorted data
pub fn calculate_median(sorted_data: &[f64]) -> Option<f64> {
    if sorted_data.is_empty() {
        return None;
    }

    let len = sorted_data.len();
    #[allow(clippy::manual_is_multiple_of)]
    if len % 2 == 0 {
        // Even number of elements - average of two middle values
        let mid1 = sorted_data[len / 2 - 1];
        let mid2 = sorted_data[len / 2];
        Some(mid1.midpoint(mid2))
    } else {
        // Odd number of elements - middle value
        Some(sorted_data[len / 2])
    }
}

/// Calculate quartiles using Type 7 interpolation (R/Excel default)
pub fn calculate_quartiles(sorted_data: &[f64]) -> Option<Quartiles> {
    if sorted_data.len() < 4 {
        return None;
    }

    let n = sorted_data.len() as f64;

    let q1 = calculate_percentile(sorted_data, 0.25, n);
    let q2 = calculate_percentile(sorted_data, 0.50, n);
    let q3 = calculate_percentile(sorted_data, 0.75, n);

    let iqr = q3 - q1;

    Some(Quartiles::new(q1, q2, q3, iqr.is_finite().then_some(iqr)))
}

/// Calculate percentile using Type 7 linear interpolation (R/Excel/pandas default)
fn calculate_percentile(sorted_data: &[f64], p: f64, n: f64) -> f64 {
    // Type 7 (0-indexed): pos = p * (n - 1)
    let pos = p * (n - 1.0);

    if pos < 0.0 {
        return sorted_data[0];
    }
    if pos >= n - 1.0 {
        return sorted_data[(n as usize) - 1];
    }

    let lower_idx = pos.floor() as usize;
    let upper_idx = pos.ceil() as usize;

    if lower_idx == upper_idx {
        sorted_data[lower_idx]
    } else {
        let weight = pos - lower_idx as f64;
        sorted_data[lower_idx] * (1.0 - weight) + sorted_data[upper_idx] * weight
    }
}

/// Calculate mode (most frequent value)
/// For multimodal distributions, returns the smallest value with maximum frequency
pub fn calculate_mode(data: &[f64]) -> Option<f64> {
    if data.is_empty() {
        return None;
    }

    let mut freq_map: HashMap<u64, usize> = HashMap::new();

    // Count the actual values, without rounding distinct small numbers into
    // the same bucket. Signed zeros compare equal numerically.
    for &value in data {
        if !value.is_finite() {
            continue;
        }
        let key = if value == 0.0 { 0 } else { value.to_bits() };
        *freq_map.entry(key).or_insert(0) += 1;
    }

    // Find maximum frequency
    let max_freq = *freq_map.values().max()?;

    // If all values are unique, return None
    if max_freq == 1 {
        return None;
    }

    // Find all values with maximum frequency and return the smallest (deterministic)
    freq_map
        .iter()
        .filter(|(_, count)| **count == max_freq)
        .map(|(&bits, _)| f64::from_bits(bits))
        .min_by(f64::total_cmp)
}

/// Calculate coefficient of variation (CV)
pub fn calculate_coefficient_of_variation(std_dev: f64, mean: f64) -> Option<f64> {
    // Reject a mean indistinguishable from zero relative to the spread. This
    // condition is invariant under a change of measurement units.
    if !mean.is_finite() || !std_dev.is_finite() || mean.abs() <= f64::EPSILON * std_dev.abs() {
        None
    } else {
        let value = (std_dev / mean.abs()) * 100.0;
        value.is_finite().then_some(value)
    }
}

/// Adjusted Fisher-Pearson sample skewness, as in pandas `Series.skew`.
/// `std_dev` must be the sample standard deviation of `data`.
pub fn calculate_skewness(data: &[f64], mean: f64, std_dev: f64) -> Option<f64> {
    // An infinite std_dev would standardize every value to 0.0; a non-finite
    // mean fails the result check below.
    if data.len() < 3 || !mean.is_finite() || !std_dev.is_finite() || std_dev < 0.0 {
        return None;
    }
    if std_dev == 0.0 {
        return Some(0.0);
    }

    let n = data.len() as f64;
    let sum_cubed: f64 = data
        .iter()
        .map(|&x| {
            let z = (x - mean) / std_dev;
            z * z * z
        })
        .sum();

    let value = n / ((n - 1.0) * (n - 2.0)) * sum_cubed;
    value.is_finite().then_some(value)
}

/// Adjusted Fisher sample excess kurtosis, as in pandas `Series.kurt`.
/// `std_dev` must be the sample standard deviation of `data`.
pub fn calculate_kurtosis(data: &[f64], mean: f64, std_dev: f64) -> Option<f64> {
    // Same guards as `calculate_skewness`.
    if data.len() < 4 || !mean.is_finite() || !std_dev.is_finite() || std_dev < 0.0 {
        return None;
    }
    if std_dev == 0.0 {
        return Some(0.0);
    }

    let n = data.len() as f64;
    let sum_fourth: f64 = data
        .iter()
        .map(|&x| {
            let z = (x - mean) / std_dev;
            let z2 = z * z;
            z2 * z2
        })
        .sum();

    let value = n * (n + 1.0) / ((n - 1.0) * (n - 2.0) * (n - 3.0)) * sum_fourth
        - 3.0 * (n - 1.0).powi(2) / ((n - 2.0) * (n - 3.0));
    value.is_finite().then_some(value)
}

/// The first value held exactly, an integer beyond 2^53 or a decimal beyond
/// `f64`, with its nearest `f64` and the remainder beyond it: the pivot
/// [`deviations_from`] measures from.
fn exact_pivot(values: &[ParsedNumber]) -> Option<(ExactDecimal, f64, f64)> {
    values.iter().find_map(|number| {
        let exact = number.exact()?;
        let high = number.to_f64();
        Some((exact, high, exact.low_part(high)))
    })
}

/// Each value minus `pivot`, with the differences between exact values taken
/// exactly; every value as its `f64` when there is no pivot. Values near
/// 1.76e18 sit 256 apart as `f64`, so a spread of a few units only survives
/// as deviations (#877), and so does a spread of cents on 10^15 (#1149).
fn deviations_from(values: &[ParsedNumber], pivot: Option<(ExactDecimal, f64, f64)>) -> Vec<f64> {
    let Some((pivot, pivot_high, pivot_low)) = pivot else {
        return values.iter().map(|number| number.to_f64()).collect();
    };
    values
        .iter()
        .map(|number| {
            number
                .exact()
                .and_then(|exact| exact.minus(pivot))
                .unwrap_or_else(|| (number.to_f64() - pivot_high) - pivot_low)
        })
        .collect()
}

/// The Tukey multiplier the per-column outlier count uses.
const TUKEY_K: f64 = 1.5;

/// Tukey's IQR rule over values held exactly (#1038). Each quartile is
/// interpolated between two neighbouring values (Type 7), and the IQR and the
/// fences are formed from exact differences between those values and the one
/// compared, each rounded once. Measuring every value from one distant pivot
/// instead would round a spread of small values to nothing beside a large one.
/// `accuracy.outlier_ratio` counts with it too, so the two agree (#1181).
pub(crate) struct ExactTukey<'a> {
    /// The value at or below each quartile, and the quartile's distance
    /// above it.
    q1_anchor: &'a ParsedNumber,
    q1_offset: f64,
    q3_anchor: &'a ParsedNumber,
    q3_offset: f64,
    /// `q3 - q1`, or `None` when it exceeds the `f64` range.
    iqr: Option<f64>,
    k: f64,
}

impl<'a> ExactTukey<'a> {
    /// `None` below four values, as [`calculate_quartiles`].
    pub(crate) fn new(sorted: &'a [ParsedNumber], k: f64) -> Option<Self> {
        if sorted.len() < 4 {
            return None;
        }
        let quartile = |p: f64| {
            let position = p * (sorted.len() - 1) as f64;
            let (lower, upper) = (position.floor() as usize, position.ceil() as usize);
            let weight = position - lower as f64;
            // A weight of zero leaves the anchor: an infinite difference to
            // the next value must not turn that into NaN.
            let offset = if weight == 0.0 {
                0.0
            } else {
                weight * sorted[upper].minus_value(sorted[lower])
            };
            (&sorted[lower], offset)
        };
        let (q1_anchor, q1_offset) = quartile(0.25);
        let (q3_anchor, q3_offset) = quartile(0.75);
        let iqr = q3_anchor.minus_value(*q1_anchor) + q3_offset - q1_offset;
        Some(Self {
            q1_anchor,
            q1_offset,
            q3_anchor,
            q3_offset,
            iqr: iqr.is_finite().then_some(iqr),
            k,
        })
    }

    /// Finite `(lower_fence, upper_fence)` pair for reporting, or `None` when
    /// the IQR or either fence overflows `f64`.
    pub(crate) fn fences(&self) -> Option<(f64, f64)> {
        let iqr = self.iqr?;
        let lower = self.q1_anchor.to_f64() + self.q1_offset - self.k * iqr;
        let upper = self.q3_anchor.to_f64() + self.q3_offset + self.k * iqr;
        (lower.is_finite() && upper.is_finite()).then_some((lower, upper))
    }

    /// Values below `q1 - k·IQR` or above `q3 + k·IQR`, each compared by its
    /// exact difference from the nearer quartile's anchor. An IQR beyond the
    /// `f64` range puts both fences beyond it, as in [`count_outliers_iqr`].
    pub(crate) fn count_outliers(&self, values: &[ParsedNumber]) -> usize {
        let Some(iqr) = self.iqr else {
            return 0;
        };
        let below = self.q1_offset - self.k * iqr;
        let above = self.q3_offset + self.k * iqr;
        values
            .iter()
            .filter(|value| {
                value.minus_value(*self.q1_anchor) < below
                    || value.minus_value(*self.q3_anchor) > above
            })
            .count()
    }
}

/// [`calculate_mode`] over exact values: the most frequent value, the
/// smallest of those tied; `None` when every value is distinct (#1038).
fn calculate_exact_mode(values: &[ParsedNumber]) -> Option<ParsedNumber> {
    let mut counts: HashMap<ValueKey, (usize, ParsedNumber)> = HashMap::new();
    for &number in values {
        counts.entry(number.value_key()).or_insert((0, number)).0 += 1;
    }
    let max_freq = counts.values().map(|(count, _)| *count).max()?;
    if max_freq == 1 {
        return None;
    }
    counts
        .values()
        .filter(|(count, _)| *count == max_freq)
        .map(|(_, number)| *number)
        .min_by(|a, b| a.value_cmp(*b))
}

/// Reservoir sampling for large datasets, seeded so the sample is the same
/// on every run for the same values.
fn reservoir_sample<T: Copy>(data: &[T], k: usize) -> Vec<T> {
    use rand::rngs::SmallRng;
    use rand::{Rng, SeedableRng};

    if data.len() <= k {
        return data.to_vec();
    }

    let mut rng = SmallRng::seed_from_u64(SAMPLE_SEED);
    let mut reservoir: Vec<T> = data[0..k].to_vec();

    for (i, &value) in data.iter().enumerate().skip(k) {
        let j = rng.random_range(0..=i);
        if j < k {
            reservoir[j] = value;
        }
    }

    reservoir
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampled_shape_moments_use_the_same_retained_population() {
        let values: Vec<f64> = (0..50_000).map(|i| ((i * 7919) % 50_000) as f64).collect();
        let sample = reservoir_sample(&values, SAMPLE_THRESHOLD);
        let n = sample.len() as f64;
        let mean = sample.iter().sum::<f64>() / n;
        let deviation = (sample.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0)).sqrt();
        let skew = n / ((n - 1.0) * (n - 2.0))
            * sample
                .iter()
                .map(|x| ((x - mean) / deviation).powi(3))
                .sum::<f64>();
        let kurt = n * (n + 1.0) / ((n - 1.0) * (n - 2.0) * (n - 3.0))
            * sample
                .iter()
                .map(|x| ((x - mean) / deviation).powi(4))
                .sum::<f64>()
            - 3.0 * (n - 1.0).powi(2) / ((n - 2.0) * (n - 3.0));
        let stats =
            compute_numeric_stats(&values.iter().map(ToString::to_string).collect::<Vec<_>>());
        assert!((stats.skewness.unwrap() - skew).abs() < 1e-9);
        assert!((stats.kurtosis.unwrap() - kurt).abs() < 1e-9);
    }

    #[test]
    fn sampled_statistics_are_the_same_on_every_run() {
        // Above the threshold the order statistics come from a reservoir; an
        // unseeded one gave a different median on each call for the same data.
        let data: Vec<String> = (0..50_000)
            .map(|n| ((n * 7919) % 50_000).to_string())
            .collect();
        let first = compute_numeric_stats(&data);
        let second = compute_numeric_stats(&data);
        assert_eq!(first.is_approximate, Some(true));
        assert_eq!(first.median, second.median);
        assert_eq!(first.quartiles, second.quartiles);
        assert_eq!(first.mode, second.mode);
        assert_eq!(first.skewness, second.skewness);
        assert_eq!(first.kurtosis, second.kurtosis);
        assert_eq!(first.outlier_count, second.outlier_count);
    }

    #[test]
    fn test_median_odd_count() {
        let sorted = vec![1.0, 2.0, 3.0];
        assert_eq!(calculate_median(&sorted), Some(2.0));
    }

    #[test]
    fn test_median_even_count() {
        let sorted = vec![1.0, 2.0, 3.0, 4.0];
        assert_eq!(calculate_median(&sorted), Some(2.5));
    }

    #[test]
    fn test_median_empty() {
        let sorted: Vec<f64> = vec![];
        assert_eq!(calculate_median(&sorted), None);
    }

    #[test]
    fn median_preserves_finite_extremes_and_subnormals() {
        assert_eq!(calculate_median(&[f64::MAX, f64::MAX]), Some(f64::MAX));
        assert_eq!(calculate_median(&[-f64::MAX, f64::MAX]), Some(0.0));
        let smallest = f64::from_bits(1);
        assert_eq!(calculate_median(&[smallest, smallest]), Some(smallest));
    }

    #[test]
    fn test_quartiles() {
        let sorted = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let q = calculate_quartiles(&sorted).unwrap();
        assert!((q.q1 - 2.0).abs() < 0.01);
        assert_eq!(q.q2, 3.0);
        assert!((q.q3 - 4.0).abs() < 0.01);
        assert!((q.iqr.unwrap() - 2.0).abs() < 0.01);
    }

    #[test]
    fn test_quartiles_small_dataset() {
        let sorted = vec![1.0, 2.0];
        assert_eq!(calculate_quartiles(&sorted), None);
    }

    #[test]
    fn test_mode_unique_values() {
        let data = vec![1.0, 2.0, 3.0];
        assert_eq!(calculate_mode(&data), None);
    }

    #[test]
    fn test_mode_with_duplicates() {
        let data = vec![1.0, 2.0, 2.0, 3.0];
        assert_eq!(calculate_mode(&data), Some(2.0));
    }

    #[test]
    fn test_mode_empty() {
        let data: Vec<f64> = vec![];
        assert_eq!(calculate_mode(&data), None);
    }

    #[test]
    fn mode_counts_exact_values_and_breaks_ties_numerically() {
        assert_eq!(calculate_mode(&[1e-12, 2e-12, 3e-12]), None);
        assert_eq!(calculate_mode(&[1e-12, 1e-12, 2e-12]), Some(1e-12));
        assert_eq!(calculate_mode(&[-0.0, 0.0, 1.0, 1.0]), Some(0.0));
        assert_eq!(calculate_mode(&[2.0, -3.0, 2.0, -3.0]), Some(-3.0));
        assert_eq!(calculate_mode(&[f64::NAN, f64::INFINITY]), None);
    }

    #[test]
    fn test_skewness_symmetric() {
        let data = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let mean = 3.0;
        let std_dev = (2.0_f64).sqrt();
        let skew = calculate_skewness(&data, mean, std_dev).unwrap();
        assert!(skew.abs() < 0.1); // Symmetric distribution
    }

    #[test]
    fn test_coefficient_of_variation() {
        let cv = calculate_coefficient_of_variation(10.0, 100.0);
        assert_eq!(cv, Some(10.0));
    }

    #[test]
    fn test_cv_zero_mean() {
        let cv = calculate_coefficient_of_variation(1.0, 0.0);
        assert_eq!(cv, None);
    }

    #[test]
    fn test_kurtosis() {
        let data = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let mean = 3.0;
        let std_dev = (2.0_f64).sqrt();
        let kurt = calculate_kurtosis(&data, mean, std_dev);
        assert!(kurt.is_some());
    }

    /// The batch path is what an in-memory source (a dict, a DataFrame) is
    /// profiled with. No engine supplies exact stream aggregates to override
    /// these numbers there, so this is the whole answer (#670, #671).
    #[test]
    fn batch_stats_are_numerically_stable() {
        fn column(values: &[f64]) -> NumericStats {
            let cells: Vec<String> = values.iter().map(|value| value.to_string()).collect();
            compute_numeric_stats(&cells)
        }

        // A small spread on a large offset: `sum_squares - n * mean²` cancels
        // it away entirely, reporting a varying column as constant.
        for base in [1e6, 1e8, 1e9, 1e12] {
            let stats = column(&[base, base + 1.0, base + 2.0, base + 3.0]);
            // Equality, not a tolerance: four values accumulate to the
            // correctly rounded answer at every offset here.
            assert_eq!(stats.variance, Some(5.0 / 3.0), "offset {base}");
            assert_eq!(stats.std_dev, Some((5.0f64 / 3.0).sqrt()), "offset {base}");
            assert_eq!(stats.mean, base + 1.5, "offset {base}");
        }

        // Past the SIMD threshold, where the lanes accumulate independently.
        let many: Vec<f64> = (0..500).map(|i| 1e9 + (i % 4) as f64).collect();
        let expected_variance = (0..4)
            .map(|i| 125.0 * (i as f64 - 1.5).powi(2))
            .sum::<f64>()
            / (many.len() as f64 - 1.0);
        let stats = column(&many);
        assert!(
            (stats.variance.unwrap() - expected_variance).abs() < 1e-6,
            "500 values reported variance {:?}",
            stats.variance
        );

        // Large values that cancel: the unit contribution is the whole mean.
        for values in [[1e16, 1.0, -1e16], [1e16, -1e16, 1.0]] {
            let stats = column(&values);
            assert!(
                (stats.mean - 1.0 / 3.0).abs() < 1e-9,
                "{values:?} reported mean {}",
                stats.mean
            );
        }

        // A representable mean whose naive sum is not representable.
        assert_eq!(column(&[1e308, 1e308]).mean, 1e308);

        // And a genuinely constant column still reports no spread at all.
        let constant = column(&[1e9; 4]);
        assert_eq!(constant.variance, Some(0.0));
        assert_eq!(constant.std_dev, Some(0.0));
        assert_eq!(constant.mean, 1e9);
    }

    fn cells(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    /// Distinct values past what `f64` holds round alike, and tied for a mode
    /// that named a value which does not occur (#1038).
    #[test]
    fn wide_mode_counts_exact_values() {
        let distinct = compute_numeric_stats(&cells(&[
            "9007199254740993",
            "9007199254740995",
            "9007199254740997",
        ]));
        assert_eq!(distinct.mode, None);

        let (decimals, _) = compute_decimal_stats_with_parsed_count(&cells(&[
            "99999999999999999999.99",
            "99999999999999999999.98",
            "0.01",
        ]));
        assert_eq!(decimals.mode, None);

        // Exactly repeated, the repeat is the mode, as its nearest `f64`.
        let repeated = compute_numeric_stats(&cells(&[
            "9007199254740993",
            "9007199254740993",
            "9007199254740995",
        ]));
        assert_eq!(repeated.mode, Some(9007199254740993_i64 as f64));
    }

    /// Values near 1.76e18 sit 256 apart as `f64`, so the quartiles of a
    /// spread of a few units coincided and the IQR read 0 (#1038). 23/4 from
    /// the exact values.
    #[test]
    fn wide_iqr_is_taken_from_exact_values() {
        let epoch = compute_numeric_stats(&cells(&[
            "1759700000123456789",
            "1759700000123456791",
            "1759700000123456795",
            "1759700000123456800",
        ]));
        assert_eq!(epoch.quartiles.and_then(|q| q.iqr), Some(5.75));
    }

    /// Near 1.76e18 `f64` values sit 256 apart, and fences taken from rounded
    /// quartiles snap to the same grid as the values. Exactly, the first value
    /// is 404 below the next and about 6 below the lower fence, an outlier;
    /// rounded, it fell inside the fence, from the rounded quartiles and from
    /// the exact IQR beside them alike (#1038).
    #[test]
    fn wide_outliers_are_counted_against_exact_fences() {
        let stats = compute_numeric_stats(&cells(&[
            "1759700000123456512",
            "1759700000123456916",
            "1759700000123456940",
            "1759700000123456945",
            "1759700000123457061",
            "1759700000123457175",
            "1759700000123457320",
            "1759700000123457409",
        ]));
        assert_eq!(stats.outlier_count, Some(1));
    }

    /// One large exact value beside small ones: measured from it, the small
    /// values all rounded to one deviation, and the IQR of a spread the `f64`
    /// values keep read 0. The small values are compared with each other, so
    /// the IQR and the outliers are those of the rounded values, which are
    /// exact here (review of #1180).
    #[test]
    fn wide_order_statistics_keep_a_small_spread_beside_a_large_value() {
        let trailing = compute_numeric_stats(&cells(&[
            "1",
            "2",
            "3",
            "4",
            "5",
            "6",
            "7",
            "8",
            "9",
            "10",
            "100",
            "1759700000123456789",
        ]));
        assert_eq!(trailing.quartiles.and_then(|q| q.iqr), Some(5.5));
        assert_eq!(trailing.outlier_count, Some(2));

        let leading = compute_numeric_stats(&cells(&[
            "1759700000123456789",
            "1",
            "2",
            "3",
            "4",
            "5",
            "6",
            "100",
        ]));
        assert_eq!(leading.quartiles.and_then(|q| q.iqr), Some(26.75));
        assert_eq!(leading.outlier_count, Some(2));
    }

    /// Cents on 1.2e35 share one `f64`, and the part of each beyond it is
    /// itself an `f64` of about 1e19, which cannot tell them apart: the sample
    /// sorted out of order, and the quartile anchors gave an IQR of -0.0025
    /// with every value an outlier. Exactly, the IQR is 0.025 and only `.09`
    /// is outside the fences.
    #[test]
    fn wide_order_statistics_sort_decimals_a_cent_apart() {
        let values: Vec<String> = ["01", "05", "02", "00", "09", "03", "01", "02"]
            .iter()
            .map(|cents| format!("123456789012345678901234567890123456.{cents}"))
            .collect();
        let stats = compute_numeric_stats(&values);
        let iqr = stats.quartiles.and_then(|q| q.iqr).expect("an IQR");
        assert!((iqr - 0.025).abs() < 1e-12, "iqr {iqr}");
        assert_eq!(stats.outlier_count, Some(1));
    }

    /// Values past `i128` with one nearest `f64`, two held exactly and one read
    /// as the float it spells: the comparator must stay a total order, or the
    /// sort of a shuffled sample can panic (#1185 review).
    #[test]
    fn exact_and_float_values_sharing_an_f64_sort_consistently() {
        let spellings = [
            "170141183460469231731687303715884105727",
            "170141183460469231731687303715884105726",
            "170141183460469230000000000000000000000",
        ];
        let parsed: Vec<ParsedNumber> = spellings
            .iter()
            .map(|text| ParsedNumber::parse(text).unwrap())
            .collect();
        for a in &parsed {
            for b in &parsed {
                for c in &parsed {
                    if a.value_cmp(*b).is_le() && b.value_cmp(*c).is_le() {
                        assert!(a.value_cmp(*c).is_le(), "{a:?} {b:?} {c:?}");
                    }
                }
            }
        }
        // A shuffled sample long enough for the sort to check its comparator.
        let cells: Vec<String> = (0..97)
            .map(|i| spellings[(i * 7 + i / 5) % 3].to_string())
            .collect();
        let stats = compute_numeric_stats(&cells);
        assert!(stats.quartiles.is_some());
    }

    /// Near the top of `i128` the interpolated quartiles still fit, and a
    /// value that does not drops only itself, not the extremes beside it
    /// (#1186 review).
    #[test]
    fn exact_quartiles_interpolate_near_the_top_of_i128() {
        let ten_37 = "10000000000000000000000000000000000000";
        let (same, _) = compute_decimal_stats_with_parsed_count(&cells(&[ten_37, ten_37]));
        let same = same.exact.expect("exact");
        assert_eq!(same.median.as_deref(), Some(ten_37));

        let (apart, _) = compute_decimal_stats_with_parsed_count(&cells(&[
            ten_37,
            "10000000000000000000000000000000000002",
        ]));
        assert_eq!(
            apart.exact.and_then(|e| e.median).as_deref(),
            Some("10000000000000000000000000000000000001")
        );

        let top = "99999999999999999999999999999999999999";
        let below = "99999999999999999999999999999999999998";
        let (halves, _) = compute_decimal_stats_with_parsed_count(&cells(&[below, top]));
        assert_eq!(
            halves.exact.and_then(|e| e.median).as_deref(),
            Some("99999999999999999999999999999999999998.5")
        );

        // Negative values take the complementary quarter.
        let negative = compute_integer_stats(&cells(&["-3", "-2", "-2", "-1", "5"]));
        assert_eq!(negative.q1.as_deref(), Some("-2"));
        let quarters = compute_integer_stats(&cells(&["-3", "-2", "0", "1"]));
        assert_eq!(quarters.q1.as_deref(), Some("-2.25"));
        assert_eq!(quarters.median.as_deref(), Some("-1"));
        assert_eq!(quarters.q3.as_deref(), Some("0.25"));
    }

    fn compute_integer_stats(values: &[String]) -> ExactNumericStats {
        compute_integer_stats_with_parsed_count(values)
            .0
            .exact
            .expect("exact")
    }

    /// One value read as a float, as an integer past 2^53 or as a decimal is
    /// one value however it is written, so its spellings count together for
    /// the mode: 1e20 written in full reads as a float, and with a zero
    /// fraction as a decimal; trailing zeros of a fraction do not matter.
    #[test]
    fn exact_mode_counts_one_value_however_it_is_written() {
        let integers = compute_numeric_stats(&cells(&[
            "100000000000000000000",
            "100000000000000000000.0",
            "9007199254740993",
        ]));
        assert_eq!(integers.mode, Some(1e20));

        let (fractions, _) = compute_decimal_stats_with_parsed_count(&cells(&[
            "99999999999999999999.99",
            "99999999999999999999.990",
            "0.01",
        ]));
        assert_eq!(fractions.mode, Some(99999999999999999999.99_f64));
    }

    /// The batch path has no exact aggregates to fall back on, so a spread
    /// that overflows `f64` must be absent here, not a number (#784).
    #[test]
    fn batch_stats_report_an_overflowing_spread_as_absent() {
        let cells: Vec<String> = [1e308, -1e308, 5.0, 0.5, 5.0, 7.0]
            .iter()
            .map(|value| value.to_string())
            .collect();
        let stats = compute_numeric_stats(&cells);
        assert_eq!(stats.variance, None);
        assert_eq!(stats.std_dev, None);
        assert_eq!(stats.coefficient_of_variation, None);
        assert_eq!(stats.skewness, None);
        assert_eq!(stats.kurtosis, None);
        assert!(stats.mean.is_finite());
    }

    /// `q3 - q1` can overflow while both quartiles are representable (#802).
    #[test]
    fn quartiles_report_an_overflowing_iqr_as_absent() {
        let q = calculate_quartiles(&[-1e308, -1e308, 1e308, 1e308]).unwrap();
        assert_eq!((q.q1, q.q2, q.q3, q.iqr), (-1e308, 0.0, 1e308, None));
        assert_eq!(calculate_quartiles(&[2.0; 4]).unwrap().iqr, Some(0.0));

        // The extremes lie outside [q1, q3], but not outside fences that are
        // themselves beyond the `f64` range: no value is an outlier.
        let cells: Vec<String> = [-1.7e308, -1e308, -1e308, 1e308, 1e308, 1.7e308]
            .iter()
            .map(|value| value.to_string())
            .collect();
        let stats = compute_numeric_stats(&cells);
        let quartiles = stats.quartiles.unwrap();
        assert_eq!((quartiles.q1, quartiles.q3), (-1e308, 1e308));
        assert_eq!(quartiles.iqr, None);
        assert_eq!(stats.outlier_count, Some(0));
    }

    #[test]
    fn shape_helpers_reject_a_non_finite_spread() {
        let data = [1.0, 2.0, 3.0, 4.0];
        // An infinite std_dev would standardize every value to 0.0.
        assert_eq!(calculate_skewness(&data, 2.5, f64::INFINITY), None);
        assert_eq!(calculate_kurtosis(&data, 2.5, f64::INFINITY), None);
        assert_eq!(calculate_coefficient_of_variation(f64::NAN, 2.5), None);
        // An infinite mean would divide any spread down to 0.0.
        assert_eq!(calculate_coefficient_of_variation(1.0, f64::INFINITY), None);
        // Finite arguments whose result overflows.
        assert_eq!(calculate_skewness(&[1e200, -1e200, 0.0], 0.0, 1e-10), None);
        assert_eq!(
            calculate_kurtosis(&[1e200, -1e200, 0.0, 0.0], 0.0, 1e-10),
            None
        );
        assert_eq!(calculate_coefficient_of_variation(1e307, 0.01), None);
    }

    #[test]
    fn test_calculate_numeric_stats_basic() {
        let data = vec!["10".to_string(), "20".to_string(), "30".to_string()];
        let stats = calculate_numeric_stats(&data);

        match stats {
            ColumnStats::Numeric(n) => {
                assert_eq!(n.min, 10.0);
                assert_eq!(n.max, 30.0);
                assert_eq!(n.mean, 20.0);
                assert!(n.std_dev.unwrap() > 0.0);
                assert_eq!(n.median, Some(20.0));
            }
            _ => panic!("Expected Numeric stats"),
        }
    }

    #[test]
    fn test_calculate_numeric_stats_empty() {
        let data: Vec<String> = vec![];
        let stats = calculate_numeric_stats(&data);

        match stats {
            ColumnStats::Numeric(n) => {
                assert_eq!(n.min, 0.0);
                assert_eq!(n.max, 0.0);
                assert_eq!(n.mean, 0.0);
                assert_eq!(n.median, None);
            }
            _ => panic!("Expected Numeric stats"),
        }
    }

    #[test]
    fn test_numeric_stats_filters_nan() {
        let data = vec!["1.0".to_string(), "NaN".to_string(), "3.0".to_string()];
        let stats = calculate_numeric_stats(&data);

        match stats {
            ColumnStats::Numeric(n) => {
                assert_eq!(n.min, 1.0);
                assert_eq!(n.max, 3.0);
                assert_eq!(n.mean, 2.0);
            }
            _ => panic!("Expected Numeric stats"),
        }
    }

    #[test]
    fn test_numeric_stats_filters_infinity() {
        let data = vec![
            "1.0".to_string(),
            "inf".to_string(),
            "3.0".to_string(),
            "-inf".to_string(),
        ];
        let stats = calculate_numeric_stats(&data);

        match stats {
            ColumnStats::Numeric(n) => {
                assert_eq!(n.min, 1.0);
                assert_eq!(n.max, 3.0);
                assert_eq!(n.mean, 2.0);
            }
            _ => panic!("Expected Numeric stats"),
        }
    }

    #[test]
    fn test_numeric_stats_all_nan() {
        let data = vec!["NaN".to_string(), "inf".to_string(), "-inf".to_string()];
        let stats = calculate_numeric_stats(&data);

        match stats {
            ColumnStats::Numeric(n) => {
                assert_eq!(n.min, 0.0);
                assert_eq!(n.max, 0.0);
                assert_eq!(n.mean, 0.0);
                assert_eq!(n.median, None);
            }
            _ => panic!("Expected Numeric stats"),
        }
    }

    /// The streaming routes fold values one by one; this one must add them in
    /// the same order, or a variance at a rounding tie lands on the other
    /// side of it (#1594). Fifteen 0.52 and fifty 0.0 are exactly 39/800.
    #[test]
    fn variance_is_the_scalar_fold_in_source_order() {
        for zeros in [48usize, 49, 50, 9_986] {
            let mut values = vec!["0.52"; 15];
            values.extend(vec!["0.0"; zeros]);
            let (stats, _) = compute_numeric_stats_from_strs(&values);
            let folded: crate::stats::NumericAccumulator = values
                .iter()
                .map(|value| value.parse::<f64>().expect("a float"))
                .collect();
            assert_eq!(
                stats.variance.map(f64::to_bits),
                Some(folded.sample_variance().to_bits()),
                "{} values",
                values.len()
            );
        }
    }
}
