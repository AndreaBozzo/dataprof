//! Confidence bounds on quality scores computed over a retained sample.
//!
//! A streaming run keeps a uniform reservoir sample of each column's
//! non-null values, and the dimensions that cannot be exact in one pass are
//! computed from it: the outlier component of accuracy and the wide-table
//! timeliness start/end pair fallback. Retained-value mode also uses it
//! for validity. Consistency, precision, accuracy range/sign
//! rules, completeness and (outside that fallback) timeliness are computed
//! over every value read, so they carry no interval in `dimension_scores`
//! while contributing their exact point scores to the overall interval.
//!
//! Every sampled share-based dimension score is `100 - 100 * sum(share)` over
//! one or more shares, each a count of failing values over a count of checked
//! values, summed over the columns the check reads. Validity fixes each
//! column's detected pattern from the sample, and the bounds cover the share
//! of *all* the source's values that fail that check. Outlier fences are the
//! exception (#1304): a scan of every value draws them from the source's
//! quartiles, so the bounds first bound those quartiles by two values of the
//! sample each, then the outlier share between the widest and the narrowest
//! fences that allows (see [`fence_span`]).
//!
//! For each sampled column the check reads, the failing and checked values
//! per sampled value are means of bounded variables over a simple random
//! sample drawn without replacement from the column's non-null values. The
//! Chernoff bound in its Kullback-Leibler form (Hoeffding 1963, Theorem 1)
//! holds for such means, and it holds for sampling without replacement too
//! (ibid., Theorem 4). Every bounded mean gets a two-sided interval at a
//! share of the error budget, so every interval in one report holds at once
//! with probability at least [`SCORE_BOUNDS_CONFIDENCE`] (a union bound). A
//! column whose sample holds every one of its values contributes its counts
//! exactly.

use super::accuracy::{AccuracyCalculator, quartiles_coincide, sorted_numbers};
use super::timeliness::TimelinessCalculator;
use super::validity::ValidityCalculator;
use crate::core::config::IsoQualityConfig;
use crate::core::errors::DataProfilerError;
use crate::quality::{QualityScores, RowDuplicateSummary, ScoreBounds, ScoreInterval};
use crate::stats::ParsedNumber;
use crate::types::{ColumnProfile, QualityDimension, QualityMetrics};
use dataprof_core::SemanticHints;
use std::collections::HashMap;

/// Probability that every interval in one [`ScoreBounds`] holds at once.
pub const SCORE_BOUNDS_CONFIDENCE: f64 = 0.999;

/// What one column contributes to one share of a dimension score.
#[derive(Debug, Clone, Copy)]
struct ColumnCounts {
    /// Failures counted in the column's sample.
    failures: usize,
    /// Values the share's denominator counted in the sample.
    checked: usize,
    /// The most failures a single value can add.
    max_failures_per_value: usize,
    /// The most values a single sampled unit adds to `checked`: one for a
    /// column's value, the number of column pairs for a row of pairs.
    max_checked_per_value: usize,
    /// Values in the column's sample.
    sampled: usize,
    /// Non-null values of the column in the whole source, which is what the
    /// sample was drawn from.
    population: usize,
    /// The fewest and the most failures the sample can hold under the check
    /// a scan of every value would make, when that check is not the one the
    /// sample fixed: outlier fences drawn from the source's quartiles rather
    /// than the sample's (#1304). `None` when the sample's check is the
    /// source's, and `failures` is both.
    failure_span: Option<(usize, usize)>,
}

impl ColumnCounts {
    /// True when the sample holds every value the column has.
    fn is_exact(&self) -> bool {
        self.sampled >= self.population
    }

    /// How many source values each sampled value stands for: one when the
    /// sample holds every value, the population over the sample otherwise.
    /// `None` for a column whose sample is empty while its source is not: it
    /// showed nothing to scale.
    fn scale(&self) -> Option<f64> {
        if self.is_exact() {
            Some(1.0)
        } else if self.sampled == 0 {
            None
        } else {
            Some(self.population as f64 / self.sampled as f64)
        }
    }

    /// The fewest and the most failures, as [`failure_span`](Self::failure_span)
    /// gives them.
    fn failure_range(&self) -> (usize, usize) {
        self.failure_span.unwrap_or((self.failures, self.failures))
    }

    /// How many means this column adds to the union bound.
    fn bounded_means(&self) -> usize {
        match (self.is_exact(), self.max_failures_per_value) {
            (true, _) => 0,
            (false, 0) => 1,
            (false, _) => 2,
        }
    }
}

/// One share of a dimension score: failures over checked values, summed over
/// the columns that took part.
type Share = Vec<ColumnCounts>;

/// The shares behind one dimension score.
struct DimensionShares {
    shares: Vec<Share>,
    /// False when a share cannot be bounded: start/end ordering compared on
    /// reservoirs of different sizes. Such a share enters the point estimate
    /// with its sample counts as they are.
    bounded: bool,
    /// Sampled columns whose outlier fences a scan of every value draws from
    /// quartiles the sample only estimates (#1304). Each one's quartiles are
    /// bounded before its outlier share is, which spends two means' worth of
    /// the error budget.
    fence_columns: Vec<FenceColumn>,
}

/// A sampled column the outlier test reads.
#[derive(Debug, Clone, Copy)]
struct FenceColumn {
    /// Index of the column's profile.
    profile: usize,
    /// Index of the column's counts in the outlier share; `None` when the
    /// sample's quartiles coincided, so the sample did not test it.
    slot: Option<usize>,
}

impl DimensionShares {
    /// Shares whose checks the sample fixes, with no fences to bound.
    fn new(shares: Vec<Share>) -> Self {
        Self {
            shares,
            bounded: true,
            fence_columns: Vec::new(),
        }
    }

    /// How many means this dimension adds to the union bound.
    fn bounded_means(&self) -> usize {
        let columns: usize = self
            .shares
            .iter()
            .flatten()
            .map(ColumnCounts::bounded_means)
            .sum();
        // Two one-sided events per quartile, two quartiles: two means.
        columns + 2 * self.fence_columns.len()
    }
}

/// What [`score_bounds`] returns: the intervals, and the point scores they
/// are intervals for.
pub(crate) struct SampledScores {
    pub(crate) bounds: ScoreBounds,
    /// Scores that replace the calculator's, present when some dimension's
    /// estimate differs from a score pooled over the sample (#1293).
    pub(crate) estimates: Option<QualityScores>,
}

/// Bound the full-source scores of an assessment whose `sampled` components
/// were computed over the retained sample in `data`, and estimate them.
///
/// `None` when nothing was sampled: every score is then exact already.
///
/// `timeliness` must be the calculator the run itself used, so the bounds
/// judge dates against the same reference day as the score.
#[allow(clippy::too_many_arguments)]
pub(crate) fn score_bounds(
    thresholds: &IsoQualityConfig,
    timeliness: &TimelinessCalculator<'_>,
    data: &HashMap<String, Vec<String>>,
    column_profiles: &[ColumnProfile],
    semantic_hints: &SemanticHints,
    temporal_columns: &[String],
    metrics: &QualityMetrics,
    sampled: &[String],
    row_duplicates: Option<RowDuplicateSummary>,
    exact_accuracy_rules: bool,
) -> Result<Option<SampledScores>, DataProfilerError> {
    if sampled.is_empty() {
        return Ok(None);
    }
    let is_sampled = |component: &str| sampled.iter().any(|label| label == component);

    // Shares for every sampled dimension first: the error budget is split
    // over all of them, so no interval can be computed before the count of
    // bounded means is known. `None` in the map is a sampled dimension this
    // module has no bound for.
    //
    // Accuracy is wanted even when the sample left it unassessed: a column
    // whose sample quartiles coincide is not tested, while a scan of every
    // value may test it, and so assess accuracy and move the overall score
    // (#1304). Only its fences are bounded then.
    let accuracy_unassessed = metrics.accuracy.is_some()
        && metrics
            .dimension_score(QualityDimension::Accuracy)
            .is_none();
    let wanted: Vec<QualityDimension> = QualityDimension::all()
        .into_iter()
        .filter(|dimension| {
            metrics.dimension_score(*dimension).is_some()
                || (*dimension == QualityDimension::Accuracy && accuracy_unassessed)
        })
        .filter(|dimension| match dimension {
            QualityDimension::Uniqueness => {
                is_sampled("key_uniqueness") || is_sampled("duplicate_rows")
            }
            other => is_sampled(&other.to_string()),
        })
        .collect();
    let mut shares = collect_shares(
        &wanted,
        thresholds,
        timeliness,
        data,
        column_profiles,
        semantic_hints,
        temporal_columns,
        metrics,
        exact_accuracy_rules,
    )?;

    let bounded_means: usize = shares
        .iter()
        .filter_map(|(dimension, shares)| Some((*dimension, shares.as_ref()?)))
        .filter(|(_, shares)| shares.bounded)
        .map(|(dimension, shares)| {
            if dimension == QualityDimension::Accuracy && accuracy_unassessed {
                // No share of an unassessed dimension is bounded; only its
                // fences are.
                2 * shares.fence_columns.len()
            } else {
                shares.bounded_means()
            }
        })
        .sum();
    let error_budget = 1.0 - SCORE_BOUNDS_CONFIDENCE;
    // Two tails per mean.
    let log_term = (2.0 * bounded_means.max(1) as f64 / error_budget).ln();
    if let Some(Some(accuracy)) = shares.get_mut(&QualityDimension::Accuracy) {
        resolve_fences(accuracy, thresholds, data, column_profiles, log_term);
    }
    // A scan of every value may assess accuracy where the sample did not.
    // That is recorded whatever its weight; with a positive one it would put
    // accuracy into the overall score, and nothing bounds that score.
    let accuracy_open = accuracy_unassessed
        && matches!(
            shares.get(&QualityDimension::Accuracy),
            Some(Some(accuracy)) if !accuracy.bounded
        );
    let accuracy_may_join =
        accuracy_open && dimension_weight(metrics, QualityDimension::Accuracy) > 0.0;

    let has_sampled_assessed = shares
        .keys()
        .any(|dimension| metrics.dimension_score(*dimension).is_some());
    if !has_sampled_assessed && !accuracy_open {
        return Ok(None);
    }

    let mut raw: HashMap<QualityDimension, Option<(f64, f64)>> = HashMap::new();
    for dimension in QualityDimension::all() {
        let Some(score) = metrics.dimension_score(dimension) else {
            continue;
        };
        let interval = match shares.get(&dimension) {
            None => Some((score, score)),
            // Uniqueness is not a share of failing values; its sampled
            // components are estimated counts, bounded with certainty from
            // what the exact sets held.
            Some(None) if dimension == QualityDimension::Uniqueness => {
                uniqueness_interval(metrics, column_profiles, row_duplicates, &is_sampled)
            }
            Some(None) => None,
            Some(Some(dimension)) if !dimension.bounded => None,
            Some(Some(dimension)) => Some(dimension_interval(&dimension.shares, log_term)),
        };
        raw.insert(dimension, interval);
    }

    let estimates: HashMap<QualityDimension, f64> = shares
        .iter()
        .filter(|(dimension, _)| metrics.dimension_score(**dimension).is_some())
        .filter_map(|(dimension, shares)| {
            let estimate = dimension_estimate(&shares.as_ref()?.shares)?;
            Some((*dimension, estimate))
        })
        .collect();
    let estimates = (!estimates.is_empty()).then(|| {
        QualityScores::from_metrics_with(metrics, |dimension| estimates.get(&dimension).copied())
    });

    let mut overall: Option<(f64, f64)> = Some((0.0, 0.0));
    let mut total_weight = 0.0;
    for dimension in metrics.assessed_dimensions() {
        let weight = dimension_weight(metrics, dimension);
        match (overall, raw.get(&dimension).copied().flatten()) {
            (Some((lower, upper)), Some((dimension_lower, dimension_upper))) => {
                overall = Some((
                    lower + weight * dimension_lower,
                    upper + weight * dimension_upper,
                ));
                total_weight += weight;
            }
            _ => overall = None,
        }
    }
    let overall_score = overall
        .filter(|_| total_weight > 0.0 && !accuracy_may_join)
        .map(|(lower, upper)| outward(lower / total_weight, (upper / total_weight).min(100.0)));

    let mut bounds = ScoreBounds::new(
        SCORE_BOUNDS_CONFIDENCE,
        overall_score,
        QualityDimension::all()
            .into_iter()
            .map(|dimension| {
                let interval = shares
                    .contains_key(&dimension)
                    .then(|| raw.get(&dimension).copied().flatten())
                    .flatten()
                    .map(|(lower, upper)| outward(lower, upper));
                (dimension.to_string(), interval)
            })
            .collect(),
    );
    if accuracy_open {
        bounds.open_dimensions = vec![QualityDimension::Accuracy.to_string()];
    }
    Ok(Some(SampledScores { bounds, estimates }))
}

/// The score `100 - 100 * sum(share)` with each share estimated over the
/// whole source, or `None` when every column that counted a value for this
/// dimension holds all its values in its sample: the calculator's own score
/// is then that number already, and keeping it keeps the routes that score
/// every value in agreement to the last digit. A sampled column that counted
/// nothing here, such as a text column beside the floats precision reads,
/// weighs nothing either way.
///
/// The calculator pools each share over the sample, so a column weighs as
/// many values as its sample kept, at most the reservoir size. The bounds
/// cover the share over the source, where a column weighs its non-null
/// values. Scaling each column's sampled counts by how many source values a
/// sampled one stands for estimates that share, and lies within the bounds:
/// per column, the scaled counts lie between the sampled counts and the
/// sampled counts plus every unseen value, and within the statistical
/// interval around the sample mean (#1293).
fn dimension_estimate(shares: &[Share]) -> Option<f64> {
    if shares
        .iter()
        .flatten()
        .filter(|column| column.checked > 0 || column.failures > 0)
        .all(ColumnCounts::is_exact)
    {
        return None;
    }
    let total: f64 = shares.iter().map(|share| share_estimate(share)).sum();
    Some((100.0 - 100.0 * total).clamp(0.0, 100.0))
}

/// The whole-source share `sum(failures) / sum(checked)`, each column's
/// sampled counts scaled to its population.
fn share_estimate(share: &[ColumnCounts]) -> f64 {
    let (failures, checked) = share
        .iter()
        .filter_map(|column| Some((column, column.scale()?)))
        .fold((0.0, 0.0), |(failures, checked), (column, scale)| {
            (
                failures + column.failures as f64 * scale,
                checked + column.checked as f64 * scale,
            )
        });
    if checked > 0.0 {
        failures / checked
    } else {
        0.0
    }
}

/// An interval for the uniqueness score that holds with certainty, or `None`
/// when a sampled component has nothing to bound it with (#819).
///
/// The score is the mean of two components, as in
/// [`QualityMetrics::uniqueness_score`], and each is bounded on its own:
///
/// - Share of non-duplicate rows. An estimated count comes from a row tracker
///   whose exact set was dropped; it held that many distinct rows then, so
///   there are at most `max_duplicate_rows` duplicates and at least none. A
///   duplicate scan over a sample (engines without a tracker) is not bounded.
/// - Key uniqueness, the key column's distinct count over its non-null
///   values. An estimated count is at least what the column's exact set
///   held, and at most those values, a share of 100.
///
/// Neither bound is probabilistic, so neither spends any of the error budget
/// the sampled shares split.
fn uniqueness_interval(
    metrics: &QualityMetrics,
    column_profiles: &[ColumnProfile],
    row_duplicates: Option<RowDuplicateSummary>,
    is_sampled: &dyn Fn(&str) -> bool,
) -> Option<(f64, f64)> {
    let uniqueness = metrics.uniqueness.as_ref().filter(|u| u.is_assessed())?;
    let mut components: Vec<(f64, f64)> = Vec::new();

    if uniqueness.rows_checked > 0 {
        let rows = uniqueness.rows_checked as f64;
        let share = |duplicates: usize| (1.0 - duplicates as f64 / rows) * 100.0;
        if !is_sampled("duplicate_rows") {
            let exact = share(uniqueness.duplicate_rows);
            components.push((exact, exact));
        } else {
            // Only a tracker's estimate has a floor; its summary carries it.
            let summary = row_duplicates.filter(|summary| {
                summary.rows_checked == uniqueness.rows_checked && summary.approximate
            })?;
            components.push((share(summary.max_duplicate_rows), 100.0));
        }
    }

    if let Some(key) = uniqueness
        .key_column
        .as_deref()
        .filter(|_| uniqueness.key_measured())
    {
        if !is_sampled("key_uniqueness") {
            let share = uniqueness.key_uniqueness?;
            components.push((share, share));
        } else {
            // The estimate counts distinct non-null values, which are also
            // the units: at least the exact set's floor, at most every one.
            let profile = column_profiles.iter().find(|profile| profile.name == key)?;
            let floor = profile.unique_count_lower_bound?;
            let values = profile.total_count.saturating_sub(profile.null_count) as f64;
            if values == 0.0 {
                return None;
            }
            components.push((floor as f64 / values * 100.0, 100.0));
        }
    }

    if components.is_empty() {
        return None;
    }
    let count = components.len() as f64;
    let lower = components.iter().map(|c| c.0).sum::<f64>() / count;
    let upper = components.iter().map(|c| c.1).sum::<f64>() / count;
    Some((lower.clamp(0.0, 100.0), upper.clamp(0.0, 100.0)))
}

fn dimension_weight(metrics: &QualityMetrics, dimension: QualityDimension) -> f64 {
    let weights = metrics.score_weights;
    match dimension {
        QualityDimension::Completeness => weights.completeness,
        QualityDimension::Consistency => weights.consistency,
        QualityDimension::Uniqueness => weights.uniqueness,
        QualityDimension::Accuracy => weights.accuracy,
        QualityDimension::Timeliness => weights.timeliness,
        QualityDimension::Validity => weights.validity,
        QualityDimension::Precision => weights.precision,
    }
}

/// Round an interval outward to the report's two decimals, so the saved
/// interval still contains what the unrounded one did. The small slack keeps
/// a value that is already on a two-decimal boundary, such as an exact
/// score, from being pushed one step out by its own representation error.
fn outward(lower: f64, upper: f64) -> ScoreInterval {
    const SLACK: f64 = 1e-9;
    ScoreInterval {
        lower: (((lower + SLACK) * 100.0).floor() / 100.0).clamp(0.0, 100.0),
        upper: (((upper - SLACK) * 100.0).ceil() / 100.0).clamp(0.0, 100.0),
    }
}

/// The score interval `100 - 100 * sum(share)` spans when each share lies
/// in its own interval.
fn dimension_interval(shares: &[Share], log_term: f64) -> (f64, f64) {
    let (lowest, highest) = shares
        .iter()
        .map(|share| share_interval(share, log_term))
        .fold((0.0, 0.0), |(low, high), (share_low, share_high)| {
            (low + share_low, high + share_high)
        });
    (
        (100.0 - 100.0 * highest).clamp(0.0, 100.0),
        (100.0 - 100.0 * lowest).clamp(0.0, 100.0),
    )
}

/// Interval for the whole-source share `sum(failures) / sum(checked)`.
///
/// Each column's totals are bounded twice: statistically, from its sample
/// means, and deterministically, since the sample is part of the source (the
/// source holds at least what the sample showed, and at most that plus the
/// unseen values each failing or checked). The tighter of the two is kept.
fn share_interval(share: &[ColumnCounts], log_term: f64) -> (f64, f64) {
    let (mut failures_low, mut failures_high) = (0.0, 0.0);
    let (mut checked_low, mut checked_high) = (0.0, 0.0);
    let mut most_per_value = 0usize;
    for column in share {
        most_per_value = most_per_value.max(column.max_failures_per_value);
        // Under the check a full scan makes, the sample holds between these
        // many failures; each bound starts from its own end.
        let (fewest, most) = column.failure_range();
        let (fewest, most) = (fewest as f64, most as f64);
        let checked = column.checked as f64;
        if column.is_exact() {
            failures_low += fewest;
            failures_high += most;
            checked_low += checked;
            checked_high += checked;
            continue;
        }
        let sampled = column.sampled as f64;
        let population = column.population as f64;
        let per_value = column.max_failures_per_value as f64;
        let checked_per_value = column.max_checked_per_value as f64;
        let unseen = population - sampled;

        // The interval's ends move up with the sample mean, so the lowest end
        // over every count in the range is the fewest's, the highest the
        // most's.
        let (failure_mean_low, failure_mean_high) = if column.max_failures_per_value == 0 {
            (0.0, 0.0)
        } else {
            let mean = |count: f64| count / (sampled * per_value);
            (
                mean_interval(mean(fewest), column.sampled, log_term).0,
                mean_interval(mean(most), column.sampled, log_term).1,
            )
        };
        let (checked_mean_low, checked_mean_high) = mean_interval(
            checked / (sampled * checked_per_value),
            column.sampled,
            log_term,
        );

        failures_low += (population * per_value * failure_mean_low).max(fewest);
        failures_high +=
            (population * per_value * failure_mean_high).min(most + unseen * per_value);
        checked_low += (population * checked_per_value * checked_mean_low).max(checked);
        checked_high += (population * checked_per_value * checked_mean_high)
            .min(checked + unseen * checked_per_value);
    }

    let low = if checked_high > 0.0 {
        failures_low / checked_high
    } else {
        0.0
    };
    let high = if checked_low > 0.0 {
        failures_high / checked_low
    } else if failures_high > 0.0 {
        // No value the share checks may exist outside the sample, yet some
        // might: nothing bounds the share below its largest possible value.
        most_per_value as f64
    } else {
        0.0
    };
    (low, high)
}

/// Two-sided interval for the population mean of a variable in `[0, 1]`
/// whose sample mean over `n` draws is `mean`: every `q` with
/// `n * KL(mean || q) <= log_term`.
fn mean_interval(mean: f64, n: usize, log_term: f64) -> (f64, f64) {
    let mean = mean.clamp(0.0, 1.0);
    let n = n as f64;
    let inside = |q: f64| n * bernoulli_kl(mean, q) <= log_term;

    // KL(mean || q) grows as q moves away from mean in either direction, so
    // each bound is a bisection on one side.
    let (mut outside, mut within) = (1.0, mean);
    for _ in 0..64 {
        let mid = (outside + within) / 2.0;
        if inside(mid) {
            within = mid;
        } else {
            outside = mid;
        }
    }
    let high = if inside(1.0) { 1.0 } else { within };

    let (mut outside, mut within) = (0.0, mean);
    for _ in 0..64 {
        let mid = (outside + within) / 2.0;
        if inside(mid) {
            within = mid;
        } else {
            outside = mid;
        }
    }
    let low = if inside(0.0) { 0.0 } else { within };
    (low, high)
}

/// Kullback-Leibler divergence between Bernoulli(`p`) and Bernoulli(`q`).
fn bernoulli_kl(p: f64, q: f64) -> f64 {
    let term = |a: f64, b: f64| {
        if a == 0.0 {
            0.0
        } else if b == 0.0 {
            f64::INFINITY
        } else {
            a * (a / b).ln()
        }
    };
    term(p, q) + term(1.0 - p, 1.0 - q)
}

/// Shares for each dimension in `wanted`, keyed by dimension. `None` is a
/// sampled dimension this module has no bound for.
///
/// Every calculator reads only the columns in the map it is given, so a map
/// holding one column yields that column's counts, with the checks the full
/// run fixed from the sample. Columns are copied one at a time and visited in
/// profile order: memory stays flat on wide tables, and the sums below are
/// formed in the same order on every engine.
#[allow(clippy::too_many_arguments)]
fn collect_shares(
    wanted: &[QualityDimension],
    thresholds: &IsoQualityConfig,
    timeliness: &TimelinessCalculator<'_>,
    data: &HashMap<String, Vec<String>>,
    column_profiles: &[ColumnProfile],
    semantic_hints: &SemanticHints,
    temporal_columns: &[String],
    quality_metrics: &QualityMetrics,
    exact_accuracy_rules: bool,
) -> Result<HashMap<QualityDimension, Option<DimensionShares>>, DataProfilerError> {
    let wants = |dimension: QualityDimension| wanted.contains(&dimension);
    let positive_columns = &semantic_hints.positive_columns;
    let accuracy = AccuracyCalculator::new(thresholds);
    let (mut outliers, mut violations) = (Vec::new(), Vec::new());
    let (mut stale, mut date_failures) = (Vec::new(), Vec::new());
    let mut invalid = Vec::new();
    let mut fence_columns = Vec::new();
    let mut sampled_ruled_column = false;

    for (index, profile) in column_profiles.iter().enumerate() {
        let Some(values) = data.get(&profile.name) else {
            continue;
        };
        let sampled = values.len();
        // Reservoirs hold non-null values only. A sample holding more than
        // that was drawn from every value, nulls included.
        let non_null = profile.total_count.saturating_sub(profile.null_count);
        let population = if sampled <= non_null {
            non_null
        } else {
            profile.total_count.max(sampled)
        };
        let counts = |failures, checked, max_failures_per_value| ColumnCounts {
            failures,
            checked,
            max_failures_per_value,
            max_checked_per_value: 1,
            sampled,
            population,
            failure_span: None,
        };
        let single = HashMap::from([(profile.name.clone(), values.clone())]);

        if wants(QualityDimension::Accuracy) {
            let (column_outliers, outlier_values_checked) =
                accuracy.count_outliers(&single, column_profiles)?;
            // A column with too few numbers for an outlier test in the sample,
            // or whose sample quartiles coincide, was not tested, so it adds
            // nothing to the outlier share.
            let slot = (outlier_values_checked > 0).then(|| {
                outliers.push(counts(column_outliers, outlier_values_checked, 1));
                outliers.len() - 1
            });
            // A full scan draws the fences from the source's quartiles, which
            // the sample only estimates; a sample holding every value draws
            // the same ones. A column the source may test is tracked even
            // when its sample holds too few numbers for the test: that one
            // leaves accuracy unbounded.
            if sampled < population && accuracy.may_test_source(profile, population) {
                fence_columns.push(FenceColumn {
                    profile: index,
                    slot,
                });
            }
            // Every profiling route supplies exact full-stream accuracy rule
            // tallies (#788 step 3). A direct calculator caller that omits
            // tallies while sampling a ruled column leaves accuracy unbounded
            // rather than keeping a separate sampled rule estimator.
            if !exact_accuracy_rules
                && sampled < population
                && AccuracyCalculator::is_ruled(&profile.name, positive_columns)
            {
                sampled_ruled_column = true;
            }
        }
        if wants(QualityDimension::Timeliness) && temporal_columns.contains(&profile.name) {
            let metrics = timeliness.calculate_with_declared_and_coverage(
                &single,
                temporal_columns,
                &semantic_hints.temporal_columns,
                &[],
                column_profiles,
                false,
            )?;
            if metrics.valid_dates > 0 {
                stale.push(counts(metrics.stale_dates, metrics.valid_dates, 1));
            }
            // A value is either a date, which may be in the future, or invalid.
            date_failures.push(counts(
                metrics.future_dates_count + metrics.invalid_date_values,
                metrics.date_values_checked,
                1,
            ));
        }
        if wants(QualityDimension::Validity) && ValidityCalculator::has_dominant_pattern(profile) {
            let metrics = ValidityCalculator::calculate(&single, column_profiles);
            invalid.push(counts(metrics.invalid_values, metrics.values_checked, 1));
        }
    }

    if wants(QualityDimension::Accuracy)
        && !sampled_ruled_column
        && let Some(acc) = quality_metrics.accuracy.as_ref()
        && acc.rule_values_checked > 0
    {
        violations.push(ColumnCounts {
            failures: acc.rule_violating_values,
            checked: acc.rule_values_checked,
            max_failures_per_value: 1,
            max_checked_per_value: 1,
            sampled: acc.rule_values_checked,
            population: acc.rule_values_checked,
            failure_span: None,
        });
    }

    let bounded = |shares| Some(DimensionShares::new(shares));
    let mut timeliness_shares = DimensionShares::new(vec![stale, date_failures]);
    if wants(QualityDimension::Timeliness) {
        match temporal_pairs(
            timeliness,
            data,
            column_profiles,
            temporal_columns,
            &semantic_hints.temporal_pairs,
        )? {
            Pairs::None => {}
            Pairs::Aligned(pairs) => timeliness_shares.shares.push(vec![pairs]),
            Pairs::Unaligned(pairs) => {
                timeliness_shares.shares.push(pairs);
                timeliness_shares.bounded = false;
            }
        }
    }
    let mut dimension_shares = HashMap::from([
        (
            QualityDimension::Accuracy,
            Some(DimensionShares {
                bounded: !sampled_ruled_column,
                fence_columns,
                ..DimensionShares::new(vec![outliers, violations])
            }),
        ),
        (QualityDimension::Timeliness, Some(timeliness_shares)),
        (QualityDimension::Validity, bounded(vec![invalid])),
    ]);
    Ok(wanted
        .iter()
        .map(|dimension| {
            // A sampled uniqueness component is an estimated key count or a
            // duplicate scan over an aligned sample: neither is a share of
            // failing values. `uniqueness_interval` bounds the estimated
            // counts; the sample scan stays unbounded.
            let shares = dimension_shares.remove(dimension).flatten();
            (*dimension, shares)
        })
        .collect())
}

/// How a sampled column's outlier test fares under every pair of quartiles
/// the source may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FenceSpan {
    /// Neither the sample nor the source has spread: not tested either way.
    Untested,
    /// The source is tested as the sample is, and the sample holds between
    /// these many values outside the source's fences.
    Counts(usize, usize),
    /// The source's quartiles may coincide while the sample's do not, or the
    /// other way round, so whether a full scan tests the column is open.
    Undecided,
}

/// Bound each fence column's outlier failures by the widest and the
/// narrowest fences the source's quartiles allow, or leave the dimension
/// unbounded when a full scan may test a column the sample did not, or skip
/// one the sample tested (#1304).
fn resolve_fences(
    dimension: &mut DimensionShares,
    thresholds: &IsoQualityConfig,
    data: &HashMap<String, Vec<String>>,
    column_profiles: &[ColumnProfile],
    log_term: f64,
) {
    let calculator = AccuracyCalculator::new(thresholds);
    for fence in dimension.fence_columns.clone() {
        let profile = &column_profiles[fence.profile];
        let span = data
            .get(&profile.name)
            .and_then(|values| calculator.outlier_test_values(profile, values))
            .map(|values| fence_span(&calculator, &values, log_term));
        match (span, fence.slot) {
            (Some(FenceSpan::Untested), None) => {}
            (Some(FenceSpan::Counts(fewest, most)), Some(slot)) => {
                dimension.shares[0][slot].failure_span = Some((fewest, most));
            }
            _ => dimension.bounded = false,
        }
    }
}

/// The outlier test of a scan of every value, judged from a sample of it.
///
/// The scan draws its fences, `q1 - k·IQR` and `q3 + k·IQR`, from the
/// source's quartiles. Each lies between two values of the sample, with
/// [`quantile_range`], so the lower fence is lowest and the upper highest at
/// the lowest `q1` and the highest `q3`, and the fences are narrowest at the
/// other two. The source's fences lie between those, so the sample holds no
/// fewer values outside them than outside the widest, and no more than
/// outside the narrowest.
fn fence_span(
    calculator: &AccuracyCalculator<'_>,
    values: &[ParsedNumber],
    log_term: f64,
) -> FenceSpan {
    let sorted = sorted_numbers(values);
    let sample_untested = quartiles_coincide(&sorted);
    let (q1_low, q1_high) = quantile_range(&sorted, 0.25, log_term);
    let (q3_low, q3_high) = quantile_range(&sorted, 0.75, log_term);
    let source_spread =
        matches!((q1_high, q3_low), (Some(q1), Some(q3)) if q3.minus_value(q1) > 0.0);
    let source_flat =
        matches!((q1_low, q3_high), (Some(q1), Some(q3)) if q3.minus_value(q1) == 0.0);
    match (sample_untested, source_spread, source_flat) {
        (true, _, true) => FenceSpan::Untested,
        (false, true, _) => {
            let (Some(narrow_q1), Some(narrow_q3)) = (q1_high, q3_low) else {
                return FenceSpan::Undecided;
            };
            // A quartile with no bound on one side puts the widest fence
            // past every value.
            let fewest = match (q1_low, q3_high) {
                (Some(q1), Some(q3)) => calculator.count_outside_fences(values, q1, q3).0,
                _ => 0,
            };
            let most = calculator
                .count_outside_fences(values, narrow_q1, narrow_q3)
                .1;
            FenceSpan::Counts(fewest, most)
        }
        _ => FenceSpan::Undecided,
    }
}

/// Two values of the ascending `sorted` sample between which the source's
/// `p`-quantile lies, `None` for a side the sample cannot bound.
///
/// A Type 7 quantile `Q` of the source's `N` values has at least `p - 1/N`
/// of them at or below it and at most `p + 1/N` below it. If the sample's
/// `j`-th value (from 0) lay above `Q`, at most `j` sample values would lie
/// at or below `Q`; if its `m`-th lay below `Q`, at least `m + 1` would lie
/// below it. Each is a sample share of values on one side of a fixed point,
/// the same mean of a bounded variable as the other shares here, so the
/// Chernoff bound puts each beyond the chosen value with probability at most
/// the error budget's share for one tail. `1/n` stands in for `1/N`, since
/// the sample is part of the source.
fn quantile_range(
    sorted: &[ParsedNumber],
    p: f64,
    log_term: f64,
) -> (Option<ParsedNumber>, Option<ParsedNumber>) {
    let n = sorted.len();
    if n == 0 {
        return (None, None);
    }
    let slack = 1.0 / n as f64;
    let low = sample_share_beyond(p - slack, n, log_term, Side::Below)
        .map(|share| ((share * n as f64).floor() as usize).min(n - 1))
        .map(|index| sorted[index]);
    let high = sample_share_beyond(p + slack, n, log_term, Side::Above)
        .map(|share| ((share * n as f64).ceil() as usize).saturating_sub(1))
        .filter(|&index| index < n)
        .map(|index| sorted[index]);
    (low, high)
}

#[derive(Debug, Clone, Copy)]
enum Side {
    Below,
    Above,
}

/// The sample share, below or above a source share `q`, that a sample of
/// `n` reaches with probability at most `e^-log_term`: a point just beyond
/// the set of shares `a` with `n * KL(a || q) <= log_term`. `None` when that
/// set reaches 0 or 1, or `q` itself lies outside `(0, 1)`, so no share on
/// that side is unlikely enough.
fn sample_share_beyond(q: f64, n: usize, log_term: f64, side: Side) -> Option<f64> {
    if !(q > 0.0 && q < 1.0) {
        return None;
    }
    let n = n as f64;
    let inside = |a: f64| n * bernoulli_kl(a, q) <= log_term;
    let edge = match side {
        Side::Below => 0.0,
        Side::Above => 1.0,
    };
    if inside(edge) {
        return None;
    }
    // KL(a || q) grows as `a` moves away from `q`, so the edge is outside
    // and `q` inside; keep the outside end, which is never in the set.
    let (mut outside, mut within) = (edge, q);
    for _ in 0..64 {
        let mid = (outside + within) / 2.0;
        if inside(mid) {
            within = mid;
        } else {
            outside = mid;
        }
    }
    Some(outside)
}

/// The ordering counts of every compared pair as one exact column: the share
/// as the calculator pooled it, with nothing to scale.
fn pooled_pairs(metrics: &super::timeliness::TimelinessMetrics) -> ColumnCounts {
    ColumnCounts {
        failures: metrics.temporal_violations,
        checked: metrics.temporal_pairs_checked,
        max_failures_per_value: metrics.temporal_column_pairs,
        max_checked_per_value: metrics.temporal_column_pairs,
        sampled: 0,
        population: 0,
        failure_span: None,
    }
}

/// Each compared pair's ordering counts, as a column of rows: the pair's
/// rows held over the rows it was drawn from. Pairs held at different sample
/// sizes stand for their rows at different rates, so pooling their counts
/// weighs each by its sample (#1293). Each pair is counted alone, declared
/// as itself; when those counts do not add up to the joint ones, the pooled
/// counts are kept instead.
fn per_pair_counts(
    calculator: &TimelinessCalculator<'_>,
    data: &HashMap<String, Vec<String>>,
    column_profiles: &[ColumnProfile],
    metrics: &super::timeliness::TimelinessMetrics,
) -> Result<Vec<ColumnCounts>, DataProfilerError> {
    let mut pairs = Vec::new();
    for (start, end) in &metrics.compared_pairs {
        let (Some(start_values), Some(end_values), Some(profile)) = (
            data.get(start),
            data.get(end),
            column_profiles
                .iter()
                .find(|profile| &profile.name == start),
        ) else {
            return Ok(vec![pooled_pairs(metrics)]);
        };
        let single = HashMap::from([
            (start.clone(), start_values.clone()),
            (end.clone(), end_values.clone()),
        ]);
        let names = [start.clone(), end.clone()];
        let pair = [(start.clone(), end.clone())];
        let counted = calculator.calculate(&single, &names, &pair, column_profiles)?;
        let sampled = start_values.len();
        pairs.push(ColumnCounts {
            failures: counted.temporal_violations,
            checked: counted.temporal_pairs_checked,
            max_failures_per_value: 1,
            max_checked_per_value: 1,
            sampled,
            population: profile.total_count.max(sampled),
            failure_span: None,
        });
    }
    let adds_up = pairs.iter().map(|pair| pair.failures).sum::<usize>()
        == metrics.temporal_violations
        && pairs.iter().map(|pair| pair.checked).sum::<usize>() == metrics.temporal_pairs_checked;
    Ok(if adds_up {
        pairs
    } else {
        vec![pooled_pairs(metrics)]
    })
}

enum Pairs {
    /// No start/end ordering was compared.
    None,
    /// Ordering was compared on reservoirs holding the same rows slot by
    /// slot, so the compared rows are a uniform sample of the source's rows.
    Aligned(ColumnCounts),
    /// Ordering was compared on pairs that each line up by row but hold
    /// samples of different sizes, so their counts cannot be pooled as one
    /// sample. Nothing bounds the share; the point estimate scales each
    /// pair's counts by its own rows, as it scales a column's values.
    Unaligned(Vec<ColumnCounts>),
}

/// Counts for the start/end ordering share, treating each sampled row as one
/// draw from the source's rows.
///
/// The calculator compares only pairs whose values line up by row (see
/// [`rows_line_up`](super::timeliness::rows_line_up)), so every compared pair
/// is a uniform sample of the source's rows. Their counts are pooled, which
/// needs every compared column to hold the same number of values drawn from
/// the same number of rows.
fn temporal_pairs(
    calculator: &TimelinessCalculator<'_>,
    data: &HashMap<String, Vec<String>>,
    column_profiles: &[ColumnProfile],
    temporal_columns: &[String],
    declared_pairs: &[(String, String)],
) -> Result<Pairs, DataProfilerError> {
    let metrics = calculator.calculate(data, temporal_columns, declared_pairs, column_profiles)?;
    if metrics.temporal_pairs_checked == 0 {
        return Ok(Pairs::None);
    }
    let sizes: Vec<(usize, usize)> = metrics
        .compared_pairs
        .iter()
        .flat_map(|(start, end)| [start, end])
        .filter_map(|name| {
            let profile = column_profiles
                .iter()
                .find(|profile| &profile.name == name)?;
            Some((data.get(name)?.len(), profile.total_count))
        })
        .collect();
    let Some(&(sampled, population)) = sizes.first() else {
        return Ok(Pairs::Unaligned(vec![pooled_pairs(&metrics)]));
    };
    if sizes.iter().any(|&size| size != (sampled, population)) {
        return per_pair_counts(calculator, data, column_profiles, &metrics).map(Pairs::Unaligned);
    }
    Ok(Pairs::Aligned(ColumnCounts {
        failures: metrics.temporal_violations,
        checked: metrics.temporal_pairs_checked,
        max_failures_per_value: metrics.temporal_column_pairs,
        max_checked_per_value: metrics.temporal_column_pairs,
        sampled,
        population: population.max(sampled),
        failure_span: None,
    }))
}

#[cfg(test)]
mod tests {
    use super::super::MetricsCalculator;
    use super::super::testing::string_profile;
    use super::*;
    use crate::types::{DataType, Pattern, PatternCategory};
    use rand::SeedableRng;
    use rand::rngs::SmallRng;
    use rand::seq::SliceRandom;

    fn profile(name: &str, data_type: DataType, total: usize, nulls: usize) -> ColumnProfile {
        let mut profile = string_profile(name, total, nulls);
        profile.data_type = data_type;
        profile
    }

    fn bifurcated(
        data: &HashMap<String, Vec<String>>,
        profiles: &[ColumnProfile],
    ) -> super::super::BifurcatedResult {
        MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
            .calculate_bifurcated_metrics_with_hints(
                data,
                profiles,
                None,
                &SemanticHints::default(),
                None,
            )
            .unwrap()
    }

    /// Bounds for `data`, whose columns were drawn from sources as large as
    /// the `profiles` say.
    fn bounds_for(data: &HashMap<String, Vec<String>>, profiles: &[ColumnProfile]) -> ScoreBounds {
        bifurcated(data, profiles)
            .score_bounds
            .expect("sampled dimensions carry bounds")
    }

    fn score(
        data: &HashMap<String, Vec<String>>,
        profiles: &[ColumnProfile],
        dimension: QualityDimension,
    ) -> f64 {
        bifurcated(data, profiles)
            .metrics
            .dimension_score(dimension)
            .unwrap()
    }

    fn interval(bounds: &ScoreBounds, dimension: QualityDimension) -> ScoreInterval {
        bounds.dimension_scores[&dimension.to_string()]
            .unwrap_or_else(|| panic!("{dimension} has no interval"))
    }

    fn contains(bound: ScoreInterval, value: f64) -> bool {
        bound.lower <= value && value <= bound.upper
    }

    /// Outward rounding to two decimals is the only width left.
    fn is_point(bound: ScoreInterval) -> bool {
        bound.upper - bound.lower <= 0.01 + 1e-9
    }

    fn strings<T: ToString>(values: impl IntoIterator<Item = T>) -> Vec<String> {
        values.into_iter().map(|value| value.to_string()).collect()
    }

    /// A column of whole numbers whose first `junk` values are not numbers.
    fn integers_with_junk(len: usize, junk: usize) -> Vec<String> {
        (0..len)
            .map(|index| {
                if index < junk {
                    format!("x{index}")
                } else {
                    (index % 97).to_string()
                }
            })
            .collect()
    }

    fn sample(values: &[String], size: usize, seed: u64) -> Vec<String> {
        let mut shuffled = values.to_vec();
        shuffled.shuffle(&mut SmallRng::seed_from_u64(seed));
        shuffled.truncate(size);
        shuffled
    }

    /// Every dimension the bounds cover, each with failures of its own kind.
    fn every_dimension() -> (HashMap<String, Vec<String>>, Vec<ColumnProfile>) {
        let mut amount = strings((0..300).map(|index| format!("{}.{:02}", index % 50, index % 7)));
        amount[0] = "3.5".into();
        amount[1] = "1,5".into();
        let mut age = strings((0..300).map(|index| 20 + index % 40));
        age[0] = "400".into();
        age[1] = "9000".into();
        let mut created = strings((0..300).map(|index| format!("2021-03-{:02}", 1 + index % 28)));
        created[0] = "2999-01-01".into();
        created[1] = "1901-01-01".into();
        created[2] = "2021-02-30".into();
        let mut email = strings((0..300).map(|index| format!("user{index}@example.com")));
        email[0] = "nobody".into();
        email[1] = "\u{c3}\u{a9}t@example.com".into();
        let mut code = integers_with_junk(300, 9);
        code[10] = "1.5".into();

        let data = HashMap::from([
            ("amount".to_string(), amount),
            ("age".to_string(), age),
            ("created".to_string(), created),
            ("email".to_string(), email),
            ("code".to_string(), code),
        ]);
        let mut email_profile = profile("email", DataType::String, 300, 0);
        email_profile.patterns = Some(vec![Pattern {
            name: "Email".to_string(),
            regex: String::new(),
            match_count: 298,
            match_percentage: 99.33,
            category: PatternCategory::Contact,
            confidence: 0.9,
        }]);
        let profiles = vec![
            profile("amount", DataType::Float, 300, 0),
            profile("age", DataType::Integer, 300, 0),
            profile("created", DataType::Date, 300, 0),
            email_profile,
            profile("code", DataType::Integer, 300, 0),
        ];
        (data, profiles)
    }

    fn tallies_for(
        data: &HashMap<String, Vec<String>>,
    ) -> HashMap<String, crate::analysis::inference::LexicalTally> {
        data.iter()
            .map(|(name, values)| {
                (
                    name.clone(),
                    crate::analysis::inference::LexicalTally::from_values(values),
                )
            })
            .collect()
    }

    fn bifurcated_with_tallies(
        data: &HashMap<String, Vec<String>>,
        profiles: &[ColumnProfile],
    ) -> super::super::BifurcatedResult {
        MetricsCalculator::for_retained_values(
            IsoQualityConfig::default(),
            Some(tallies_for(data)),
            None,
        )
        .calculate_bifurcated_metrics_with_hints(
            data,
            profiles,
            None,
            &SemanticHints::default(),
            None,
        )
        .unwrap()
    }

    fn emails_with_invalid(len: usize, invalid: usize) -> Vec<String> {
        (0..len)
            .map(|index| {
                if index < invalid {
                    format!("not-an-email-{index}")
                } else {
                    format!("user{index}@example.com")
                }
            })
            .collect()
    }

    fn email_profile(name: &str, total: usize, nulls: usize, sample: &[String]) -> ColumnProfile {
        let matched = sample.iter().filter(|value| value.contains('@')).count();
        let non_null = sample.len().max(1);
        let mut p = profile(name, DataType::String, total, nulls);
        p.patterns = Some(vec![Pattern {
            name: "Email".to_string(),
            regex: String::new(),
            match_count: matched,
            match_percentage: matched as f64 / non_null as f64 * 100.0,
            category: PatternCategory::Contact,
            confidence: 0.9,
        }]);
        p
    }

    #[test]
    fn a_sample_holding_every_value_bounds_each_sampled_score_to_itself_and_omits_exact_ones() {
        // With nothing unseen, a sampled dimension's interval can only be its
        // score rounded outward, while exact dimensions carry `None` in
        // `dimension_scores` and still contribute their exact scores to
        // `overall_score`.
        let (data, profiles) = every_dimension();
        let result = bifurcated_with_tallies(&data, &profiles);
        let thresholds = IsoQualityConfig::default();
        let timeliness = TimelinessCalculator::new(&thresholds, None);
        let temporal = vec!["created".to_string()];
        let sampled = vec![
            "accuracy".to_string(),
            "timeliness".to_string(),
            "validity".to_string(),
            "duplicate_rows".to_string(),
        ];
        let bounded = score_bounds(
            &thresholds,
            &timeliness,
            &data,
            &profiles,
            &SemanticHints::default(),
            &temporal,
            &result.metrics,
            &sampled,
            None,
            true,
        )
        .unwrap()
        .unwrap();
        // Nothing was left out of any sample, so the pooled scores stand.
        assert!(bounded.estimates.is_none());
        let bounds = bounded.bounds;

        for dimension in [
            QualityDimension::Accuracy,
            QualityDimension::Timeliness,
            QualityDimension::Validity,
        ] {
            let score = result
                .metrics
                .dimension_score(dimension)
                .unwrap_or_else(|| panic!("{dimension} was not assessed"));
            assert!(score < 100.0, "{dimension} sees no failure in the fixture");
            let bound = interval(&bounds, dimension);
            assert!(
                contains(bound, score) && is_point(bound),
                "{dimension}: score {score} against {bound:?}"
            );
        }
        // Exact dimensions carry no interval in `dimension_scores`.
        for exact_dim in [
            QualityDimension::Completeness,
            QualityDimension::Consistency,
            QualityDimension::Precision,
        ] {
            assert!(
                bounds.dimension_scores[&exact_dim.to_string()].is_none(),
                "{exact_dim} is exact and must not carry an interval"
            );
        }
        // The duplicate scan over a sample is not bounded, so neither is an
        // overall score that weighs it.
        assert!(bounds.dimension_scores["uniqueness"].is_none());
        assert!(bounds.overall_score.is_none());

        let mut thresholds = IsoQualityConfig::default();
        thresholds.score_weights.uniqueness = 0.0;
        let result = MetricsCalculator::for_retained_values(
            thresholds.clone(),
            Some(tallies_for(&data)),
            None,
        )
        .calculate_bifurcated_metrics_with_hints(
            &data,
            &profiles,
            None,
            &SemanticHints::default(),
            None,
        )
        .unwrap();
        let timeliness = TimelinessCalculator::new(&thresholds, None);
        let sampled = vec![
            "accuracy".to_string(),
            "timeliness".to_string(),
            "validity".to_string(),
        ];
        let overall = result.metrics.overall_score().unwrap();
        let bound = score_bounds(
            &thresholds,
            &timeliness,
            &data,
            &profiles,
            &SemanticHints::default(),
            &temporal,
            &result.metrics,
            &sampled,
            None,
            true,
        )
        .unwrap()
        .unwrap()
        .bounds
        .overall_score
        .unwrap();
        assert!(
            contains(bound, overall) && is_point(bound),
            "{overall} against {bound:?}"
        );
    }

    #[test]
    fn the_full_source_validity_score_lies_within_the_bounds_of_its_samples() {
        let source = emails_with_invalid(20_000, 600);
        let full_profiles = vec![email_profile("email", 20_000, 0, &source)];
        let full = HashMap::from([("email".to_string(), source.clone())]);
        let exact = bifurcated_with_tallies(&full, &full_profiles)
            .metrics
            .dimension_score(QualityDimension::Validity)
            .unwrap();

        for seed in 0..25 {
            let drawn = sample(&source, 2_000, seed);
            let profiles = vec![email_profile("email", 20_000, 0, &drawn)];
            let retained = HashMap::from([("email".to_string(), drawn)]);
            let bounds = bifurcated_with_tallies(&retained, &profiles)
                .score_bounds
                .expect("validity is sampled");
            let bound = interval(&bounds, QualityDimension::Validity);
            assert!(
                contains(bound, exact),
                "seed {seed}: {exact} outside {bound:?}"
            );
            assert!(bound.upper - bound.lower < 5.0, "seed {seed}: {bound:?}");
            assert!(bounds.dimension_scores["consistency"].is_none());
        }
    }

    /// 40,000 values, `zeros` of them 0 and the rest 5, in a shuffled order,
    /// `base` added to each, so a base past 2^53 takes the exact path.
    fn zeros_and_fives(zeros: usize, base: i128) -> Vec<String> {
        let mut values = strings((0..40_000).map(|index| base + if index < zeros { 0 } else { 5 }));
        values.shuffle(&mut SmallRng::seed_from_u64(7));
        values
    }

    fn accuracy_interval(bounds: &ScoreBounds) -> Option<ScoreInterval> {
        bounds.dimension_scores.get("accuracy").copied().flatten()
    }

    #[test]
    fn outlier_fences_near_a_quartile_boundary_bound_the_full_scan_or_stay_open() {
        // With more than 75% zeros the third quartile is 0, the IQR is 0 and
        // a full scan does not test the column; with fewer, it is 5 and no
        // value is an outlier. A sample of a column near that boundary lands
        // on either side, and its own fences used to bound the full scan's
        // score at 100 when it was untested, or near 75 when it was 100
        // (#1304). Half zeros is far from the boundary and stays bounded.
        let profiles = vec![profile("v", DataType::Integer, 40_000, 0)];
        let mut wrong = Vec::new();
        let cases = [(29_992, false), (30_008, false), (20_000, true)];
        for (base, (zeros, decided)) in [0, 1 << 60]
            .into_iter()
            .flat_map(|base| cases.map(|case| (base, case)))
        {
            let source = zeros_and_fives(zeros, base);
            let full = bifurcated(
                &HashMap::from([("v".to_string(), source.clone())]),
                &profiles,
            )
            .metrics
            .dimension_score(QualityDimension::Accuracy);
            for seed in 0..16 {
                let retained = HashMap::from([("v".to_string(), sample(&source, 10_000, seed))]);
                let bound = accuracy_interval(&bounds_for(&retained, &profiles));
                match (full, bound) {
                    (_, None) if !decided => {}
                    (Some(exact), Some(bound)) if contains(bound, exact) => {}
                    _ => wrong.push(format!(
                        "base {base}, {zeros} zeros, seed {seed}: {full:?} vs {bound:?}"
                    )),
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Every sample's accuracy interval for `source`, a 40,000-value
    /// integer column, that misses the full scan's score or is `max_width`
    /// wide or wider.
    fn outlier_intervals_off(source: &[String], max_width: f64) -> Vec<String> {
        let profiles = vec![profile("v", DataType::Integer, 40_000, 0)];
        let full = HashMap::from([("v".to_string(), source.to_vec())]);
        let exact = score(&full, &profiles, QualityDimension::Accuracy);
        (0..16)
            .filter_map(|seed| {
                let retained = HashMap::from([("v".to_string(), sample(source, 10_000, seed))]);
                match accuracy_interval(&bounds_for(&retained, &profiles)) {
                    Some(bound)
                        if contains(bound, exact) && bound.upper - bound.lower < max_width =>
                    {
                        None
                    }
                    bound => Some(format!("seed {seed}: {exact} vs {bound:?}")),
                }
            })
            .collect()
    }

    #[test]
    fn outliers_far_from_the_fences_keep_the_interval_as_narrow_as_before() {
        // A spread of 1,000 values with one in 40 far above it: no value lies
        // between the widest and the narrowest fences, so bounding the
        // quartiles leaves the interval as it was, under 1.5 points wide.
        let source = strings((0..40_000).map(|index| {
            if index % 40 == 0 {
                100_000 + index
            } else {
                (index * 7_919) % 1_000
            }
        }));
        let wrong = outlier_intervals_off(&source, 1.5);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn a_float_sample_bounds_the_exact_comparison_an_unseen_wide_value_brings() {
        // The upper fence of 0.7 and 1.0 is 1.45 exactly; 1.4500000000000002
        // reads past it exactly but on it through `f64`. One wide integer in
        // the source makes a full scan compare exactly and fail 7,999 values;
        // a sample without it compares through `f64` and fails none. The
        // interval must cover both (review of #1313).
        let mut source = strings(
            std::iter::repeat_n("0.7", 16_000)
                .chain(std::iter::repeat_n("1.0", 16_000))
                .chain(std::iter::repeat_n("1.4500000000000002", 7_999))
                .chain(["1152921504606846976"]),
        );
        source.shuffle(&mut SmallRng::seed_from_u64(3));
        let profiles = vec![profile("v", DataType::Float, 40_000, 0)];
        let full = HashMap::from([("v".to_string(), source.clone())]);
        let exact = score(&full, &profiles, QualityDimension::Accuracy);
        let mut wrong = Vec::new();
        for seed in 0..8 {
            let retained = sample(&source, 10_000, seed);
            if retained.iter().any(|value| value.len() > 18) {
                continue;
            }
            let retained = HashMap::from([("v".to_string(), retained)]);
            if let Some(bound) = accuracy_interval(&bounds_for(&retained, &profiles))
                && !contains(bound, exact)
            {
                wrong.push(format!("seed {seed}: {exact} outside {bound:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn an_open_accuracy_leaves_the_overall_interval_out_only_when_it_weighs_something() {
        // A sample of a 29,992-zero source whose quartiles coincide leaves
        // accuracy unassessed, while a full scan tests the column. That is
        // recorded either way; it removes the overall interval only when
        // accuracy carries weight (review of #1313).
        let source = zeros_and_fives(29_992, 0);
        let profiles = vec![profile("v", DataType::Integer, 40_000, 0)];
        let retained = (0..64)
            .map(|seed| sample(&source, 10_000, seed))
            .find(|retained| retained.iter().filter(|value| *value == "0").count() > 7_500)
            .expect("some sample has its third quartile at 0");
        let retained = HashMap::from([("v".to_string(), retained)]);
        let bounds_with = |accuracy: f64| {
            let thresholds = IsoQualityConfig {
                score_weights: dataprof_core::QualityScoreWeights {
                    accuracy,
                    ..Default::default()
                },
                ..IsoQualityConfig::default()
            };
            let result = MetricsCalculator::for_retained_values(
                thresholds,
                Some(tallies_for(&retained)),
                None,
            )
            .calculate_bifurcated_metrics_with_hints(
                &retained,
                &profiles,
                None,
                &SemanticHints::default(),
                None,
            )
            .unwrap();
            assert!(
                result
                    .metrics
                    .dimension_score(QualityDimension::Accuracy)
                    .is_none()
            );
            result.score_bounds.expect("sampled")
        };
        let weighted = bounds_with(0.15);
        let weightless = bounds_with(0.0);
        assert_eq!(weighted.open_dimensions, ["accuracy"]);
        assert_eq!(weightless.open_dimensions, ["accuracy"]);
        assert!(weighted.overall_score.is_none(), "{weighted:?}");
        assert!(weightless.overall_score.is_some(), "{weightless:?}");
    }

    #[test]
    fn a_minimum_above_the_sample_leaves_accuracy_open_where_the_source_reaches_it() {
        // With `outlier_min_samples` past the sample size the sample never
        // tests a column that a full scan of 40,000 values does. A ruled
        // `count` column keeps accuracy assessed through its sign rule, so
        // its interval used to sit near 100 while the full scan fails the
        // hundreds as outliers (review of #1313).
        let thresholds = IsoQualityConfig {
            outlier_min_samples: 10_001,
            ..IsoQualityConfig::default()
        };
        let source = strings((0..40_000).map(|index| match (index * 7_919) % 40_000 {
            rank if rank < 16_000 => 0,
            rank if rank < 32_000 => 1,
            _ => 100,
        }));
        let profiles = vec![profile("item_count", DataType::Integer, 40_000, 0)];
        let calculator = MetricsCalculator::for_retained_values(thresholds, None, None);
        let run = |data: &HashMap<String, Vec<String>>| {
            calculator
                .calculate_bifurcated_metrics_with_hints(
                    data,
                    &profiles,
                    None,
                    &SemanticHints::default(),
                    None,
                )
                .unwrap()
        };
        let exact = run(&HashMap::from([("item_count".to_string(), source.clone())]))
            .metrics
            .dimension_score(QualityDimension::Accuracy)
            .unwrap();
        let retained = HashMap::from([("item_count".to_string(), sample(&source, 10_000, 0))]);
        let bounds = run(&retained).score_bounds.expect("sampled");
        match accuracy_interval(&bounds) {
            None => {}
            Some(bound) => assert!(contains(bound, exact), "{exact} outside {bound:?}"),
        }
    }

    #[test]
    fn a_long_tail_through_the_fences_widens_the_interval_and_keeps_the_full_scan_inside() {
        // A smooth tail with 12.6% of values past the upper fence: the fence
        // moves through dense values as the quartiles move within their
        // bounds, so the interval widens, from about 3 points with the
        // sample's fences to about 7.5, and still holds the full scan's score.
        let source = strings((0..40_000u64).map(|index| {
            let u = ((index * 7_919) % 40_009) as f64 / 40_009.0;
            (u.powi(6) * 1e6).round() as u64
        }));
        let wrong = outlier_intervals_off(&source, 8.5);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn non_patterned_columns_do_not_widen_validity_bounds_or_spend_error_budget() {
        let emails = emails_with_invalid(20_000, 400);
        let email_sample = sample(&emails, 2_000, 13);
        let email_only_data = HashMap::from([("email".to_string(), email_sample.clone())]);
        let email_only_profiles = vec![email_profile("email", 20_000, 0, &email_sample)];
        let alone = interval(
            &bifurcated_with_tallies(&email_only_data, &email_only_profiles)
                .score_bounds
                .expect("validity sampled"),
            QualityDimension::Validity,
        );

        let mut with_extras_data = email_only_data;
        let mut with_extras_profiles = email_only_profiles;
        for index in 0..8 {
            let name = format!("note_{index}");
            with_extras_data.insert(
                name.clone(),
                strings((0..2_000).map(|row| format!("plain text {row}"))),
            );
            with_extras_profiles.push(profile(&name, DataType::String, 20_000, 0));
        }
        let with_extras = interval(
            &bifurcated_with_tallies(&with_extras_data, &with_extras_profiles)
                .score_bounds
                .expect("validity sampled"),
            QualityDimension::Validity,
        );
        assert_eq!(with_extras, alone);
    }

    #[test]
    fn columns_count_by_their_size_in_the_source_not_in_the_sample() {
        // `dense` fills its reservoir from 20,000 email values; `sparse` has
        // 1,000 non-null email values, all retained, half invalid. The sample
        // holds as many of each, so its pooled validity score gives the sparse
        // column's failures twenty times their weight in the source (#1293).
        let dense = emails_with_invalid(20_000, 0);
        let sparse = emails_with_invalid(1_000, 500);
        let full_profiles = vec![
            email_profile("dense", 20_000, 0, &dense),
            email_profile("sparse", 20_000, 19_000, &sparse),
        ];
        let full = HashMap::from([
            ("dense".to_string(), dense.clone()),
            ("sparse".to_string(), sparse.clone()),
        ]);
        let exact = bifurcated_with_tallies(&full, &full_profiles)
            .metrics
            .dimension_score(QualityDimension::Validity)
            .unwrap();

        let dense_sample = sample(&dense, 1_000, 7);
        let retained_profiles = vec![
            email_profile("dense", 20_000, 0, &dense_sample),
            email_profile("sparse", 20_000, 19_000, &sparse),
        ];
        let retained = HashMap::from([
            ("dense".to_string(), dense_sample),
            ("sparse".to_string(), sparse),
        ]);
        let result = bifurcated_with_tallies(&retained, &retained_profiles);
        let sampled = result
            .metrics
            .dimension_score(QualityDimension::Validity)
            .unwrap();
        let bound = interval(
            result.score_bounds.as_ref().expect("validity sampled"),
            QualityDimension::Validity,
        );

        assert!((sampled - 75.0).abs() < 1e-9, "{sampled}");
        assert!(contains(bound, exact), "{exact} outside {bound:?}");
        assert!(bound.lower > sampled, "{bound:?} should exclude {sampled}");

        // The reported score weighs each column by its size in the source
        // (#1293): 500 failures over 21,000 values, the dense sample clean.
        let reported = result
            .estimated_scores
            .expect("a column was sampled")
            .dimension_scores["validity"]
            .expect("validity assessed");
        assert!(contains(bound, reported), "{reported} outside {bound:?}");
        assert!(
            (reported - (100.0 - 100.0 * 500.0 / 21_000.0)).abs() < 1e-9,
            "{reported}"
        );
        assert!(
            (reported - exact).abs() < 0.01,
            "{reported} against {exact}"
        );

        // Serialized contributions alone reproduce the population-weighted
        // reported score without reading `column_profiles`.
        let contributions = result
            .metrics
            .dimension_contributions(QualityDimension::Validity)
            .expect("validity contributions");
        let recomputed = QualityMetrics::score_dimension_from_contributions(
            QualityDimension::Validity,
            contributions,
        )
        .expect("recomputed validity score");
        assert!(
            (recomputed - reported).abs() < 1e-9,
            "recomputed {recomputed} != reported {reported}"
        );
    }

    #[test]
    fn a_sampled_column_outside_a_dimension_leaves_its_score_as_calculated() {
        // `amount` is read in full: 97 values at two decimals, 63 at one.
        // `note` is sampled but holds no float, so precision counts nothing
        // in it. Precision must keep the calculator's own figure, as a route
        // that scores every value reports it: the estimate's arithmetic
        // differs in the last bits here, and on other counts it moves the
        // serialized value (60.63 against 60.62 for 97 and 63 values).
        let amount: Vec<String> = (0..160)
            .map(|index| {
                if index < 97 {
                    format!("{}.{:02}", index % 40, 11 + index % 80)
                } else {
                    format!("{}.{}", index % 40, 1 + index % 9)
                }
            })
            .collect();
        let note = strings((0..2_000).map(|index| format!("note {index}")));
        let data = HashMap::from([("amount".to_string(), amount), ("note".to_string(), note)]);
        let profiles = vec![
            profile("amount", DataType::Float, 20_000, 19_840),
            profile("note", DataType::String, 20_000, 0),
        ];
        let result = bifurcated(&data, &profiles);
        let calculated = result
            .metrics
            .precision_score()
            .expect("precision assessed");
        let reported = result
            .estimated_scores
            .map_or(
                Some(calculated),
                |scores| scores.dimension_scores["precision"],
            )
            .expect("precision assessed");
        assert_eq!(reported, calculated, "{reported} against {calculated}");
    }

    #[test]
    fn unaligned_ordering_pairs_each_weigh_their_own_rows() {
        // Two pairs over the same 20,000 rows, held at different sample
        // sizes, so their compared rows cannot pool as one sample and
        // timeliness has no bound. `start_date`/`end_date` keeps 2,000 rows,
        // every one inverted; `valid_from`/`valid_to` keeps 10,000, only its
        // first inverted. Pooled, the inverted pair weighs a sixth of the
        // compared rows; over the source it is half of them.
        let (inverted_starts, inverted_ends) = date_pairs(2_000, 1);
        let (clean_starts, clean_ends) = date_pairs(10_000, 20_000);
        let retained = HashMap::from([
            ("start_date".to_string(), inverted_starts),
            ("end_date".to_string(), inverted_ends),
            ("valid_from".to_string(), clean_starts),
            ("valid_to".to_string(), clean_ends),
        ]);
        let profiles = vec![
            profile("start_date", DataType::Date, 20_000, 0),
            profile("end_date", DataType::Date, 20_000, 0),
            profile("valid_from", DataType::Date, 20_000, 0),
            profile("valid_to", DataType::Date, 20_000, 0),
        ];
        let hints = SemanticHints::default().with_temporal_pairs(vec![
            ("start_date".to_string(), "end_date".to_string()),
            ("valid_from".to_string(), "valid_to".to_string()),
        ]);
        let result =
            MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                .calculate_bifurcated_metrics_with_hints(&retained, &profiles, None, &hints, None)
                .unwrap();
        let timeliness = result.metrics.timeliness.as_ref().unwrap();
        assert_eq!(timeliness.temporal_violations, 2_001);
        assert_eq!(timeliness.temporal_pairs_checked, 12_000);
        assert!(
            result.score_bounds.unwrap().dimension_scores["timeliness"].is_none(),
            "unaligned pairs are not bounded"
        );

        let estimate = result
            .estimated_scores
            .expect("a column was sampled")
            .dimension_scores["timeliness"]
            .unwrap();
        // No date is stale, future or invalid, so the ordering share is the
        // whole penalty: 2,000 x 10 + 1 x 2 inverted rows of 40,000.
        let expected = 100.0 - 100.0 * 20_002.0 / 40_000.0;
        assert!(
            (estimate - expected).abs() < 1e-9,
            "{estimate} against {expected}"
        );

        let contributions = result
            .metrics
            .dimension_contributions(QualityDimension::Timeliness)
            .expect("timeliness contributions");
        let recomputed = QualityMetrics::score_dimension_from_contributions(
            QualityDimension::Timeliness,
            contributions,
        )
        .expect("recomputed timeliness score");
        assert!(
            (recomputed - estimate).abs() < 1e-9,
            "recomputed {recomputed} != estimate {estimate}"
        );
    }

    #[test]
    fn an_exact_dimension_carries_no_interval_beside_a_sampled_one() {
        let emails = emails_with_invalid(20_000, 600);
        let drawn = sample(&emails, 2_000, 3);
        let profiles = vec![email_profile("email", 20_100, 100, &drawn)];
        let retained = HashMap::from([("email".to_string(), drawn)]);
        let result = bifurcated_with_tallies(&retained, &profiles);
        let bounds = result.score_bounds.unwrap();

        assert!(bounds.dimension_scores["completeness"].is_none());
        assert!(bounds.dimension_scores["consistency"].is_none());
        let validity = interval(&bounds, QualityDimension::Validity);
        assert!(validity.upper - validity.lower > 0.5, "{validity:?}");
        let overall = bounds.overall_score.expect("overall score is bounded");
        let reported_overall = result
            .estimated_scores
            .as_ref()
            .and_then(|scores| scores.overall_score)
            .or_else(|| result.metrics.overall_score())
            .unwrap();
        assert!(
            contains(overall, reported_overall),
            "{reported_overall} outside {overall:?}"
        );
    }

    /// `start_date`/`end_date` columns of `rows` rows, where every
    /// `inverted_every`-th row ends before it starts.
    fn date_pairs(rows: usize, inverted_every: usize) -> (Vec<String>, Vec<String>) {
        use chrono::Datelike;
        // Keep this ordering fixture fresh, so staleness cannot flatten its
        // score interval as the calendar advances.
        let year = chrono::Utc::now().year() - 1;
        (0..rows)
            .map(|row| {
                let start = format!("{year}-03-{:02}", 2 + row % 27);
                let end = if row % inverted_every == 0 {
                    format!("{year}-03-01")
                } else {
                    format!("{year}-04-{:02}", 1 + row % 28)
                };
                (start, end)
            })
            .unzip()
    }

    #[test]
    fn row_aligned_temporal_ordering_is_bounded_like_any_share() {
        let (starts, ends) = date_pairs(20_000, 40);
        let full_profiles = vec![
            profile("start_date", DataType::Date, 20_000, 0),
            profile("end_date", DataType::Date, 20_000, 0),
        ];
        let full = HashMap::from([
            ("start_date".to_string(), starts.clone()),
            ("end_date".to_string(), ends.clone()),
        ]);
        let exact = score(&full, &full_profiles, QualityDimension::Timeliness);
        assert!(exact < 100.0, "no ordering violation in the fixture");

        // Null-free columns sample the same rows, slot by slot.
        let mut rows: Vec<usize> = (0..20_000).collect();
        rows.shuffle(&mut SmallRng::seed_from_u64(11));
        rows.truncate(2_000);
        let retained = HashMap::from([
            (
                "start_date".to_string(),
                rows.iter().map(|&row| starts[row].clone()).collect(),
            ),
            (
                "end_date".to_string(),
                rows.iter().map(|&row| ends[row].clone()).collect(),
            ),
        ]);
        let bounds = bounds_for(&retained, &full_profiles);
        let bound = interval(&bounds, QualityDimension::Timeliness);
        assert!(contains(bound, exact), "{exact} outside {bound:?}");
        assert!(bound.upper - bound.lower > 0.5, "{bound:?}");

        // With every row retained the ordering share is exact too.
        let bound = interval(
            &bounds_for(&full, &full_profiles),
            QualityDimension::Timeliness,
        );
        assert!(
            contains(bound, exact) && is_point(bound),
            "{exact} against {bound:?}"
        );
    }

    #[test]
    fn a_date_column_outside_the_pair_does_not_unbound_its_ordering() {
        // Only the compared pair has to line up. A third date column with
        // nulls is in no pair, and used to leave timeliness unbounded.
        let (starts, ends) = date_pairs(2_000, 40);
        let observed: Vec<String> = starts.iter().take(1_900).cloned().collect();
        let retained = HashMap::from([
            ("start_date".to_string(), starts),
            ("end_date".to_string(), ends),
            ("observed_on".to_string(), observed),
        ]);
        let profiles = vec![
            profile("start_date", DataType::Date, 20_000, 0),
            profile("end_date", DataType::Date, 20_000, 0),
            profile("observed_on", DataType::Date, 20_000, 1_000),
        ];
        let timeliness = bifurcated(&retained, &profiles).metrics.timeliness.unwrap();
        assert_eq!(timeliness.temporal_pairs_checked, 2_000);
        assert!(timeliness.temporal_violations > 0);
        let bounds = bounds_for(&retained, &profiles);
        assert!(bounds.dimension_scores["timeliness"].is_some());
    }

    #[test]
    fn temporal_ordering_over_unaligned_reservoirs_is_not_compared() {
        // A column with nulls skips rows in its reservoir, so its slots stop
        // holding the same rows as the other column's. The pair is not
        // compared (#787), so neither the score nor its bounds read it, and
        // timeliness is bounded by its per-value shares alone.
        let (starts, ends) = date_pairs(2_000, 40);
        let retained = HashMap::from([
            ("start_date".to_string(), starts),
            ("end_date".to_string(), ends),
        ]);
        let profiles = vec![
            profile("start_date", DataType::Date, 20_000, 500),
            profile("end_date", DataType::Date, 20_000, 0),
        ];
        let result = bifurcated_with_tallies(&retained, &profiles);
        let timeliness = result.metrics.timeliness.unwrap();
        assert_eq!(timeliness.temporal_pairs_checked, 0);
        assert_eq!(timeliness.temporal_violations, 0);

        let bounds = result.score_bounds.expect("timeliness sampled");
        assert!(bounds.dimension_scores["timeliness"].is_some());
        assert!(bounds.dimension_scores["consistency"].is_none());
        assert!(bounds.overall_score.is_some());
    }

    #[test]
    fn no_sampled_dimension_means_no_bounds() {
        let (data, profiles) = every_dimension();
        let result = bifurcated(&data, &profiles);
        let thresholds = IsoQualityConfig::default();
        let bounds = score_bounds(
            &thresholds,
            &TimelinessCalculator::new(&thresholds, None),
            &data,
            &profiles,
            &SemanticHints::default(),
            &[],
            &result.metrics,
            &[],
            None,
            false,
        )
        .unwrap();
        assert!(bounds.is_none());
    }

    /// Uniqueness metrics for `rows` rows, as a run would record them.
    fn uniqueness_metrics(
        rows: usize,
        duplicates: usize,
        approximate: bool,
        key: Option<(&str, f64)>,
    ) -> QualityMetrics {
        QualityMetrics {
            uniqueness: Some(crate::quality::UniquenessMetrics {
                duplicate_rows: duplicates,
                key_uniqueness: key.map(|(_, share)| share),
                high_cardinality_warning: false,
                rows_checked: rows,
                key_column: key.map(|(name, _)| name.to_string()),
                key_values_checked: key.map(|_| rows),
                duplicate_rows_approximate: approximate,
                duplicate_rows_exact_limit: None,
                contributions: None,
            }),
            ..QualityMetrics::default()
        }
    }

    fn sampled(labels: &'static [&'static str]) -> impl Fn(&str) -> bool {
        move |component| labels.contains(&component)
    }

    /// #819: past a million distinct rows the tracker's count is estimated.
    /// Its exact set held 1,000,001 rows when dropped, so at most 199,999 of
    /// 1,200,000 rows are duplicates: a certain interval, not a sampled one.
    #[test]
    fn an_estimated_duplicate_count_is_bounded_by_the_rows_its_exact_set_held() {
        let metrics = uniqueness_metrics(1_200_000, 6_063, true, None);
        let summary = RowDuplicateSummary {
            duplicate_rows: 6_063,
            rows_checked: 1_200_000,
            approximate: true,
            exact_limit: crate::EXACT_CARDINALITY_THRESHOLD,
            max_duplicate_rows: 199_999,
        };

        let (lower, upper) =
            uniqueness_interval(&metrics, &[], Some(summary), &sampled(&["duplicate_rows"]))
                .expect("bounded");

        assert!((lower - (1.0 - 199_999.0 / 1_200_000.0) * 100.0).abs() < 1e-9);
        assert_eq!(upper, 100.0);
        let score = metrics.uniqueness_score().unwrap();
        assert!(
            lower <= score && score <= upper,
            "{score} in [{lower}, {upper}]"
        );
    }

    #[test]
    fn an_estimated_key_count_is_bounded_by_its_floor_and_its_values() {
        let metrics = uniqueness_metrics(1_200_000, 6_000, false, Some(("id", 99.42)));
        let mut id = profile("id", DataType::Integer, 1_200_000, 200_000);
        id.unique_count = Some(994_240);
        id.unique_count_is_approximate = Some(true);
        id.unique_count_lower_bound = Some(900_000);
        let summary = RowDuplicateSummary {
            duplicate_rows: 6_000,
            rows_checked: 1_200_000,
            approximate: false,
            exact_limit: crate::EXACT_CARDINALITY_THRESHOLD,
            max_duplicate_rows: 6_000,
        };

        let (lower, upper) = uniqueness_interval(
            &metrics,
            &[id],
            Some(summary),
            &sampled(&["key_uniqueness"]),
        )
        .expect("bounded");

        // Mean of the exact duplicate share and the key's [floor, every value],
        // over its 1,000,000 non-null values (#1005).
        let duplicates = (1.0 - 6_000.0 / 1_200_000.0) * 100.0;
        let key_lower = 900_000.0 / 1_000_000.0 * 100.0;
        let key_upper = 100.0;
        assert!(
            (lower - (duplicates + key_lower) / 2.0).abs() < 1e-9,
            "{lower}"
        );
        assert!(
            (upper - (duplicates + key_upper) / 2.0).abs() < 1e-9,
            "{upper}"
        );
    }

    #[test]
    fn a_key_holding_no_value_stays_out_of_the_interval() {
        // The key was identified but held no value, so the score rests on the
        // duplicate share alone; its placeholder 100 must not pull the
        // interval away from that score (#1005).
        let mut metrics = uniqueness_metrics(100, 50, false, None);
        if let Some(uniqueness) = metrics.uniqueness.as_mut() {
            uniqueness.key_column = Some("id".to_string());
            uniqueness.key_values_checked = Some(0);
        }
        assert_eq!(metrics.uniqueness_score(), Some(50.0));
        assert_eq!(
            uniqueness_interval(&metrics, &[], None, &sampled(&[])),
            Some((50.0, 50.0))
        );
    }

    #[test]
    fn an_estimate_with_nothing_to_bound_it_stays_unbounded() {
        // A key count read back from a document carries no floor.
        let metrics = uniqueness_metrics(0, 0, false, Some(("id", 90.0)));
        let mut id = profile("id", DataType::Integer, 2_000_000, 0);
        id.unique_count_is_approximate = Some(true);
        assert_eq!(
            uniqueness_interval(&metrics, &[id], None, &sampled(&["key_uniqueness"])),
            None
        );

        // A duplicate scan over a sample, with no tracker behind it.
        let metrics = uniqueness_metrics(10_000, 12, false, None);
        assert_eq!(
            uniqueness_interval(&metrics, &[], None, &sampled(&["duplicate_rows"])),
            None
        );
    }

    #[test]
    fn saved_intervals_are_rounded_outward() {
        let interval = outward(99.061, 99.069);
        assert_eq!((interval.lower, interval.upper), (99.06, 99.07));
        // A value already on a two-decimal boundary, as an exact score is,
        // stays put rather than being pushed out by representation error.
        let score = (0.1 + 0.2) * 100.0;
        assert_ne!(score, 30.0);
        let interval = outward(score, score);
        assert_eq!((interval.lower, interval.upper), (30.0, 30.0));
        let interval = outward(-0.5, 100.5);
        assert_eq!((interval.lower, interval.upper), (0.0, 100.0));
    }

    #[test]
    fn direct_callers_without_tallies_leave_consistency_precision_and_sampled_rules_unbounded() {
        let data = HashMap::from([
            (
                "discount_percent".to_string(),
                strings((0..10_000).map(|index| format!("n/a-{index}"))),
            ),
            ("reading".to_string(), strings(1..=20)),
            (
                "amount".to_string(),
                strings((0..2_000).map(|index| format!("{}.{:02}", index % 50, index % 99))),
            ),
        ]);
        let profiles = vec![
            profile("discount_percent", DataType::String, 20_000, 0),
            profile("reading", DataType::Integer, 20_000, 19_980),
            profile("amount", DataType::Float, 20_000, 0),
        ];
        let result = bifurcated(&data, &profiles);
        let bounds = result.score_bounds.expect("sampled without tallies");
        assert!(bounds.dimension_scores["consistency"].is_none());
        assert!(bounds.dimension_scores["precision"].is_none());
        assert!(bounds.dimension_scores["accuracy"].is_none());
        assert!(bounds.overall_score.is_none());
    }

    #[test]
    fn a_clean_sample_bounds_its_share_near_the_edge() {
        // For a sample of n showing no failure the bound is about
        // log_term / n, where a normal approximation would give nothing.
        let (low, high) = mean_interval(0.0, 10_000, 10.0);
        assert_eq!(low, 0.0);
        assert!((high - 0.001).abs() < 0.000_01, "{high}");
        let (low, high) = mean_interval(1.0, 10_000, 10.0);
        assert_eq!(high, 1.0);
        assert!((low - 0.999).abs() < 0.000_01, "{low}");
    }

    #[test]
    fn a_rule_word_inside_a_longer_word_does_not_widen_the_accuracy_interval() {
        // `average_price` holds `age` only inside `average`, so no range rule
        // applies and its sample bounds exactly as `price` does (#871).
        let values = strings((0..200).map(|index| 150 + index % 50));
        let interval_under = |name: &str| {
            let data = HashMap::from([(name.to_string(), values.clone())]);
            let profiles = vec![profile(name, DataType::Integer, 10_000, 0)];
            interval(&bounds_for(&data, &profiles), QualityDimension::Accuracy)
        };
        assert_eq!(
            interval_under("average_price"),
            interval_under("price"),
            "average_price"
        );
    }

    #[test]
    fn a_ruled_column_with_exact_tallies_combines_exact_rules_with_sampled_outliers() {
        let mut full_discount = strings((0..10_000).map(|index| format!("n/a-{index}")));
        full_discount.extend(strings((0..10_000).map(|_| "150")));
        let data = HashMap::from([
            (
                "discount_percent".to_string(),
                full_discount[..10_000].to_vec(),
            ),
            ("reading".to_string(), strings(1..=20)),
        ]);
        let profiles = vec![
            profile("discount_percent", DataType::String, 20_000, 0),
            profile("reading", DataType::Integer, 20_000, 19_980),
        ];
        let tallies = HashMap::from([
            (
                "discount_percent".to_string(),
                crate::analysis::inference::LexicalTally::from_values(&full_discount),
            ),
            (
                "reading".to_string(),
                crate::analysis::inference::LexicalTally::from_values(&data["reading"]),
            ),
        ]);
        let result = MetricsCalculator::for_retained_values(
            IsoQualityConfig::default(),
            Some(tallies),
            None,
        )
        .calculate_bifurcated_metrics_with_hints(
            &data,
            &profiles,
            None,
            &SemanticHints::default(),
            None,
        )
        .unwrap();
        // Every value in `reading` was retained (20 <= 10,000) and rules came
        // from full-stream tallies, so accuracy is exact (score 0.0) and has
        // no bounds at all.
        assert_eq!(
            result.metrics.dimension_score(QualityDimension::Accuracy),
            Some(0.0)
        );
        assert!(result.exact_dimensions.contains(&"accuracy".to_string()));
        assert!(!result.sampled_dimensions.contains(&"accuracy".to_string()));
        assert!(result.score_bounds.is_none());
    }
}
