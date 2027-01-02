//! The analysis selection every parser and engine must honour.
//!
//! Metric packs, quality dimensions, locale, and semantic hints are all
//! *requests about what to compute*, and the report they produce has to be the
//! same on every input path. Passing them as loose parameters made that easy to
//! get wrong: a parser that took dimensions and hints but not packs or locale
//! compiled fine and silently computed work the caller had deselected.
//! [`AnalysisOptions`] bundles them so a path either carries the whole selection
//! or does not compile.

use std::collections::{BTreeMap, HashSet};

use chrono::NaiveDate;

use crate::errors::DataProfilerError;
use crate::locale::Locale;
use crate::null_tokens::NullValues;
use crate::quality::{MetricPack, QualityDimension};
use crate::semantic::SemanticHints;

/// Default maximum distinct non-null values retained per column requested in
/// `value_counts` (#1067).
pub const DEFAULT_VALUE_COUNTS_LIMIT: usize = 64;

/// Maximum distinct non-null values a caller may request per column in
/// `value_counts` (#1067).
pub const MAX_VALUE_COUNTS_LIMIT: usize = 1_024;

/// Default maximum distinct groups retained when profiling with `group_by` (#1154).
pub const DEFAULT_GROUP_LIMIT: usize = 64;

/// Maximum distinct groups a caller may request with `group_limit` (#1154).
pub const MAX_GROUP_LIMIT: usize = 1_024;

/// Default exact distinct-value limit per column inside a grouped profile (#1154).
///
/// Overridden by `unique_count_exact_limits` when the caller sets one for a column.
pub const GROUP_EXACT_DISTINCT_LIMIT: usize = 10_000;

/// What to analyze, and how, for a single profiling run.
///
/// Construct with [`AnalysisOptions::default`] (analyze everything) and narrow
/// with the builder methods.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AnalysisOptions {
    columns: Option<Vec<String>>,
    metric_packs: Option<Vec<MetricPack>>,
    quality_dimensions: Option<Vec<QualityDimension>>,
    locale: Option<Locale>,
    semantic_hints: SemanticHints,
    reference_date: Option<NaiveDate>,
    duplicate_rows_exact_limit: Option<usize>,
    unique_count_exact_limits: BTreeMap<String, usize>,
    optional_unique_count_exact_limits: BTreeMap<String, usize>,
    unique_keys: Vec<Vec<String>>,
    unique_keys_exact_limit: Option<usize>,
    value_counts: BTreeMap<String, usize>,
    value_bounds: BTreeMap<String, crate::ValueBounds>,
    group_value_bounds: BTreeMap<String, crate::ValueBounds>,
    group_by: Option<String>,
    group_limit: Option<usize>,
    row_ignore_columns: Vec<String>,
    null_values: NullValues,
    threads: Option<usize>,
}

/// Threads a scan uses at most when the caller sets no limit. More rarely
/// help: decoding stays on one thread, and a scan lasts as long as its slowest
/// column.
const DEFAULT_MAX_THREADS: usize = 8;

impl AnalysisOptions {
    /// Limit the threads one scan of columnar input uses (#1672).
    ///
    /// `None` (the default) uses the processors available to the process, up
    /// to eight. 1 keeps the scan on the calling thread. The report is the
    /// same whatever the count, so it does not record it. JSON input and
    /// in-memory Python rows are read on one thread.
    pub fn with_threads(mut self, threads: Option<usize>) -> Self {
        self.threads = threads;
        self
    }

    /// The threads one scan may use, at least 1.
    #[doc(hidden)]
    pub fn worker_threads(&self) -> usize {
        self.threads.map_or_else(
            || {
                std::thread::available_parallelism()
                    .map_or(1, |count| count.get().min(DEFAULT_MAX_THREADS))
            },
            |threads| threads.max(1),
        )
    }

    /// Select top-level columns to profile. `None` (the default) means every column.
    ///
    /// Selection is by name and reports remain in source-schema order. An empty
    /// vector requests a schema with no profiled columns.
    pub fn with_columns(mut self, columns: Option<Vec<String>>) -> Self {
        self.columns = columns;
        self
    }

    /// Select the metric packs to compute. `None` (the default) means all.
    pub fn with_metric_packs(mut self, packs: Option<Vec<MetricPack>>) -> Self {
        self.metric_packs = packs;
        self
    }

    /// Select the quality dimensions to assess. `None` (the default) means all.
    pub fn with_quality_dimensions(mut self, dimensions: Option<Vec<QualityDimension>>) -> Self {
        self.quality_dimensions = dimensions;
        self
    }

    /// Set the locale used to rank detected patterns.
    ///
    /// Parse a user-supplied tag with [`Locale::parse_optional`] first, so an
    /// unrecognised tag is rejected where it is written rather than silently
    /// suppressing every locale-specific pattern.
    pub fn with_locale(mut self, locale: Option<Locale>) -> Self {
        self.locale = locale;
        self
    }

    /// Set the user's semantic hints.
    pub fn with_semantic_hints(mut self, hints: SemanticHints) -> Self {
        self.semantic_hints = hints;
        self
    }

    /// Fix the date timeliness measures against. `None` (the default) reads
    /// today's UTC date when the run starts, so an unchanged file's timeliness
    /// moves as the calendar does; a fixed date makes it reproducible (#903).
    /// The report records which one the score used.
    pub fn with_reference_date(mut self, reference_date: Option<NaiveDate>) -> Self {
        self.reference_date = reference_date;
        self
    }

    /// Count duplicate rows exactly up to `limit` distinct rows (#1292).
    ///
    /// `None` (the default) keeps the built-in limit of one million distinct
    /// rows, past which the count is an estimate and the memory budget may
    /// end the exact count earlier. A limit set here is a row count, so the
    /// verdict does not depend on the machine: the row tracker keeps its exact
    /// set up to the limit whatever `memory_limit_mb` says, at 10 to 20 bytes
    /// per distinct row, and that set is not counted against the budget.
    pub fn with_duplicate_rows_exact_limit(mut self, limit: Option<usize>) -> Self {
        self.duplicate_rows_exact_limit = limit;
        self
    }

    /// Keep exact distinct counts for the named columns up to their limits.
    ///
    /// Each count uses XXH3-128 fingerprints. Its set stays outside the
    /// memory budget and the count becomes approximate if it exceeds its limit.
    pub fn with_unique_count_exact_limits(mut self, limits: BTreeMap<String, usize>) -> Self {
        self.unique_count_exact_limits = limits;
        self
    }

    /// Exact distinct limits applied to the whole table only when a column is
    /// profiled, without overriding explicit limits or failing when absent.
    #[doc(hidden)]
    pub fn with_optional_unique_count_exact_limits(
        mut self,
        limits: BTreeMap<String, usize>,
    ) -> Self {
        self.optional_unique_count_exact_limits = limits;
        self
    }

    /// The explicitly requested exact distinct limits by column name.
    pub fn unique_count_exact_limits(&self) -> &BTreeMap<String, usize> {
        &self.unique_count_exact_limits
    }

    /// The optional exact distinct limits by column name.
    #[doc(hidden)]
    pub fn optional_unique_count_exact_limits(&self) -> &BTreeMap<String, usize> {
        &self.optional_unique_count_exact_limits
    }

    /// The exact distinct limit for this column over the whole table. An
    /// explicit limit wins over an optional one.
    pub fn unique_count_exact_limit(&self, column: &str) -> Option<usize> {
        self.unique_count_exact_limits
            .get(column)
            .or_else(|| self.optional_unique_count_exact_limits.get(column))
            .copied()
    }

    /// The exact distinct limit for this column inside each group. Optional
    /// limits do not apply there: many groups would each hold a full set.
    pub fn group_unique_count_exact_limit(&self, column: &str) -> usize {
        self.unique_count_exact_limits
            .get(column)
            .copied()
            .unwrap_or(GROUP_EXACT_DISTINCT_LIMIT)
    }

    /// Collect exact value counts for the named columns, each up to its cap
    /// (`1..=MAX_VALUE_COUNTS_LIMIT`) (#1067).
    pub fn with_value_counts(mut self, limits: BTreeMap<String, usize>) -> Self {
        self.value_counts = limits;
        self
    }

    /// The configured value-counts caps by column name.
    pub fn value_counts(&self) -> &BTreeMap<String, usize> {
        &self.value_counts
    }

    /// The configured value-counts cap for `column`, if requested.
    pub fn value_counts_limit(&self, column: &str) -> Option<usize> {
        self.value_counts.get(column).copied()
    }

    pub fn with_value_bounds(mut self, bounds: BTreeMap<String, crate::ValueBounds>) -> Self {
        self.value_bounds = bounds;
        self
    }

    pub fn value_bounds(&self) -> &BTreeMap<String, crate::ValueBounds> {
        &self.value_bounds
    }

    pub fn with_group_value_bounds(mut self, bounds: BTreeMap<String, crate::ValueBounds>) -> Self {
        self.group_value_bounds = bounds;
        self
    }

    pub fn group_value_bounds(&self) -> &BTreeMap<String, crate::ValueBounds> {
        &self.group_value_bounds
    }

    /// Whether a column can appear in an output that withholds sensitive values
    /// (`value_counts`, `value_bounds`, `group_value_bounds`, `group_by`, or
    /// `unique_keys`), so pattern tallies must run even when the `patterns`
    /// metric pack is omitted (#1711).
    pub fn needs_sensitivity_check(&self, column: &str) -> bool {
        self.value_counts.contains_key(column)
            || self.value_bounds.contains_key(column)
            || self.group_value_bounds.contains_key(column)
            || self.group_by.as_deref() == Some(column)
            || self
                .unique_keys
                .iter()
                .any(|group| group.iter().any(|name| name == column))
    }

    /// Validate the requested value bounds and value-count caps. Missing
    /// bound columns remain a gate decision, as for a check on an older report.
    pub fn validate_value_counts_limits(&self) -> Result<(), DataProfilerError> {
        for (name, &(min, max)) in self.value_bounds.iter().chain(&self.group_value_bounds) {
            if (min.is_none() && max.is_none())
                || min.zip(max).is_some_and(|(a, b)| a > b)
                || min.into_iter().chain(max).any(|v| !v.is_finite())
            {
                return Err(DataProfilerError::invalid_config(
                    &format!("invalid value_bounds for column {name:?}"),
                    "Give a finite minimum or maximum, with minimum <= maximum.",
                ));
            }
        }
        for (name, &limit) in &self.value_counts {
            if limit == 0 || limit > MAX_VALUE_COUNTS_LIMIT {
                return Err(DataProfilerError::invalid_config(
                    &format!(
                        "value_counts[{name:?}] must be between 1 and {MAX_VALUE_COUNTS_LIMIT}, got {limit}"
                    ),
                    &format!(
                        "Give each named column a cap between 1 and {MAX_VALUE_COUNTS_LIMIT}."
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Validate `value_counts` limits and column names against the discovered
    /// source schema.
    pub fn validate_value_counts(&self, available: &[String]) -> Result<(), DataProfilerError> {
        self.validate_value_counts_limits()?;
        for name in self.value_counts.keys() {
            if !available.contains(name) {
                return Err(DataProfilerError::invalid_config(
                    &format!("value_counts names column {name:?} absent from the source"),
                    "Choose column names from the source schema.",
                ));
            }
            if self
                .columns
                .as_ref()
                .is_some_and(|columns| !columns.contains(name))
            {
                return Err(DataProfilerError::invalid_config(
                    &format!("value_counts names column {name:?} excluded from profiling"),
                    "Include that column in the column projection.",
                ));
            }
        }
        Ok(())
    }

    /// Group the profile by a single column's canonical values (#1154).
    pub fn with_group_by(mut self, column: Option<String>) -> Self {
        self.group_by = column;
        self
    }

    /// Maximum distinct groups to retain when `group_by` is set (`1..=MAX_GROUP_LIMIT`).
    /// Defaults to [`DEFAULT_GROUP_LIMIT`] (64).
    pub fn with_group_limit(mut self, limit: Option<usize>) -> Self {
        self.group_limit = limit;
        self
    }

    /// The configured grouping column, if any.
    pub fn group_by(&self) -> Option<&str> {
        self.group_by.as_deref()
    }

    /// The effective maximum distinct groups (`DEFAULT_GROUP_LIMIT` when unset).
    pub fn group_limit(&self) -> usize {
        self.group_limit.unwrap_or(DEFAULT_GROUP_LIMIT)
    }

    /// The explicitly configured group limit, if any.
    pub fn explicit_group_limit(&self) -> Option<usize> {
        self.group_limit
    }

    /// Validate that `group_limit` (when set) is in `1..=1024`.
    pub fn validate_group_limit(&self) -> Result<(), DataProfilerError> {
        if let Some(limit) = self.group_limit
            && (limit == 0 || limit > MAX_GROUP_LIMIT)
        {
            return Err(DataProfilerError::invalid_config(
                &format!("group_limit must be between 1 and {MAX_GROUP_LIMIT}, got {limit}"),
                &format!("Set group_limit between 1 and {MAX_GROUP_LIMIT}."),
            ));
        }
        Ok(())
    }

    /// Validate `group_by` and `group_limit` against the discovered source schema.
    pub fn validate_group_by(&self, available: &[String]) -> Result<(), DataProfilerError> {
        self.validate_group_limit()?;
        let Some(name) = &self.group_by else {
            return Ok(());
        };
        if !available.contains(name) {
            return Err(DataProfilerError::invalid_config(
                &format!("group_by names column {name:?} absent from the source"),
                "Choose a column name from the source schema.",
            ));
        }
        if self
            .columns
            .as_ref()
            .is_some_and(|columns| !columns.contains(name))
        {
            return Err(DataProfilerError::invalid_config(
                &format!("group_by names column {name:?} excluded from profiling"),
                "Include that column in the column projection.",
            ));
        }
        Ok(())
    }

    /// Count repeats in each ordered group of key columns, including groups
    /// with one column. Every group must contain distinct column names.
    pub fn with_unique_keys(mut self, mut keys: Vec<Vec<String>>) -> Self {
        keys.sort();
        keys.dedup();
        self.unique_keys = keys;
        self
    }

    /// Set the per-key distinct limit. The default is one million.
    pub fn with_unique_keys_exact_limit(mut self, limit: Option<usize>) -> Self {
        self.unique_keys_exact_limit = limit;
        self
    }

    /// The requested groups, in lexicographic order with duplicates removed.
    pub fn unique_keys(&self) -> &[Vec<String>] {
        &self.unique_keys
    }

    /// Exclude the named columns from every whole-row measure: duplicate row
    /// counting (`duplicate_rows`, its finding, `max_duplicate_rows`, and its
    /// part of the score) and the whole-row fingerprint used by
    /// `max_unchanged_days` (#1661, #1710).
    ///
    /// Stored sorted and deduplicated. Ignored columns stay in the report and
    /// in every single-column, key, and record-completeness measure.
    pub fn with_row_ignore_columns(mut self, mut columns: Vec<String>) -> Self {
        columns.sort();
        columns.dedup();
        self.row_ignore_columns = columns;
        self
    }

    /// Columns excluded from whole-row measures, sorted and deduplicated.
    pub fn row_ignore_columns(&self) -> &[String] {
        &self.row_ignore_columns
    }

    /// Whether `column` is excluded from whole-row measures.
    pub fn is_row_ignored(&self, column: &str) -> bool {
        self.row_ignore_columns
            .binary_search_by(|name| name.as_str().cmp(column))
            .is_ok()
    }

    /// Validate `row_ignore_columns` against the discovered source schema.
    pub fn validate_row_ignore_columns(
        &self,
        available: &[String],
    ) -> Result<(), DataProfilerError> {
        if self.row_ignore_columns.is_empty() {
            return Ok(());
        }
        for name in &self.row_ignore_columns {
            if !available.contains(name) {
                return Err(DataProfilerError::invalid_config(
                    &format!("row_ignore_columns names column {name:?} absent from the source"),
                    "Choose column names from the source schema.",
                ));
            }
        }
        if available.iter().all(|name| self.is_row_ignored(name)) {
            return Err(DataProfilerError::invalid_config(
                "row_ignore_columns cannot ignore every column in the source",
                "Leave at least one column in the whole-row comparison.",
            ));
        }
        Ok(())
    }

    /// Maximum distinct keys to retain per requested group.
    pub fn unique_keys_exact_limit(&self) -> usize {
        self.unique_keys_exact_limit.unwrap_or(1_000_000)
    }

    /// Validate requested key columns after the source schema is discovered.
    pub fn validate_unique_keys(&self, available: &[String]) -> Result<(), DataProfilerError> {
        if self.unique_keys_exact_limit() == 0 {
            return Err(DataProfilerError::invalid_config(
                "unique_keys_exact_limit must be at least 1",
                "Give the key groups a positive distinct count.",
            ));
        }
        for group in &self.unique_keys {
            let mut seen = HashSet::with_capacity(group.len());
            if group.is_empty() || !group.iter().all(|name| seen.insert(name)) {
                return Err(DataProfilerError::invalid_config(
                    &format!("unique_keys group {group:?} must be nonempty with distinct columns"),
                    "List each key column once in its group.",
                ));
            }
            for name in group {
                if !available.contains(name) {
                    return Err(DataProfilerError::invalid_config(
                        &format!("unique_keys names column {name:?} absent from the source"),
                        "Choose column names from the source schema.",
                    ));
                }
                if self
                    .columns
                    .as_ref()
                    .is_some_and(|columns| !columns.contains(name))
                {
                    return Err(DataProfilerError::invalid_config(
                        &format!("unique_keys names column {name:?} excluded from profiling"),
                        "Include the key column in the projection.",
                    ));
                }
            }
        }
        Ok(())
    }

    /// The packs to compute, with an empty quality-dimension selection folded in.
    ///
    /// Resolved on read rather than in the setters so the outcome does not
    /// depend on the order the selections were made in.
    pub fn effective_metric_packs(&self) -> Option<Vec<MetricPack>> {
        MetricPack::resolve_with_dimensions(
            self.metric_packs.as_deref(),
            self.quality_dimensions.as_deref(),
        )
    }

    /// Every pack the run computes, in [`MetricPack::all`] order: the
    /// effective selection with the schema pack, which is always computed,
    /// made explicit. Two requests that compute the same packs return the
    /// same list, whatever order or repetition they were given in.
    pub fn selected_metric_packs(&self) -> Vec<MetricPack> {
        let effective = self.effective_metric_packs();
        MetricPack::all()
            .into_iter()
            .filter(|pack| {
                *pack == MetricPack::Schema
                    || effective
                        .as_deref()
                        .is_none_or(|selected| selected.contains(pack))
            })
            .collect()
    }

    /// Whether per-column statistics should be computed.
    pub fn include_statistics(&self) -> bool {
        MetricPack::include_statistics(self.effective_metric_packs().as_deref())
    }

    /// Whether pattern detection should run.
    pub fn include_patterns(&self) -> bool {
        MetricPack::include_patterns(self.effective_metric_packs().as_deref())
    }

    /// Whether quality metrics should be computed.
    ///
    /// `false` means the report carries no quality at all — absent, not an
    /// empty assessment — because nothing was analyzed.
    pub fn include_quality(&self) -> bool {
        MetricPack::include_quality(self.effective_metric_packs().as_deref())
    }

    /// The locale used to rank detected patterns.
    ///
    /// A locale only ranks patterns, so it has no effect of its own when
    /// [`include_patterns`](Self::include_patterns) is false and detection never
    /// runs.
    pub fn locale(&self) -> Option<Locale> {
        self.locale
    }

    /// The fixed timeliness reference date, or `None` to read today's.
    pub fn reference_date(&self) -> Option<NaiveDate> {
        self.reference_date
    }

    /// The duplicate-row exact limit the caller set, or `None` for the default.
    pub fn duplicate_rows_exact_limit(&self) -> Option<usize> {
        self.duplicate_rows_exact_limit
    }

    /// The requested quality dimensions, if the caller narrowed them.
    pub fn quality_dimensions(&self) -> Option<&[QualityDimension]> {
        self.quality_dimensions.as_deref()
    }

    /// Set the null vocabulary for this profiling run (#846).
    ///
    /// Defaults to [`NullValues::default`] (the frozen `common_markers`
    /// vocabulary).
    pub fn with_null_values(mut self, null_values: NullValues) -> Self {
        self.null_values = null_values;
        self
    }

    /// The configured null vocabulary for this run.
    pub fn null_values(&self) -> &NullValues {
        &self.null_values
    }

    /// Refuse a scan on zero threads.
    #[doc(hidden)]
    pub fn validate_threads(&self) -> Result<(), DataProfilerError> {
        if self.threads == Some(0) {
            return Err(DataProfilerError::invalid_config(
                "threads must be at least 1",
                "Leave it unset to use the available processors.",
            ));
        }
        Ok(())
    }

    /// Validate per-column null vocabulary overrides against the discovered
    /// source schema.
    pub fn validate_null_values(&self, available: &[String]) -> Result<(), DataProfilerError> {
        self.null_values.validate_columns(available)
    }

    /// The user's semantic hints.
    pub fn semantic_hints(&self) -> &SemanticHints {
        &self.semantic_hints
    }

    /// The requested top-level column names, or `None` when every column is selected.
    pub fn columns(&self) -> Option<&[String]> {
        self.columns.as_deref()
    }

    /// Whether the caller selected a subset of the source columns.
    pub fn has_column_projection(&self) -> bool {
        self.columns.is_some()
    }

    /// Validate exact distinct limits against the discovered source schema.
    pub fn validate_unique_count_exact_limits(
        &self,
        available: &[String],
    ) -> Result<(), DataProfilerError> {
        for (name, &limit) in &self.unique_count_exact_limits {
            if limit == 0 {
                return Err(DataProfilerError::invalid_config(
                    &format!("unique_count_exact_limits[{name:?}] must be at least 1"),
                    "Give each named column a positive distinct count.",
                ));
            }
            if !available.contains(name) {
                return Err(DataProfilerError::invalid_config(
                    &format!(
                        "unique_count_exact_limits names column {name:?} absent from the source"
                    ),
                    "Choose column names from the source schema.",
                ));
            }
            if self
                .columns
                .as_ref()
                .is_some_and(|columns| !columns.contains(name))
            {
                return Err(DataProfilerError::invalid_config(
                    &format!(
                        "unique_count_exact_limits names column {name:?} excluded from profiling"
                    ),
                    "Include that column in the column projection.",
                ));
            }
        }
        for (name, &limit) in &self.optional_unique_count_exact_limits {
            if limit == 0 {
                return Err(DataProfilerError::invalid_config(
                    &format!("unique_count_exact_limits[{name:?}] must be at least 1"),
                    "Give each named column a positive distinct count.",
                ));
            }
        }
        Ok(())
    }

    /// Resolve the selected columns against a source schema.
    ///
    /// Returned indices follow source order, not request order, so every input
    /// path preserves the same stable report ordering. Unknown and duplicate
    /// requests fail rather than producing a plausible partial profile.
    pub fn column_indices(
        &self,
        available: &[String],
    ) -> Result<Option<Vec<usize>>, DataProfilerError> {
        self.validate_threads()?;
        self.validate_null_values(available)?;
        self.validate_unique_count_exact_limits(available)?;
        self.validate_unique_keys(available)?;
        self.validate_value_counts(available)?;
        self.validate_group_by(available)?;
        self.validate_row_ignore_columns(available)?;
        let Some(requested) = &self.columns else {
            return Ok(None);
        };

        let mut seen = HashSet::with_capacity(requested.len());
        let duplicates = requested
            .iter()
            .filter(|name| !seen.insert(name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if !duplicates.is_empty() {
            return Err(DataProfilerError::invalid_config(
                &format!(
                    "column projection contains duplicate name(s): {}",
                    duplicates.join(", ")
                ),
                "List each projected column once.",
            ));
        }

        let available_set = available.iter().map(String::as_str).collect::<HashSet<_>>();
        let missing = requested
            .iter()
            .filter(|name| !available_set.contains(name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(DataProfilerError::invalid_config(
                &format!(
                    "column projection names column(s) absent from the source: {}",
                    missing.join(", ")
                ),
                "Choose column names from the source schema.",
            ));
        }

        Ok(Some(
            available
                .iter()
                .enumerate()
                .filter_map(|(index, name)| seen.contains(name.as_str()).then_some(index))
                .collect(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_analyzes_everything() {
        let options = AnalysisOptions::default();
        assert!(options.include_statistics());
        assert!(options.include_patterns());
        assert!(options.include_quality());
        assert_eq!(options.locale(), None);
        assert_eq!(options.quality_dimensions(), None);
        assert_eq!(options.columns(), None);
        assert!(!options.has_column_projection());
    }

    #[test]
    fn schema_only_deselects_every_other_pack() {
        let options = AnalysisOptions::default().with_metric_packs(Some(vec![MetricPack::Schema]));
        assert!(!options.include_statistics());
        assert!(!options.include_patterns());
        assert!(!options.include_quality());
    }

    #[test]
    fn empty_dimension_selection_removes_the_quality_pack() {
        let options = AnalysisOptions::default().with_quality_dimensions(Some(vec![]));
        assert!(!options.include_quality());
        // Deselecting quality says nothing about the other packs.
        assert!(options.include_statistics());
        assert!(options.include_patterns());
    }

    #[test]
    fn resolution_does_not_depend_on_setter_order() {
        let packs = vec![MetricPack::Schema, MetricPack::Quality];
        let dims_first = AnalysisOptions::default()
            .with_quality_dimensions(Some(vec![]))
            .with_metric_packs(Some(packs.clone()));
        let packs_first = AnalysisOptions::default()
            .with_metric_packs(Some(packs))
            .with_quality_dimensions(Some(vec![]));
        assert_eq!(
            dims_first.effective_metric_packs(),
            packs_first.effective_metric_packs()
        );
        assert!(!dims_first.include_quality());
    }

    #[test]
    fn selected_packs_list_what_runs_once_in_a_fixed_order() {
        use MetricPack::{Patterns, Quality, Schema, Statistics};
        let selected = |options: AnalysisOptions| options.selected_metric_packs();
        assert_eq!(
            selected(AnalysisOptions::default()),
            vec![Schema, Statistics, Patterns, Quality]
        );
        assert_eq!(
            selected(
                AnalysisOptions::default()
                    .with_metric_packs(Some(vec![Quality, Patterns, Quality]))
            ),
            vec![Schema, Patterns, Quality]
        );
        assert_eq!(
            selected(AnalysisOptions::default().with_metric_packs(Some(vec![]))),
            vec![Schema]
        );
        assert_eq!(
            selected(AnalysisOptions::default().with_quality_dimensions(Some(vec![]))),
            vec![Schema, Statistics, Patterns]
        );
    }

    #[test]
    fn a_locale_alone_does_not_re_enable_pattern_detection() {
        let options = AnalysisOptions::default()
            .with_locale(Some(Locale::It))
            .with_metric_packs(Some(vec![MetricPack::Schema]));
        assert_eq!(options.locale(), Some(Locale::It));
        assert!(!options.include_patterns());
    }

    #[test]
    fn column_projection_resolves_in_source_order() {
        let options = AnalysisOptions::default()
            .with_columns(Some(vec!["city".to_string(), "id".to_string()]));
        let available = vec!["id".to_string(), "name".to_string(), "city".to_string()];

        assert_eq!(
            options.column_indices(&available).unwrap(),
            Some(vec![0, 2])
        );
        assert!(options.has_column_projection());
    }

    #[test]
    fn column_projection_rejects_unknown_and_duplicate_names() {
        let available = vec!["id".to_string(), "city".to_string()];
        let unknown = AnalysisOptions::default().with_columns(Some(vec!["name".to_string()]));
        assert!(unknown.column_indices(&available).is_err());

        let duplicate =
            AnalysisOptions::default().with_columns(Some(vec!["id".to_string(), "id".to_string()]));
        assert!(duplicate.column_indices(&available).is_err());
    }
}
