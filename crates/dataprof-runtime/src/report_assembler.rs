//! Centralized report assembly for all profiling engines.
//!
//! `ReportAssembler` is the single entry point for constructing a [`ProfileReport`].
//! It replaces the scattered report construction calls across parsers, engines,
//! and database connectors, centralizing quality metric calculation and confidence
//! tracking in one place.

use std::collections::{BTreeMap, HashMap};

use dataprof_core::{
    AnalysisOptions, ColumnProfile, ColumnStats, ColumnValueCounts, DataProfilerError, DataSource,
    DataType, ExecutionMetadata, Locale, ProfileGroups, QualityDimension, SemanticHintBinding,
    SemanticHintKind, SemanticHints,
};
use dataprof_metrics::{
    BifurcatedResult, DateTimeAccumulator, LexicalTally, MetricConfidence, MetricsCalculator,
    MetricsMode, MetricsRequest, QualityAssessment, RowCompletenessSummary, RowDuplicateSummary,
    TimelinessClockMode, TimelinessTallies, TimelinessWindow, columns_without_value_checks,
    compute_value_hint_bindings, compute_value_hint_bindings_from_tallies,
};

use crate::{AnalysisSettings, ContentSeen, ProfileReport, QualityAnalysisStatus, SourceIdentity};

/// Builder for constructing a [`ProfileReport`].
pub struct ReportAssembler {
    source: DataSource,
    null_tokens: dataprof_core::NullTokenSet,
    execution: ExecutionMetadata,
    columns: Vec<ColumnProfile>,
    quality_data: Option<HashMap<String, Vec<String>>>,
    confidence: Option<MetricConfidence>,
    /// Why quality will not be computed, when it will not be. `None` means the
    /// caller asked for it.
    skip: Option<QualityAnalysisStatus>,
    requested_dimensions: Option<Vec<QualityDimension>>,
    semantic_hints: SemanticHints,
    exact_value_hint_bindings: Option<Vec<SemanticHintBinding>>,
    row_fingerprint: Option<String>,
    row_duplicates: Option<RowDuplicateSummary>,
    composite_keys: Option<Vec<crate::CompositeKeySummary>>,
    groups: Option<ProfileGroups>,
    row_completeness: Option<RowCompletenessSummary>,
    /// Exact per-column lexical/quality tallies over every scanned value
    /// (#788 step 2).
    lexical_tallies: Option<HashMap<String, LexicalTally>>,
    /// Exact full-stream timeliness tallies (per-column date accumulators and
    /// row-level start/end pair counts) over every scanned value and row
    /// (#788 step 4).
    timeliness_tallies: Option<TimelinessTallies>,
    /// What the caller profiled with, once `with_analysis_options` saw it.
    analysis_settings: Option<AnalysisSettings>,
    /// Optional distinct-count limits to record only for profiled non-nested columns.
    optional_unique_count_exact_limits: BTreeMap<String, usize>,
    /// The fixed date timeliness measures against; `None` reads today's.
    reference_date: Option<chrono::NaiveDate>,
    pattern_locale: Option<Locale>,
    /// Whether the report carries column statistics. When it does not, the
    /// date statistics an engine kept for the quality pass are dropped once
    /// quality is computed (#1305).
    include_statistics: bool,
    /// Columns whose whole-table scan matched a sensitive pattern (#1711).
    sensitive_columns: HashMap<String, String>,
    /// Identity of the profiled data (e.g. HTTP validators from a remote read).
    source_identity: Option<SourceIdentity>,
    /// Test seam for the failure branch. No input path can currently make
    /// `MetricsCalculator` return `Err`: both of its error constructions sit
    /// behind an emptiness check that has already returned by then. The branch
    /// still has to be handled, because the calculator is a public API whose
    /// signature says it can fail, so this is how the handling is exercised.
    #[cfg(test)]
    forced_quality_failure: Option<String>,
}

impl ReportAssembler {
    /// Create a new assembler with required source and execution metadata.
    pub fn new(source: DataSource, execution: ExecutionMetadata) -> Self {
        Self {
            source,
            execution,
            columns: Vec::new(),
            null_tokens: dataprof_core::NullTokenSet::CommonMarkers,
            quality_data: None,
            confidence: None,
            skip: None,
            requested_dimensions: None,
            semantic_hints: SemanticHints::default(),
            exact_value_hint_bindings: None,
            row_fingerprint: None,
            row_duplicates: None,
            composite_keys: None,
            groups: None,
            row_completeness: None,
            lexical_tallies: None,
            timeliness_tallies: None,
            analysis_settings: None,
            optional_unique_count_exact_limits: BTreeMap::new(),
            reference_date: None,
            pattern_locale: None,
            include_statistics: true,
            sensitive_columns: HashMap::new(),
            source_identity: None,
            #[cfg(test)]
            forced_quality_failure: None,
        }
    }

    /// Make the quality computation fail with `message`. See
    /// [`forced_quality_failure`](Self::forced_quality_failure).
    #[cfg(test)]
    fn force_quality_failure(mut self, message: &str) -> Self {
        self.forced_quality_failure = Some(message.to_string());
        self
    }

    /// Set the column profiles for this report.
    pub fn columns(mut self, columns: Vec<ColumnProfile>) -> Self {
        self.columns = columns;
        self
    }

    /// Provide retained data for quality checks.
    ///
    /// Supply both scan tallies for full-scan quality checks. Direct assembly
    /// without them computes the affected checks over these values and leaves
    /// the scan definition unrecorded.
    pub fn with_quality_data(mut self, data: HashMap<String, Vec<String>>) -> Self {
        self.quality_data = Some(data);
        self
    }

    /// Override the default metric confidence level.
    pub fn with_confidence(mut self, confidence: MetricConfidence) -> Self {
        self.confidence = Some(confidence);
        self
    }

    /// Explicitly skip quality metric calculation because the caller did not
    /// ask for it.
    ///
    /// Use [`skip_quality_no_data`](Self::skip_quality_no_data) when quality
    /// was wanted but no sample is available. An analyzed empty source supplies
    /// an empty sample through [`with_quality_data`](Self::with_quality_data).
    pub fn skip_quality(mut self) -> Self {
        self.skip = Some(QualityAnalysisStatus::NotRequested);
        self
    }

    /// Skip quality metric calculation because no sample is available.
    /// An analyzed empty source must instead supply an empty quality sample;
    /// that produces an assessment with no assessable dimensions (#723).
    ///
    /// A caller that already deselected quality keeps that answer, and only
    /// that one. Not asking is the more specific reason and does not stop being
    /// true when the sample is also unavailable. Every other reason is
    /// replaced: a projection withholds dimensions that *could* have been
    /// measured, which says nothing once no sample is available at all.
    pub fn skip_quality_no_data(mut self) -> Self {
        if !matches!(self.skip, Some(QualityAnalysisStatus::NotRequested)) {
            self.skip = Some(QualityAnalysisStatus::NoData);
        }
        self
    }

    /// Set the quality dimensions to compute.
    pub fn with_requested_dimensions(mut self, dims: Vec<QualityDimension>) -> Self {
        self.requested_dimensions = Some(dims);
        self
    }

    /// Set semantic hints used by quality metrics.
    pub fn with_semantic_hints(mut self, hints: SemanticHints) -> Self {
        self.semantic_hints = hints;
        self
    }

    /// Apply the caller's analysis selection: requested dimensions, semantic
    /// hints, column projection, and whether quality is computed at all.
    ///
    /// Callers still pass their quality sample with
    /// [`with_quality_data`](Self::with_quality_data); this decides whether it is
    /// used. Deselecting the quality pack leaves the report with no quality
    /// object rather than an assessment with every dimension absent — "not
    /// analyzed" and "analyzed, nothing found" are different answers.
    pub fn with_analysis_options(mut self, options: &AnalysisOptions) -> Self {
        self.skip = (!options.include_quality()).then_some(QualityAnalysisStatus::NotRequested);
        self.semantic_hints = options.semantic_hints().clone();
        self.reference_date = options.reference_date();
        self = self.record_analysis_settings(options);
        self.requested_dimensions = options.quality_dimensions().map(<[_]>::to_vec);
        if options.has_column_projection() && self.skip.is_none() {
            // Completeness and uniqueness both contain row-level measurements.
            // Those measurements have a different meaning after projecting a
            // row, and the current report schema cannot label only the row-level
            // fields as projected. Withhold the two dimensions instead of
            // publishing plausible numbers under full-row names.
            let mut dimensions = self
                .requested_dimensions
                .take()
                .unwrap_or_else(QualityDimension::all);
            dimensions.retain(|dimension| {
                !matches!(
                    dimension,
                    QualityDimension::Completeness | QualityDimension::Uniqueness
                )
            });
            if dimensions.is_empty() {
                self.skip = Some(QualityAnalysisStatus::WithheldByProjection);
            }
            self.requested_dimensions = Some(dimensions);
        }
        self
    }

    /// Record the settings `options` profile with, which every report
    /// carries whether or not quality is computed.
    ///
    /// [`with_analysis_options`](Self::with_analysis_options) does this
    /// itself, and also applies the semantic hints: a caller that skips
    /// quality still calls that one, because identifier binding does not
    /// depend on quality (#1594). This one alone leaves the hints unbound.
    pub fn record_analysis_settings(mut self, options: &AnalysisOptions) -> Self {
        self.null_tokens = options.null_values().to_null_token_set();
        self.analysis_settings = Some(AnalysisSettings::from_options(options));
        self.optional_unique_count_exact_limits =
            options.optional_unique_count_exact_limits().clone();
        self.pattern_locale = options.locale();
        self.include_statistics = options.include_statistics();
        self
    }

    /// Provide full-stream evidence for value-driven semantic hints.
    ///
    /// Streaming engines should pass their bounded-memory accumulator output;
    /// it supersedes evidence recomputed from the retained quality sample.
    pub fn with_exact_value_hint_bindings(mut self, bindings: Vec<SemanticHintBinding>) -> Self {
        self.exact_value_hint_bindings = Some(bindings);
        self
    }

    /// Provide full-stream row-duplicate counts from an engine's row
    /// tracker; they supersede the sample-based duplicate scan.
    pub fn with_row_duplicates(mut self, summary: Option<RowDuplicateSummary>) -> Self {
        self.row_duplicates = summary;
        self
    }

    /// Record repeat counts for explicitly requested key groups.
    pub fn with_composite_keys(mut self, summaries: Vec<crate::CompositeKeySummary>) -> Self {
        self.composite_keys = (!summaries.is_empty()).then_some(summaries);
        self
    }

    /// Record grouped-profile results (#1154).
    pub fn with_groups(mut self, groups: Option<ProfileGroups>) -> Self {
        self.groups = groups;
        self
    }

    /// Provide full-stream complete-record counts from an engine's row
    /// tracker. Without them `complete_records_ratio` can only be bounded
    /// from below, since per-column null totals cannot tell whether two
    /// nulls fell in the same record.
    pub fn with_row_completeness(mut self, summary: Option<RowCompletenessSummary>) -> Self {
        self.row_completeness = summary;
        self
    }

    /// Supply exact per-column lexical/quality tallies over every scanned
    /// value (#788 step 2), moving consistency and precision to exact counts.
    pub fn with_lexical_tallies(mut self, tallies: HashMap<String, LexicalTally>) -> Self {
        self.lexical_tallies = Some(tallies);
        self
    }

    /// Supply exact full-stream timeliness tallies over every scanned value
    /// and row (#788 step 4), moving timeliness to exact counts.
    pub fn with_timeliness_tallies(mut self, tallies: TimelinessTallies) -> Self {
        self.timeliness_tallies = Some(tallies);
        self
    }

    /// Record the identity of the profiled data (such as HTTP validators from
    /// a remote read).
    pub fn with_source_identity(mut self, identity: SourceIdentity) -> Self {
        self.source_identity = Some(identity);
        self
    }

    /// Provide the whole-row fingerprint an engine computed. It is recorded
    /// only when every column has a fingerprint and every column was read.
    pub fn with_row_fingerprint(mut self, fingerprint: Option<String>) -> Self {
        self.row_fingerprint = fingerprint;
        self
    }

    /// Supply whole-table column sensitivity decisions from the scan (#1711).
    ///
    /// Computed once per column over every scanned non-null value, independent
    /// of `value_counts` limits, `patterns` pack selection, or thread count.
    #[doc(hidden)]
    pub fn with_sensitive_columns(mut self, sensitive: HashMap<String, String>) -> Self {
        self.sensitive_columns = sensitive;
        self
    }

    // Decide sensitivity on the whole table, then apply that decision to every
    // output that withholds values (#1711). A group or a sample can hold too
    // few matches to detect a pattern already found across the column, and a
    // whole-table value_counts past its limit no longer carries Withheld.
    fn withhold_sensitive_values(&mut self) {
        let mut whole_table = self.sensitive_columns.clone();
        if let Some(tallies) = &self.lexical_tallies {
            for (name, tally) in tallies {
                if !whole_table.contains_key(name)
                    && let Some(reason) = tally.sensitive_pattern(self.pattern_locale)
                {
                    whole_table.insert(name.clone(), reason);
                }
            }
        }
        for column in &self.columns {
            if !whole_table.contains_key(column.name.as_str())
                && let Some(patterns) = &column.patterns
                && let Some(reason) = dataprof_metrics::sensitive_pattern_name(patterns)
            {
                whole_table.insert(column.name.clone(), reason);
            }
        }

        // Columns withheld by distinct-value share in value_counts/groups also
        // suppress raw values in composite keys and groups, while value_bounds
        // follows whole_table alone so it never depends on value_counts.
        let mut value_withheld = whole_table.clone();
        for column in &self.columns {
            if !value_withheld.contains_key(column.name.as_str())
                && let Some(ColumnValueCounts::Withheld { reason, .. }) = &column.value_counts
            {
                value_withheld.insert(column.name.clone(), reason.clone());
            }
        }
        if let Some(ProfileGroups::Withheld {
            columns, reason, ..
        }) = &self.groups
        {
            for name in columns {
                value_withheld
                    .entry(name.clone())
                    .or_insert_with(|| reason.clone());
            }
        }

        if whole_table.is_empty() && value_withheld.is_empty() {
            return;
        }
        for column in &mut self.columns {
            if whole_table.contains_key(column.name.as_str()) {
                column.value_bounds = None;
            }
            if let Some(reason) = whole_table.get(column.name.as_str())
                && let Some(ColumnValueCounts::Complete { limit, .. }) = &column.value_counts
            {
                column.value_counts = Some(ColumnValueCounts::withheld(*limit, reason));
            }
        }
        for key in self.composite_keys.iter_mut().flatten() {
            key.withhold_samples(&value_withheld);
        }
        if let Some(ProfileGroups::Complete { columns, limit, .. }) = &self.groups
            && let Some(reason) = columns
                .iter()
                .find_map(|name| whole_table.get(name.as_str()))
        {
            self.groups = Some(ProfileGroups::withheld(
                columns.clone(),
                *limit,
                reason.clone(),
            ));
        }
        if let Some(ProfileGroups::Complete { items, .. }) = &mut self.groups {
            for group in items {
                for column in &mut group.column_profiles {
                    if whole_table.contains_key(column.name.as_str()) {
                        column.value_bounds = None;
                    }
                    if let Some(ColumnValueCounts::Complete { limit, .. }) = &column.value_counts
                        && let Some(reason) = value_withheld.get(column.name.as_str())
                    {
                        column.value_counts = Some(ColumnValueCounts::withheld(*limit, reason));
                    }
                }
            }
        }
    }

    /// Build the final [`ProfileReport`].
    ///
    /// This does not fail. A quality computation that returns an error leaves
    /// the report without an assessment, exactly as a run that never asked for
    /// one does, so the report records which of the two happened in
    /// [`ProfileReport::quality_status`] rather than discarding the column
    /// profiles that did compute.
    pub fn build(mut self) -> ProfileReport {
        if !self.execution.source_exhausted
            || self.execution.sampling_applied
            || self.execution.error_count != 0
            || self.execution.unterminated_quote == Some(true)
        {
            self.row_fingerprint = None;
            for column in &mut self.columns {
                column.fingerprint = None;
            }
            if let Some(ProfileGroups::Complete { items, .. }) = &mut self.groups {
                for item in items {
                    for column in &mut item.column_profiles {
                        column.fingerprint = None;
                    }
                }
            }
        }
        self.withhold_container_values();
        self.withhold_sensitive_values();
        self.populate_empty_scan_tallies();
        // The day the timeliness score measures against, also when the report
        // has no date to score and so records no clock.
        let reference_date = self.reference_date.or_else(|| {
            self.timeliness_tallies
                .as_ref()
                .map(|tallies| tallies.window.reference_date)
        });
        let (quality, status) = match &self.skip {
            Some(reason) => (None, reason.clone()),
            None => match &self.quality_data {
                Some(data) => self.compute_quality(data),
                None => (None, QualityAnalysisStatus::NoData),
            },
        };
        let bindings = self.compute_hint_bindings();
        if !self.include_statistics {
            for column in &mut self.columns {
                if matches!(column.stats, ColumnStats::DateTime(_)) {
                    column.stats = ColumnStats::None;
                }
            }
            if let Some(ProfileGroups::Complete { items, .. }) = &mut self.groups {
                for item in items {
                    for column in &mut item.column_profiles {
                        if matches!(column.stats, ColumnStats::DateTime(_)) {
                            column.stats = ColumnStats::None;
                        }
                    }
                }
            }
        }

        let quality_missing_scan_tallies = quality.is_some()
            && (self.lexical_tallies.is_none() || self.timeliness_tallies.is_none());
        let mut report = ProfileReport::new(self.source, self.columns, self.execution, quality)
            .with_quality_status(status)
            .with_semantic_hint_bindings(bindings)
            .with_analysis_settings(self.analysis_settings);
        if let Some(settings) = report.analysis_settings.as_mut() {
            for (name, &limit) in &self.optional_unique_count_exact_limits {
                if settings.unique_count_exact_limits.contains_key(name) {
                    continue;
                }
                if report.column_profiles.iter().any(|column| {
                    column.name == *name
                        && column.data_type != DataType::Nested
                        && column.unique_count.is_some()
                }) {
                    settings
                        .unique_count_exact_limits
                        .insert(name.clone(), limit);
                }
            }
        }
        // Without both sets of tallies this assembler can compute checks
        // over retained values, so the scan definition is unrecorded.
        if let Some(semantics) = report.metric_semantics.as_mut()
            && quality_missing_scan_tallies
        {
            semantics.value_facts = None;
        }
        if let Some(semantics) = report.metric_semantics.as_mut() {
            semantics.null_tokens = Some(self.null_tokens);
        }
        report.composite_keys = self.composite_keys;
        report.groups = self.groups;
        report.source_identity = self.source_identity;
        if let Some(settings) = report.analysis_settings.as_ref()
            && matches!(settings.columns, crate::ColumnSelection::All)
        {
            let is_ignored = |name: &str| {
                settings
                    .row_ignore_columns
                    .binary_search_by(|col| col.as_str().cmp(name))
                    .is_ok()
            };
            let has_compared_column = report.column_profiles.is_empty()
                || report.column_profiles.iter().any(|c| !is_ignored(&c.name));
            if has_compared_column
                && report
                    .column_profiles
                    .iter()
                    .filter(|c| !is_ignored(&c.name))
                    .all(|c| c.fingerprint.is_some())
            {
                report.row_fingerprint = self.row_fingerprint;
            }
        }
        if let Some(date) = reference_date {
            report.content_seen = Some(ContentSeen::on(date));
        }
        report
    }

    /// Keep container columns out of every value-level quality check.
    ///
    /// Whatever an engine sampled for a [`DataType::Nested`] column is a
    /// serialisation of its values, different on every input path, so a
    /// consistency or format check over it would score the serialiser (#637).
    /// The column keeps its entry, emptied: its nulls still count toward
    /// completeness through the profile, and an input of only nested columns
    /// is still an input with columns rather than an empty one.
    fn withhold_container_values(&mut self) {
        for column in &self.columns {
            if column.data_type == DataType::Nested {
                if let Some(data) = self.quality_data.as_mut()
                    && let Some(values) = data.get_mut(&column.name)
                {
                    values.clear();
                }
                if let Some(tallies) = self.lexical_tallies.as_mut() {
                    tallies.insert(column.name.clone(), LexicalTally::new());
                }
                if let Some(timeliness) = self.timeliness_tallies.as_mut() {
                    let window = timeliness.window;
                    timeliness.columns.insert(
                        column.name.clone(),
                        DateTimeAccumulator::with_timeliness_window(window),
                    );
                    timeliness
                        .pairs
                        .retain(|(start, end), _| start != &column.name && end != &column.name);
                }
            }
        }
    }

    /// Measure how each semantic hint bound to the data.
    ///
    /// Identifier binding is structural — the hint coerces the column's type, so
    /// it is read off the column profiles. Positive and temporal hints are
    /// value-driven. No binding is exact when the scan sampled rows or stopped
    /// before the end of the source. Streaming engines provide exact
    /// full-stream counts; callers without those accumulators fall back to the
    /// quality data and tag the result exact only when it covers every row.
    fn compute_hint_bindings(&self) -> Vec<SemanticHintBinding> {
        if self.semantic_hints.is_empty() {
            return Vec::new();
        }

        let full_coverage = self.execution.source_exhausted && !self.execution.sampling_applied;
        let mut bindings = Vec::new();
        for (_, column) in self
            .semantic_hints
            .iter()
            .filter(|(kind, _)| *kind == SemanticHintKind::Identifier)
        {
            if let Some(profile) = self.columns.iter().find(|c| c.name == column) {
                let checked = profile.total_count.saturating_sub(profile.null_count);
                let matched = if profile.data_type == DataType::Identifier {
                    checked
                } else {
                    0
                };
                bindings.push(SemanticHintBinding::new(
                    column,
                    SemanticHintKind::Identifier,
                    checked,
                    matched,
                    full_coverage,
                ));
            }
        }

        if let Some(exact) = &self.exact_value_hint_bindings {
            bindings.extend(exact.iter().cloned().map(|mut binding| {
                // Engine accumulators cover every value they processed. That
                // is every source row for ordinary reservoir-backed streaming,
                // but not when row-level sampling skipped records or an early
                // stop left part of the source unread.
                binding.exact &= full_coverage;
                binding
            }));
        } else if let Some(tallies) = &self.lexical_tallies {
            bindings.extend(compute_value_hint_bindings_from_tallies(
                tallies,
                &self.semantic_hints,
                full_coverage,
            ));
        } else if let Some(data) = &self.quality_data {
            let sample_size = data.values().map(|v| v.len()).max().unwrap_or(0);
            let exact = !self.is_streaming_context(sample_size);
            bindings.extend(compute_value_hint_bindings(
                data,
                &self.semantic_hints,
                exact,
            ));
        }

        bindings
    }

    fn compute_quality(
        &self,
        data: &HashMap<String, Vec<String>>,
    ) -> (Option<QualityAssessment>, QualityAnalysisStatus) {
        #[cfg(test)]
        if let Some(message) = &self.forced_quality_failure {
            return Self::failed(DataProfilerError::MetricsCalculationError {
                message: message.clone(),
            });
        }

        let sample_size = data.values().map(|v| v.len()).max().unwrap_or(0);
        let is_streaming = self.is_streaming_context(sample_size);

        if is_streaming {
            self.compute_bifurcated_quality(data)
        } else {
            self.compute_uniform_quality(data)
        }
    }

    /// Record a quality computation that was requested, attempted, and failed.
    fn failed(error: DataProfilerError) -> (Option<QualityAssessment>, QualityAnalysisStatus) {
        // Still logged, so an operator watching a run sees it happen. The
        // report carries it too: a log line is not part of the output a
        // consumer reads back, and absence alone reads as a clean skip.
        log::warn!("Quality metrics calculation failed: {error}");
        (
            None,
            QualityAnalysisStatus::Failed {
                error: error.to_string(),
            },
        )
    }

    fn is_streaming_context(&self, sample_size: usize) -> bool {
        self.execution.sampling_applied
            || (sample_size > 0 && sample_size < self.execution.rows_processed)
    }

    fn populate_empty_scan_tallies(&mut self) {
        // Empty engine results may skip constructing column state altogether.
        if self.execution.rows_processed == 0
            && self.columns.is_empty()
            && self.quality_data.as_ref().is_some_and(HashMap::is_empty)
            && self.lexical_tallies.is_none()
            && self.timeliness_tallies.is_none()
        {
            let (reference_date, clock_mode) = match self.reference_date {
                Some(date) => (date, TimelinessClockMode::Fixed),
                None => (
                    chrono::Utc::now().date_naive(),
                    TimelinessClockMode::Rolling,
                ),
            };
            self.lexical_tallies = Some(HashMap::new());
            self.timeliness_tallies = Some(TimelinessTallies {
                columns: HashMap::new(),
                pairs: HashMap::new(),
                clock_mode,
                window: TimelinessWindow::new(
                    reference_date,
                    dataprof_core::IsoQualityConfig::default().max_data_age_years,
                ),
            });
        }
    }

    fn metrics_calculator(&self) -> MetricsCalculator {
        let calculator = match (
            self.lexical_tallies.clone(),
            self.timeliness_tallies.clone(),
        ) {
            (Some(lexical), Some(timeliness)) => {
                MetricsCalculator::new(lexical, timeliness).with_classified_samples()
            }
            (lexical, timeliness) => MetricsCalculator::for_retained_values(
                dataprof_core::IsoQualityConfig::default(),
                lexical,
                timeliness,
            ),
        };
        calculator
            .with_row_completeness(self.row_completeness)
            .with_reference_date(self.reference_date)
            .with_pattern_locale(self.pattern_locale)
    }

    fn metrics_request(&self, mode: MetricsMode) -> MetricsRequest<'_> {
        MetricsRequest::default()
            .with_mode(mode)
            .with_dimensions(self.requested_dimensions.as_deref())
            .with_hints(&self.semantic_hints)
            .with_row_duplicates(self.row_duplicates)
            .with_row_ignore_columns(
                self.analysis_settings
                    .as_ref()
                    .map_or(&[], |settings| &settings.row_ignore_columns),
            )
    }

    fn compute_bifurcated_quality(
        &self,
        data: &HashMap<String, Vec<String>>,
    ) -> (Option<QualityAssessment>, QualityAnalysisStatus) {
        let calculator = self.metrics_calculator();
        match calculator.calculate(
            data,
            &self.columns,
            self.metrics_request(MetricsMode::Bifurcated),
        ) {
            Ok(result) => {
                let confidence = self
                    .confidence
                    .clone()
                    .unwrap_or_else(|| self.mixed_confidence(&result));
                let mut assessment = QualityAssessment::new(result.metrics, confidence);
                if self.confidence.is_none() {
                    assessment = assessment.with_dimension_provenance(
                        result.exact_dimensions,
                        result.sampled_dimensions,
                    );
                }
                (
                    Some(
                        assessment
                            .with_score_bounds(result.score_bounds)
                            .with_estimated_scores(result.estimated_scores)
                            .with_columns_without_value_checks(Some(columns_without_value_checks(
                                &self.columns,
                            ))),
                    ),
                    QualityAnalysisStatus::Computed,
                )
            }
            Err(error) => Self::failed(error),
        }
    }

    fn compute_uniform_quality(
        &self,
        data: &HashMap<String, Vec<String>>,
    ) -> (Option<QualityAssessment>, QualityAnalysisStatus) {
        let calculator = self.metrics_calculator();
        match calculator.calculate(
            data,
            &self.columns,
            self.metrics_request(MetricsMode::Uniform),
        ) {
            Ok(BifurcatedResult { metrics, .. }) => {
                let (confidence, provenance) = match self.confidence.clone() {
                    Some(explicit) => (explicit, None),
                    None => {
                        let (confidence, exact, sampled) =
                            self.uniform_confidence(&calculator, &metrics, data);
                        (confidence, Some((exact, sampled)))
                    }
                };
                // An estimated component is bounded as the bifurcated path
                // bounds it, so the scores it reaches still decide (#1292).
                let bounds = match &confidence {
                    MetricConfidence::Mixed {
                        sampled_dimensions, ..
                    } if self.confidence.is_none() => calculator.score_bounds_for(
                        data,
                        &self.columns,
                        &self.semantic_hints,
                        &metrics,
                        sampled_dimensions,
                        self.row_duplicates,
                    ),
                    _ => Ok((None, None)),
                };
                let (score_bounds, estimated_scores) = match bounds {
                    Ok(bounds) => bounds,
                    Err(error) => return Self::failed(error),
                };
                let mut assessment = QualityAssessment::new(metrics, confidence);
                if let Some((exact, sampled)) = provenance {
                    assessment = assessment.with_dimension_provenance(exact, sampled);
                }
                (
                    Some(
                        assessment
                            .with_score_bounds(score_bounds)
                            .with_estimated_scores(estimated_scores)
                            .with_columns_without_value_checks(Some(columns_without_value_checks(
                                &self.columns,
                            ))),
                    ),
                    QualityAnalysisStatus::Computed,
                )
            }
            Err(error) => Self::failed(error),
        }
    }

    /// Exact, unless a scored count the uniform path read is an estimate.
    ///
    /// The quality sample holds every row here, but two counts come from
    /// estimators rather than the sample: the row tracker's duplicate rows
    /// and the key column's distinct values. Either becomes an estimate past
    /// its exact limit or under memory pressure, which a low
    /// `duplicate_rows_exact_limit` reaches on a small source (#1292).
    /// Declaring the assessment exact then let the gate read an estimated
    /// duplicate count as a witnessed failure; the estimated component is
    /// listed as sampled instead, as the streaming path lists it.
    ///
    /// Diagnostic outlier fences are listed in `sampled_dimensions` past the
    /// column sample too, so this path and the streaming route record the same
    /// coverage (#1422), while score confidence stays `Exact` when every
    /// sampled component is unscored.
    fn uniform_confidence(
        &self,
        calculator: &MetricsCalculator,
        metrics: &dataprof_metrics::QualityMetrics,
        data: &HashMap<String, Vec<String>>,
    ) -> (MetricConfidence, Vec<String>, Vec<String>) {
        let mut estimated = calculator.sample_dependent_components(data, &self.columns, metrics);
        if let Some(uniqueness) = metrics.uniqueness.as_ref() {
            if uniqueness.rows_checked > 0 && uniqueness.duplicate_rows_approximate {
                estimated.push("duplicate_rows".to_string());
            }
            let key_estimated = uniqueness
                .key_column
                .as_deref()
                .filter(|_| uniqueness.key_measured())
                .and_then(|key| self.columns.iter().find(|profile| profile.name == key))
                .is_some_and(|profile| profile.unique_count_is_approximate == Some(true));
            if key_estimated {
                estimated.push("key_uniqueness".to_string());
            }
        }
        let all_components = QualityAssessment::new(metrics.clone(), MetricConfidence::Exact)
            .exact_dimensions()
            .unwrap_or_default();
        if estimated.is_empty() {
            return (MetricConfidence::Exact, all_components, Vec::new());
        }
        let exact: Vec<String> = all_components
            .iter()
            .filter(|component| !estimated.contains(*component))
            .cloned()
            .collect();
        const CANONICAL_ORDER: [&str; 8] = [
            "completeness",
            "consistency",
            "key_uniqueness",
            "duplicate_rows",
            "accuracy",
            "timeliness",
            "validity",
            "precision",
        ];
        let mut sampled: Vec<String> = CANONICAL_ORDER
            .iter()
            .filter(|label| estimated.iter().any(|item| item == *label))
            .map(|label| (*label).to_string())
            .collect();
        for label in &estimated {
            if !sampled.contains(label) {
                sampled.push(label.clone());
            }
        }
        let sample_size = data.values().map(Vec::len).max().unwrap_or(0);
        let confidence = MetricConfidence::from_dimension_provenance(
            metrics,
            exact.clone(),
            sampled.clone(),
            sample_size,
            false,
        );
        (confidence, exact, sampled)
    }

    fn mixed_confidence(&self, result: &BifurcatedResult) -> MetricConfidence {
        MetricConfidence::from_dimension_provenance(
            &result.metrics,
            result.exact_dimensions.clone(),
            result.sampled_dimensions.clone(),
            result.sample_size,
            self.execution.sampling_applied,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof_core::{FileFormat, MetricPack, TruncationReason};

    fn test_source() -> DataSource {
        DataSource::File {
            path: "test.csv".to_string(),
            format: FileFormat::Csv,
            size_bytes: 1024,
            modified_at: None,
            parquet_metadata: None,
            csv_metadata: None,
        }
    }

    #[test]
    fn column_fingerprint_requires_a_complete_read() {
        use dataprof_metrics::analysis::column::analyze_column;

        let execution = ExecutionMetadata::new(1, 1, 0);
        let column = analyze_column("v", &["1".to_string()]);
        assert!(column.fingerprint.is_some());
        let fingerprint = |execution| {
            ReportAssembler::new(test_source(), execution)
                .columns(vec![column.clone()])
                .build()
                .column_profiles
                .remove(0)
                .fingerprint
        };
        assert_eq!(fingerprint(execution.clone()), column.fingerprint);
        for incomplete in [
            execution
                .clone()
                .with_truncation(TruncationReason::MaxRows(1)),
            execution
                .clone()
                .with_truncation(TruncationReason::StopCondition("rows".into())),
            execution.clone().with_sampling(0.5),
            execution.clone().with_error_count(1),
            execution.with_unterminated_quote(true),
        ] {
            assert_eq!(fingerprint(incomplete.clone()), None, "{incomplete:?}");
        }
    }

    #[test]
    fn test_basic_report_assembly() {
        let report =
            ReportAssembler::new(test_source(), ExecutionMetadata::new(100, 3, 50)).build();

        assert_eq!(report.execution.rows_processed, 100);
        assert!(report.quality.is_none());
        assert!(report.column_profiles.is_empty());
    }

    #[test]
    fn empty_scan_supplies_both_tallies() {
        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(0, 0, 10))
            .with_quality_data(HashMap::new())
            .build();

        assert_eq!(report.quality_status, QualityAnalysisStatus::Computed);
        assert_eq!(
            report
                .metric_semantics
                .and_then(|semantics| semantics.value_facts),
            Some(dataprof_core::ValueFacts::ScanTallies)
        );
    }

    /// Without a row tracker the assembler counts duplicates on the retained
    /// values, and reads the same ignore list the report records (#1710).
    #[test]
    fn retained_duplicate_rows_leave_out_the_ignored_columns() {
        let duplicates = |ignored: &[&str]| {
            let data = HashMap::from([
                ("id".to_string(), vec!["1".to_string(), "1".to_string()]),
                (
                    "_row_id".to_string(),
                    vec!["a".to_string(), "b".to_string()],
                ),
            ]);
            let options = AnalysisOptions::default()
                .with_row_ignore_columns(ignored.iter().map(|name| name.to_string()).collect());
            let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 2, 10))
                .with_quality_data(data)
                .with_analysis_options(&options)
                .build();
            let uniqueness = report.quality.unwrap().metrics.uniqueness.unwrap();
            (uniqueness.duplicate_rows, uniqueness.rows_checked)
        };
        assert_eq!(duplicates(&[]), (0, 2));
        assert_eq!(duplicates(&["_row_id"]), (1, 2));
    }

    #[test]
    fn test_skip_quality() {
        let mut data = HashMap::new();
        data.insert("col".to_string(), vec!["a".to_string(), "b".to_string()]);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 1, 10))
            .with_quality_data(data)
            .skip_quality()
            .build();

        assert!(report.quality.is_none());
    }

    /// The defect: a quality computation that was requested and failed used to
    /// produce a report byte-identical to one that never asked for quality.
    #[test]
    fn failed_quality_computation_is_not_a_skip() {
        let mut data = HashMap::new();
        data.insert("col".to_string(), vec!["a".to_string(), "b".to_string()]);

        let failed = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 1, 10))
            .with_quality_data(data.clone())
            .force_quality_failure("uniqueness accumulator disagreed with the row count")
            .build();
        let skipped = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 1, 10))
            .with_quality_data(data)
            .skip_quality()
            .build();

        assert!(failed.quality.is_none());
        assert!(skipped.quality.is_none());
        assert_eq!(
            failed.quality_status,
            QualityAnalysisStatus::Failed {
                error: "Metrics calculation failed: uniqueness accumulator disagreed with the \
                        row count"
                    .to_string(),
            }
        );
        assert_eq!(skipped.quality_status, QualityAnalysisStatus::NotRequested);
        assert_ne!(failed.quality_status, skipped.quality_status);
    }

    #[test]
    fn computed_quality_reports_computed() {
        let mut data = HashMap::new();
        data.insert("col".to_string(), vec!["a".to_string(), "b".to_string()]);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 1, 10))
            .with_quality_data(data)
            .build();

        assert!(report.quality.is_some());
        assert_eq!(report.quality_status, QualityAnalysisStatus::Computed);
    }

    #[test]
    fn absent_quality_data_reports_no_data() {
        let explicit = ReportAssembler::new(test_source(), ExecutionMetadata::new(0, 0, 1))
            .skip_quality_no_data()
            .build();
        let implicit = ReportAssembler::new(test_source(), ExecutionMetadata::new(0, 0, 1)).build();

        assert_eq!(explicit.quality_status, QualityAnalysisStatus::NoData);
        assert_eq!(implicit.quality_status, QualityAnalysisStatus::NoData);
    }

    #[test]
    fn empty_quality_data_is_analyzed() {
        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(0, 0, 1))
            .with_quality_data(HashMap::new())
            .build();

        assert_eq!(report.quality_status, QualityAnalysisStatus::Computed);
        assert!(report.quality_score().is_none());
        assert!(
            report
                .quality
                .unwrap()
                .metrics
                .assessed_dimensions()
                .is_empty()
        );
    }

    /// Not asking is the more specific reason, and an unavailable sample does not
    /// make it untrue. Builder order must not change the answer either way.
    #[test]
    fn deselected_quality_survives_an_unavailable_sample() {
        let deselected =
            AnalysisOptions::default().with_metric_packs(Some(vec![MetricPack::Schema]));
        let options_first = ReportAssembler::new(test_source(), ExecutionMetadata::new(0, 0, 1))
            .with_analysis_options(&deselected)
            .skip_quality_no_data()
            .build();
        let skip_first = ReportAssembler::new(test_source(), ExecutionMetadata::new(0, 0, 1))
            .skip_quality_no_data()
            .with_analysis_options(&deselected)
            .build();

        assert_eq!(
            options_first.quality_status,
            QualityAnalysisStatus::NotRequested
        );
        assert_eq!(
            skip_first.quality_status,
            QualityAnalysisStatus::NotRequested
        );
    }

    /// Deselection is the only reason that outranks an unavailable sample. A
    /// projection withholds dimensions that could have been measured, which
    /// says nothing once no sample is available at all.
    #[test]
    fn an_unavailable_sample_outranks_projection_withholding() {
        let projected = AnalysisOptions::default()
            .with_quality_dimensions(Some(vec![
                QualityDimension::Completeness,
                QualityDimension::Uniqueness,
            ]))
            .with_columns(Some(vec!["col".to_string()]));

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(0, 0, 1))
            .with_analysis_options(&projected)
            .skip_quality_no_data()
            .build();

        assert_eq!(report.quality_status, QualityAnalysisStatus::NoData);
    }

    /// Completeness and uniqueness measure whole rows; the projection path
    /// withholds them rather than publishing projected numbers under full-row
    /// names. A consumer must not read that as "you did not ask".
    #[test]
    fn projection_withholding_every_dimension_is_not_a_skip() {
        let mut data = HashMap::new();
        data.insert("col".to_string(), vec!["a".to_string(), "b".to_string()]);
        let options = AnalysisOptions::default()
            .with_quality_dimensions(Some(vec![
                QualityDimension::Completeness,
                QualityDimension::Uniqueness,
            ]))
            .with_columns(Some(vec!["col".to_string()]));

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 1, 10))
            .with_quality_data(data)
            .with_analysis_options(&options)
            .build();

        assert!(report.quality.is_none());
        assert_eq!(
            report.quality_status,
            QualityAnalysisStatus::WithheldByProjection
        );
    }

    #[test]
    fn test_batch_produces_exact_confidence() {
        let mut data = HashMap::new();
        data.insert("col".to_string(), vec!["a".to_string(), "b".to_string()]);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 1, 10))
            .with_quality_data(data)
            .build();

        assert!(report.quality.is_some());
        let quality = report.quality.unwrap();
        assert!(matches!(quality.confidence, MetricConfidence::Exact));
    }

    #[test]
    fn test_streaming_produces_mixed_confidence() {
        let mut data = HashMap::new();
        data.insert("col".to_string(), vec!["a".to_string(), "b".to_string()]);
        let col = dataprof_core::ColumnProfile::new("col", DataType::String, 1000, 0);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(1000, 1, 50))
            .columns(vec![col])
            .with_quality_data(data)
            .build();

        assert!(report.quality.is_some());
        let quality = report.quality.unwrap();
        match &quality.confidence {
            MetricConfidence::Mixed {
                exact_dimensions,
                sampled_dimensions,
                sample_size,
            } => {
                assert!(exact_dimensions.contains(&"completeness".to_string()));
                // No key column exists in this fixture, so key_uniqueness
                // carries no signal and must not be claimed as exact.
                assert!(!exact_dimensions.contains(&"key_uniqueness".to_string()));
                assert!(sampled_dimensions.contains(&"consistency".to_string()));
                // Unassessed dimensions (no numeric, date, patterned, or
                // row-aligned duplicate scan) are listed in neither list.
                assert!(!sampled_dimensions.contains(&"duplicate_rows".to_string()));
                assert!(!sampled_dimensions.contains(&"accuracy".to_string()));
                assert!(!sampled_dimensions.contains(&"timeliness".to_string()));
                assert!(!sampled_dimensions.contains(&"validity".to_string()));
                assert_eq!(*sample_size, 2);
            }
            other => panic!("Expected Mixed confidence, got {:?}", other),
        }
    }

    #[test]
    fn value_facts_is_unrecorded_without_both_scan_tallies() {
        let column = || dataprof_core::ColumnProfile::new("col", DataType::Float, 1000, 0);
        let data = || HashMap::from([("col".to_string(), vec!["1.2".to_string()])]);
        let value_facts = |tallied: bool| {
            let mut assembler =
                ReportAssembler::new(test_source(), ExecutionMetadata::new(1000, 1, 50))
                    .columns(vec![column()])
                    .with_quality_data(data());
            if tallied {
                assembler = assembler.with_lexical_tallies(HashMap::from([(
                    "col".to_string(),
                    LexicalTally::from_values(&["1.2"]),
                )]));
            }
            assembler
                .build()
                .metric_semantics
                .and_then(|s| s.value_facts)
        };
        assert_eq!(value_facts(false), None);
        assert_eq!(value_facts(true), None);
    }

    #[test]
    fn test_streaming_with_lexical_tallies_marks_consistency_and_precision_exact() {
        let data = HashMap::from([(
            "col".to_string(),
            vec!["1.2".to_string(), "3.4".to_string()],
        )]);
        let tallies = HashMap::from([(
            "col".to_string(),
            LexicalTally::from_values(&["1.2", "3.4", "5.67"]),
        )]);
        let col = dataprof_core::ColumnProfile::new("col", DataType::Float, 1000, 0);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(1000, 1, 50))
            .columns(vec![col])
            .with_quality_data(data)
            .with_lexical_tallies(tallies)
            .build();

        let quality = report.quality.expect("quality assessment");
        // With accuracy outliers unscored, no scored dimension in this fixture
        // depends on the retained sample, so confidence is `Exact`.
        assert!(
            matches!(quality.confidence, MetricConfidence::Exact),
            "Expected Exact confidence, got {:?}",
            quality.confidence
        );
        let exact_dimensions = quality.exact_dimensions().unwrap_or_default();
        let sampled_dimensions = quality.sampled_dimensions().unwrap_or_default();
        assert!(exact_dimensions.contains(&"consistency".to_string()));
        assert!(exact_dimensions.contains(&"precision".to_string()));
        assert!(!sampled_dimensions.contains(&"consistency".to_string()));
        assert!(!sampled_dimensions.contains(&"precision".to_string()));
        assert_eq!(
            quality.metrics.consistency.as_ref().unwrap().values_checked,
            3
        );
        assert_eq!(
            quality
                .metrics
                .precision
                .as_ref()
                .unwrap()
                .numeric_values_checked,
            3
        );
        assert_eq!(
            quality
                .metrics
                .precision
                .as_ref()
                .unwrap()
                .inconsistent_precision_values,
            1
        );
    }

    #[test]
    fn test_streaming_exact_row_duplicates_have_exact_provenance() {
        let data = HashMap::from([("col".to_string(), vec!["a".to_string(), "b".to_string()])]);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(1000, 1, 50))
            .with_quality_data(data)
            .with_row_duplicates(Some(RowDuplicateSummary {
                duplicate_rows: 25,
                rows_checked: 1000,
                approximate: false,
                exact_limit: dataprof_metrics::EXACT_CARDINALITY_THRESHOLD,
                max_duplicate_rows: 25,
            }))
            .build();

        let quality = report.quality.expect("quality assessment");
        let uniqueness = quality
            .metrics
            .uniqueness
            .as_ref()
            .expect("uniqueness metrics");
        assert_eq!(uniqueness.duplicate_rows, 25);
        assert_eq!(uniqueness.rows_checked, 1000);
        assert!(!uniqueness.duplicate_rows_approximate);
        let exact = quality.exact_dimensions().unwrap_or_default();
        let sampled = quality.sampled_dimensions().unwrap_or_default();
        assert!(exact.contains(&"duplicate_rows".to_string()));
        assert!(!sampled.contains(&"duplicate_rows".to_string()));
    }

    #[test]
    fn test_streaming_approximate_row_duplicates_have_sampled_provenance() {
        let data = HashMap::from([("col".to_string(), vec!["a".to_string(), "b".to_string()])]);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(20_000, 1, 50))
            .with_quality_data(data)
            .with_row_duplicates(Some(RowDuplicateSummary {
                duplicate_rows: 500,
                rows_checked: 20_000,
                approximate: true,
                exact_limit: dataprof_metrics::EXACT_CARDINALITY_THRESHOLD,
                max_duplicate_rows: 500,
            }))
            .build();

        let quality = report.quality.expect("quality assessment");
        let uniqueness = quality.metrics.uniqueness.expect("uniqueness metrics");
        assert!(uniqueness.duplicate_rows_approximate);
        match quality.confidence {
            MetricConfidence::Mixed {
                exact_dimensions,
                sampled_dimensions,
                ..
            } => {
                assert!(!exact_dimensions.contains(&"duplicate_rows".to_string()));
                assert!(sampled_dimensions.contains(&"duplicate_rows".to_string()));
            }
            other => panic!("Expected Mixed confidence, got {other:?}"),
        }
    }

    #[test]
    fn test_sampling_applied_triggers_bifurcation() {
        let mut data = HashMap::new();
        data.insert("col".to_string(), vec!["a".to_string(), "b".to_string()]);

        let execution = ExecutionMetadata::new(2, 1, 10).with_sampling(0.1);

        let report = ReportAssembler::new(test_source(), execution)
            .with_quality_data(data)
            .build();

        assert!(report.quality.is_some());
        let quality = report.quality.unwrap();
        assert!(matches!(quality.confidence, MetricConfidence::Mixed { .. }));
    }

    fn positive_binding() -> SemanticHintBinding {
        SemanticHintBinding::new("col", SemanticHintKind::Positive, 2, 0, true)
    }

    #[test]
    fn exact_hint_binding_stays_exact_for_exhaustive_stream() {
        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(2, 1, 10))
            .with_semantic_hints(SemanticHints::new(vec!["col".to_string()], vec![]))
            .with_exact_value_hint_bindings(vec![positive_binding()])
            .build();

        assert!(report.semantic_hint_bindings[0].exact);
    }

    #[test]
    fn exact_hint_binding_is_downgraded_for_sampled_or_truncated_execution() {
        let executions = [
            ExecutionMetadata::new(2, 1, 10).with_sampling(0.5),
            ExecutionMetadata::new(2, 1, 10).with_truncation(TruncationReason::MaxRows(2)),
        ];

        for execution in executions {
            let report = ReportAssembler::new(test_source(), execution)
                .with_semantic_hints(SemanticHints::new(vec!["col".to_string()], vec![]))
                .with_exact_value_hint_bindings(vec![positive_binding()])
                .build();

            assert!(!report.semantic_hint_bindings[0].exact);
            assert!(!report.semantic_hint_bindings[0].is_proven_inert());
        }
    }

    /// An identifier binding counts the rows read, so it covers every row only
    /// when the scan did.
    #[test]
    fn identifier_binding_is_exact_only_for_a_full_scan() {
        let executions = [
            (ExecutionMetadata::new(2, 1, 10), true),
            (ExecutionMetadata::new(2, 1, 10).with_sampling(0.5), false),
            (
                ExecutionMetadata::new(2, 1, 10).with_truncation(TruncationReason::MaxRows(2)),
                false,
            ),
        ];
        for (execution, exact) in executions {
            let column = dataprof_metrics::analyze_column("col", &["A1".into(), "B2".into()]);
            let report = ReportAssembler::new(test_source(), execution)
                .columns(vec![column])
                .with_semantic_hints(SemanticHints::new(vec![], vec!["col".to_string()]))
                .build();
            assert_eq!(report.semantic_hint_bindings.len(), 1);
            assert_eq!(report.semantic_hint_bindings[0].checked_values, 2);
            assert_eq!(report.semantic_hint_bindings[0].exact, exact);
        }
    }

    #[test]
    fn tally_hint_bindings_and_exact_accuracy_rules_flow_through_assembler() {
        let mut mixed_tally = LexicalTally::new();
        for _ in 0..999 {
            mixed_tally.record("not-a-number");
        }
        mixed_tally.record("-5");

        let col = dataprof_core::ColumnProfile::new("mixed_amount", DataType::String, 1000, 0);
        let data = HashMap::from([(
            "mixed_amount".to_string(),
            vec!["not-a-number".to_string(), "not-a-number".to_string()],
        )]);
        let tallies = HashMap::from([("mixed_amount".to_string(), mixed_tally)]);

        let report = ReportAssembler::new(test_source(), ExecutionMetadata::new(1000, 1, 50))
            .columns(vec![col.clone()])
            .with_quality_data(data.clone())
            .with_lexical_tallies(tallies.clone())
            .with_semantic_hints(SemanticHints::new(vec!["mixed_amount".to_string()], vec![]))
            .build();

        assert_eq!(report.semantic_hint_bindings.len(), 1);
        assert_eq!(report.semantic_hint_bindings[0].checked_values, 1000);
        assert_eq!(report.semantic_hint_bindings[0].matched_values, 1);
        assert!(report.semantic_hint_bindings[0].exact);

        let quality = report.quality.expect("quality assessment");
        let acc = quality.metrics.accuracy.as_ref().expect("accuracy metrics");
        assert_eq!(acc.rule_values_checked, 1);
        assert_eq!(acc.rule_violating_values, 1);
        assert_eq!(acc.negative_values_in_positive, 1);
        // No numeric column is outlier-eligible, so every assessed dimension
        // (including accuracy) is exact.
        let exact = quality.exact_dimensions().unwrap_or_default();
        let sampled = quality.sampled_dimensions().unwrap_or_default();
        assert!(exact.contains(&"accuracy".to_string()));
        assert!(!sampled.contains(&"accuracy".to_string()));

        // Truncated execution downgrades tally-derived hint binding exactness.
        let truncated = ReportAssembler::new(
            test_source(),
            ExecutionMetadata::new(1000, 1, 50).with_truncation(TruncationReason::MaxRows(1000)),
        )
        .columns(vec![col])
        .with_quality_data(data)
        .with_lexical_tallies(tallies)
        .with_semantic_hints(SemanticHints::new(vec!["mixed_amount".to_string()], vec![]))
        .build();
        assert!(!truncated.semantic_hint_bindings[0].exact);
    }
}
