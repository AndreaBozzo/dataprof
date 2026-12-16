//! Shared scan accounting. Decoders supply evidence of another record at
//! their own grammar boundary, before validating or consuming its value.

use crate::{
    CompositeKeySummary, FinishedColumn, LexicalTally, ProfileReport, ReportAssembler,
    SourceIdentity, StreamingColumnCollection, TimelinessTallies,
    profiles_from_streaming_with_hints, streaming_stats::FinishedStreamingCollection,
};
use dataprof_core::{
    AnalysisOptions, ColumnProfile, DataSource, ExecutionMetadata, TruncationReason,
    ingested::IngestedCell,
};
use dataprof_core::{ProgressSink, ProgressTracker, StopCondition, StopEvaluator};
use dataprof_metrics::{RowCompletenessSummary, RowDuplicateSummary};
use std::{
    collections::{BTreeSet, HashMap},
    time::Duration,
};

#[doc(hidden)]
#[non_exhaustive]
pub struct Scan {
    limit: Option<usize>,
    rows: usize,
    truncation: Option<TruncationReason>,
    file: Option<Box<FileProgress>>,
}

struct FileProgress {
    size: u64,
    bytes: u64,
    progress: ProgressTracker,
    condition: StopCondition,
    evaluator: Option<StopEvaluator>,
}

impl Scan {
    pub fn new(limit: Option<usize>) -> Self {
        Self {
            limit,
            rows: 0,
            truncation: None,
            file: None,
        }
    }

    /// Bound a decoder that also has a raw byte counter. Mixed stop trees
    /// need an evaluator even when bytes alone cannot satisfy them.
    pub fn file(
        limit: Option<usize>,
        condition: &StopCondition,
        size: u64,
        sink: ProgressSink,
        interval: Duration,
        headers: &[String],
    ) -> Self {
        let cap = condition
            .max_rows()
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX));
        let mut scan = Self::new(limit.into_iter().chain(cap).min());
        let mut progress = ProgressTracker::new(sink, interval);
        progress.emit_started(None, Some(size));
        if !headers.is_empty() {
            progress.emit_schema(headers);
        }
        scan.file = Some(Box::new(FileProgress {
            size,
            bytes: 0,
            progress,
            condition: condition.clone(),
            evaluator: (!condition.is_row_limit_only())
                .then(|| StopEvaluator::new(condition.clone())),
        }));
        scan
    }

    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    pub fn remaining(&self) -> Option<usize> {
        self.limit.map(|cap| cap.saturating_sub(self.rows))
    }

    /// Plan slices before validating imported batches. An additional batch
    /// at the cap is itself evidence of truncation, even if it is empty.
    pub fn batch_prefix(&mut self, offset: usize, len: usize) -> usize {
        if let Some(cap) = self.limit {
            let remaining = cap.saturating_sub(offset);
            if remaining == 0 || len > remaining {
                self.record_cap();
                return remaining;
            }
        }
        len
    }

    /// A known source size only needs a selection when the cap excludes rows.
    pub fn selection(&mut self, total: usize) -> Option<usize> {
        let limit = self.limit.filter(|&cap| cap < total)?;
        self.record_cap();
        Some(limit)
    }

    fn record_cap(&mut self) {
        if let Some(limit) = self.limit
            && !self.truncated()
        {
            self.truncation = Some(TruncationReason::MaxRows(limit as u64));
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn truncated(&self) -> bool {
        self.truncation.is_some()
    }

    /// Called only when another record exists, or before pulling from a
    /// stream whose contract forbids looking past the cap.
    pub fn stop_before_record(&mut self) -> bool {
        if self.remaining() == Some(0) {
            self.record_cap();
        }
        self.truncated()
    }

    pub fn advance(&mut self, rows: usize) {
        self.rows += rows;
    }

    pub fn row<'a>(
        &mut self,
        columns: &mut StreamingColumnCollection,
        names: &[String],
        cells: impl IntoIterator<Item = IngestedCell<'a>>,
    ) {
        columns.process_ingested_record(names, cells);
        self.advance(1);
    }

    pub fn retry(mut self) -> Self {
        self.rows = 0;
        self.truncation = None;
        if let Some(file) = &mut self.file {
            file.progress.reset_totals();
            file.bytes = 0;
            if file.evaluator.is_some() {
                file.evaluator = Some(StopEvaluator::new(file.condition.clone()));
            }
        }
        self
    }

    pub fn checks_bytes(&self) -> bool {
        self.file
            .as_ref()
            .is_some_and(|file| file.evaluator.is_some())
    }

    pub fn byte_limit(&self) -> Option<u64> {
        self.file.as_ref()?.condition.max_bytes()
    }

    /// Report a processed batch while it is still resident. The caller
    /// supplies cumulative raw bytes, including decoder read-ahead.
    pub fn checkpoint(&mut self, rows: usize, bytes: u64) -> bool {
        let file = self.file.as_mut().expect("file scan");
        let delta = bytes - file.bytes;
        file.bytes = bytes;
        let estimate = (bytes != 0).then(|| {
            let total = self.rows as u128 * u128::from(file.size) / u128::from(bytes);
            usize::try_from(total).unwrap_or(usize::MAX).max(self.rows)
        });
        file.progress.emit_chunk(rows, delta, estimate);
        file.evaluator
            .as_mut()
            .is_some_and(|e| e.update(rows as u64, delta))
    }

    /// A triggered condition on the last batch leaves a complete report.
    /// At the decoder bound only the pre-scan can see another record.
    pub fn check_remainder<E>(&mut self, more: impl FnOnce() -> Result<bool, E>) -> Result<(), E> {
        if self.remaining() != Some(0)
            && let Some(reason) = self
                .file
                .as_ref()
                .and_then(|f| f.evaluator.as_ref())
                .and_then(StopEvaluator::truncation_reason)
            && more()?
        {
            self.truncation = Some(reason);
        }
        Ok(())
    }

    /// After a byte stop, recount ragged records only over the decoded
    /// prefix. Otherwise run any deferred row-cap pre-scan.
    pub fn rescan_limit(&self, prescanned: bool) -> Option<usize> {
        if self.truncated() && (prescanned || self.limit.is_some()) {
            Some(self.rows)
        } else if !prescanned {
            self.limit
        } else {
            None
        }
    }

    pub fn confirm_bound(&mut self, more: bool) {
        if more {
            self.record_cap();
        }
    }

    pub fn finish_file(&mut self, bytes: u64) -> u64 {
        let truncated = self.truncated();
        let file = self.file.as_mut().expect("file scan");
        file.bytes = if truncated { bytes } else { file.size };
        file.progress.settle_total_bytes(file.bytes);
        file.progress.emit_finished(truncated);
        file.bytes
    }

    pub fn execution(&self, columns: usize, elapsed_ms: u128) -> ExecutionMetadata {
        let execution = ExecutionMetadata::new(self.rows, columns, elapsed_ms);
        match &self.truncation {
            Some(reason) => execution.with_truncation(reason.clone()),
            None => execution,
        }
    }
}

/// Reader tuples also return the live collection, so finish by reference.
pub fn reader_profiles(
    columns: &StreamingColumnCollection,
    options: &AnalysisOptions,
) -> Vec<ColumnProfile> {
    profiles_from_streaming_with_hints(
        columns,
        !options.include_statistics(),
        !options.include_patterns(),
        options.locale(),
        options.semantic_hints(),
    )
}

impl FinishedStreamingCollection {
    #[doc(hidden)]
    pub fn from_states(
        states: impl Iterator<Item = (String, crate::ColumnState)>,
        options: &AnalysisOptions,
        retain_quality: bool,
        mut timeliness: TimelinessTallies,
        duplicates: Option<RowDuplicateSummary>,
        completeness: Option<RowCompletenessSummary>,
        keys: Vec<CompositeKeySummary>,
    ) -> Self {
        let skip_statistics = !options.include_statistics();
        let skip_patterns = !options.include_patterns();
        let locale = options.locale();
        let hints = options.semantic_hints();
        let count = states.size_hint().1.unwrap_or(0);
        let mut profiles = Vec::with_capacity(count);
        let capacity = if retain_quality { count } else { 0 };
        let mut samples = HashMap::with_capacity(capacity);
        let mut tallies = HashMap::with_capacity(capacity);
        timeliness.columns.reserve(capacity);
        for (name, state) in states {
            let FinishedColumn {
                profile,
                samples: values,
                lexical,
                dates,
                ..
            } = state.finish_with(
                &name,
                skip_statistics,
                skip_patterns,
                locale,
                hints.is_identifier_column(&name),
            );
            profiles.push(profile);
            if retain_quality {
                samples.insert(name.clone(), values);
                tallies.insert(name.clone(), lexical);
                timeliness.columns.insert(name, dates);
            }
        }
        Self::from_parts(
            profiles,
            samples,
            tallies,
            timeliness,
            duplicates,
            completeness,
            keys,
        )
    }

    #[doc(hidden)]
    pub fn from_parts(
        profiles: Vec<ColumnProfile>,
        samples: HashMap<String, Vec<String>>,
        lexical_tallies: HashMap<String, LexicalTally>,
        timeliness_tallies: TimelinessTallies,
        row_duplicates: Option<RowDuplicateSummary>,
        row_completeness: Option<RowCompletenessSummary>,
        composite_keys: Vec<CompositeKeySummary>,
    ) -> Self {
        Self {
            profiles,
            samples,
            lexical_tallies,
            timeliness_tallies,
            row_duplicates,
            row_completeness,
            composite_keys,
        }
    }
}

/// One handoff for both row and batch reports. Empty documents supply
/// an empty sample without row or column tallies.
#[doc(hidden)]
#[non_exhaustive]
pub struct FinishedEvidence {
    columns: Option<FinishedStreamingCollection>,
    include_quality: bool,
    pub struct_parent_null_columns: BTreeSet<String>,
}

impl FinishedEvidence {
    pub fn empty() -> Self {
        Self {
            columns: None,
            include_quality: true,
            struct_parent_null_columns: BTreeSet::new(),
        }
    }

    pub fn new(columns: FinishedStreamingCollection, include_quality: bool) -> Self {
        Self {
            columns: Some(columns),
            include_quality,
            struct_parent_null_columns: BTreeSet::new(),
        }
    }

    pub fn column_count(&self) -> usize {
        self.columns.as_ref().map_or(0, |c| c.profiles.len())
    }

    pub fn report(
        self,
        source: DataSource,
        execution: ExecutionMetadata,
        options: &AnalysisOptions,
        digest: Option<String>,
    ) -> ProfileReport {
        let exhausted = execution.source_exhausted;
        // Structural hints bind even without the quality pack (#1594).
        let mut assembler = ReportAssembler::new(source, execution).with_analysis_options(options);
        if let Some(c) = self.columns {
            assembler = assembler
                .columns(c.profiles)
                .with_row_duplicates(c.row_duplicates)
                .with_composite_keys(c.composite_keys)
                .with_row_completeness(c.row_completeness);
            if self.include_quality {
                assembler = assembler
                    .with_quality_data(c.samples)
                    .with_lexical_tallies(c.lexical_tallies)
                    .with_timeliness_tallies(c.timeliness_tallies);
            }
        } else {
            assembler = assembler.with_quality_data(Default::default());
        }
        if exhausted && let Some(digest) = digest {
            assembler = assembler.with_source_identity(SourceIdentity::with_content_sha256(digest));
        }
        let mut report = assembler.build();
        report.struct_parent_null_columns = self.struct_parent_null_columns;
        report
    }
}
