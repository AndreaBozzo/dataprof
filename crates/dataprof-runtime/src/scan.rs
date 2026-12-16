//! Shared scan accounting. Decoders supply evidence of another record at
//! their own grammar boundary, before validating or consuming its value.

use crate::{
    ProfileReport, ReportAssembler, SourceIdentity, StreamingColumnCollection,
    profiles_from_streaming_with_hints, streaming_stats::FinishedStreamingCollection,
};
use dataprof_core::{
    AnalysisOptions, ColumnProfile, DataSource, ExecutionMetadata, TruncationReason,
    ingested::IngestedCell,
};

#[doc(hidden)]
#[non_exhaustive]
pub struct Scan {
    limit: Option<usize>,
    rows: usize,
    truncation: Option<TruncationReason>,
}

impl Scan {
    pub fn new(limit: Option<usize>) -> Self {
        Self {
            limit,
            rows: 0,
            truncation: None,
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
        if let Some(limit) = self.limit
            && self.rows >= limit
        {
            self.truncation = Some(TruncationReason::MaxRows(limit as u64));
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

/// Empty documents supply an empty sample but no row or column tallies.
#[doc(hidden)]
#[non_exhaustive]
pub struct FinishedEvidence {
    columns: Option<FinishedStreamingCollection>,
    include_quality: bool,
}

impl FinishedEvidence {
    pub fn empty() -> Self {
        Self {
            columns: None,
            include_quality: true,
        }
    }

    pub fn new(columns: FinishedStreamingCollection, include_quality: bool) -> Self {
        Self {
            columns: Some(columns),
            include_quality,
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
        assembler.build()
    }
}
