use std::path::Path;
use std::time::Duration;

use dataprof_core::ingested::IngestedCell;
use dataprof_core::{
    AnalysisOptions, ChunkSize, DataProfilerError, DataSource, ExecutionMetadata, FileFormat,
    Locale, MetricPack, PeakMemorySampler, ProgressSink, QualityDimension, RowSampler,
    SamplingStrategy, SchemaStabilityTracker, SemanticHints, StopCondition, StopEvaluator,
    content_digest::ContentHasher,
};
use dataprof_csv::{CsvParserConfig, MemoryMappedCsvReader};
use dataprof_runtime::{
    MemoryConfig, ProfileReport, ReportAssembler, SourceIdentity, StreamingColumnCollection,
    profile_builder,
};

use crate::progress_tracker::ProgressTracker;

/// Incremental profiler that processes data without loading everything into memory
/// Uses online/streaming algorithms and memory mapping for maximum efficiency.
/// Never accumulates full column data - maintains only running statistics.
pub struct IncrementalProfiler {
    chunk_size: ChunkSize,
    sampling_strategy: SamplingStrategy,
    progress_sink: ProgressSink,
    progress_interval: Duration,
    memory: MemoryConfig,
    stop_condition: StopCondition,
    csv_config: Option<CsvParserConfig>,
    /// The caller's analysis selection, held whole so a new option reaches
    /// this engine without a field of its own here (#717).
    options: AnalysisOptions,
    /// Whether to hash the raw file bytes in-pass as chunks are read.
    content_digest: bool,
}

impl IncrementalProfiler {
    pub fn new() -> Self {
        Self {
            chunk_size: ChunkSize::default(),
            sampling_strategy: SamplingStrategy::None,
            progress_sink: ProgressSink::None,
            progress_interval: Duration::from_millis(500),
            memory: MemoryConfig::default(),
            stop_condition: StopCondition::Never,
            csv_config: None,
            options: AnalysisOptions::default(),
            content_digest: true,
        }
    }

    /// Enable or disable in-pass SHA-256 content digest computation.
    ///
    /// A [`CsvParserConfig`] set with `content_digest = false` also disables
    /// it: either opt-out wins.
    pub fn content_digest(mut self, enabled: bool) -> Self {
        self.content_digest = enabled;
        self
    }

    /// Whether this engine hashes the raw file bytes: on unless this engine's
    /// own setting or its CSV configuration turns it off.
    fn hashes_content(&self) -> bool {
        self.content_digest
            && self
                .csv_config
                .as_ref()
                .is_none_or(|config| config.content_digest)
    }

    /// Set the whole analysis selection at once, replacing any selection the
    /// per-option setters made before it.
    pub fn analysis_options(mut self, options: AnalysisOptions) -> Self {
        self.options = options;
        self
    }

    /// The analysis selection this engine runs with.
    pub(crate) fn options(&self) -> &AnalysisOptions {
        &self.options
    }

    /// The CSV settings this engine reads with, if any were set.
    pub(crate) fn csv_parser_config(&self) -> Option<&CsvParserConfig> {
        self.csv_config.as_ref()
    }

    fn update_options(mut self, update: impl FnOnce(AnalysisOptions) -> AnalysisOptions) -> Self {
        self.options = update(std::mem::take(&mut self.options));
        self
    }

    pub fn chunk_size(mut self, chunk_size: ChunkSize) -> Self {
        self.chunk_size = chunk_size;
        self
    }

    pub fn sampling(mut self, strategy: SamplingStrategy) -> Self {
        self.sampling_strategy = strategy;
        self
    }

    pub fn progress(mut self, sink: ProgressSink, interval: Duration) -> Self {
        self.progress_sink = sink;
        self.progress_interval = interval;
        self
    }

    pub fn memory_limit_mb(mut self, limit: usize) -> Self {
        self.memory = MemoryConfig::new(limit);
        self
    }

    pub fn stop_condition(mut self, condition: StopCondition) -> Self {
        self.stop_condition = condition;
        self
    }

    pub fn quality_dimensions(self, dims: Vec<QualityDimension>) -> Self {
        self.update_options(|options| options.with_quality_dimensions(Some(dims)))
    }

    pub fn metric_packs(self, packs: Vec<MetricPack>) -> Self {
        self.update_options(|options| options.with_metric_packs(Some(packs)))
    }

    pub fn columns(self, columns: Vec<String>) -> Self {
        self.update_options(|options| options.with_columns(Some(columns)))
    }

    pub fn csv_config(mut self, config: CsvParserConfig) -> Self {
        self.csv_config = Some(config);
        self
    }

    pub fn locale(self, locale: Locale) -> Self {
        self.update_options(|options| options.with_locale(Some(locale)))
    }

    /// Fix the date timeliness measures against; unset, it reads today's.
    pub fn reference_date(self, date: chrono::NaiveDate) -> Self {
        self.update_options(|options| options.with_reference_date(Some(date)))
    }

    /// Count duplicate rows exactly up to `limit` distinct rows (#1292).
    pub fn duplicate_rows_exact_limit(self, limit: usize) -> Self {
        self.update_options(|options| options.with_duplicate_rows_exact_limit(Some(limit)))
    }

    /// Configure the null vocabulary before scanning.
    pub fn null_values(self, values: dataprof_core::NullValues) -> Self {
        self.update_options(|options| options.with_null_values(values))
    }

    pub fn semantic_hints(self, hints: SemanticHints) -> Self {
        self.update_options(|options| options.with_semantic_hints(hints))
    }

    pub fn analyze_file(&self, file_path: &Path) -> Result<ProfileReport, DataProfilerError> {
        self.analyze_file_with_stats(file_path)
            .map(|(report, _)| report)
    }

    fn analyze_file_with_stats(
        &self,
        file_path: &Path,
    ) -> Result<(ProfileReport, StreamingColumnCollection), DataProfilerError> {
        // Progress callbacks cannot be replayed and memory stops observe the
        // live counters. Retain the original scan for those requests.
        fn observes_memory(condition: &StopCondition) -> bool {
            match condition {
                StopCondition::MemoryPressure(_) => true,
                StopCondition::Any(children) | StopCondition::All(children) => {
                    children.iter().any(observes_memory)
                }
                _ => false,
            }
        }
        self.options.null_values().validate()?;
        let start = std::time::Instant::now();
        let selective = (!self.options.include_quality() || !self.options.include_patterns())
            && !self.progress_sink.is_active()
            && !observes_memory(&self.stop_condition);
        let reader = MemoryMappedCsvReader::new(file_path)?;
        self.scan_file(file_path, &reader, start, selective)
    }

    fn scan_file(
        &self,
        file_path: &Path,
        reader: &MemoryMappedCsvReader,
        start: std::time::Instant,
        selective: bool,
    ) -> Result<(ProfileReport, StreamingColumnCollection), DataProfilerError> {
        let file_size_bytes = reader.file_size();
        let _file_size_mb = file_size_bytes as f64 / 1_048_576.0;
        let source_has_header = self
            .csv_config
            .as_ref()
            .is_none_or(|config| config.has_header);

        // Only preflight the full source when a consumer needs its row count.
        // Plain row/byte caps retain their bounded profiling read.
        let estimated_data_rows =
            if self.stop_condition.needs_row_count() || self.progress_sink.is_active() {
                let total = reader.estimate_csv_record_count(self.csv_config.as_ref())?;
                Some(if source_has_header {
                    total.saturating_sub(1)
                } else {
                    total
                })
            } else {
                None
            };

        // Calculate optimal chunk size based on memory limit and file size
        let chunk_size_bytes = self.calculate_optimal_chunk_size(file_size_bytes);

        // Initialize streaming statistics collection
        let mut column_stats = StreamingColumnCollection::memory_limit(self.memory.limit_mb)
            .with_duplicate_rows_exact_limit(self.options.duplicate_rows_exact_limit())
            .with_null_values(self.options.null_values().clone())
            .with_unique_count_exact_limits(self.options.unique_count_exact_limits())
            .with_unique_keys(&self.options)
            .with_timeliness(&self.options);
        if selective {
            column_stats = column_stats.with_metric_packs(&self.options);
        }

        let mut progress_tracker =
            ProgressTracker::new(self.progress_sink.clone(), self.progress_interval);

        // Initialize stop condition evaluator
        let mut stop_eval = StopEvaluator::new(self.stop_condition.clone());
        if let Some(total) = estimated_data_rows {
            stop_eval.set_estimated_total(total as u64);
        }
        let mut schema_tracker = SchemaStabilityTracker::from_condition(&self.stop_condition);

        progress_tracker.emit_started(estimated_data_rows, Some(file_size_bytes));

        // Built before the first read: an unusable strategy must fail before
        // the source is touched, not after a partial profile exists.
        let mut sampler = RowSampler::new(&self.sampling_strategy)?;

        let mut memory_sampler = PeakMemorySampler::new();
        let mut headers = None;
        let mut analyzed_rows = 0;
        let mut ragged_rows = 0;
        // Data records read so far, refused or not, to place a refusal.
        let mut records_read = 0usize;
        // The chunk reader leaves `flexible` at the csv crate default, strict,
        // when no config is set, so the header-width check below does too.
        let strict = self
            .csv_config
            .as_ref()
            .is_none_or(|config| !config.flexible);
        let mut offset = 0u64;
        // Start of the last chunk read. Chunks start at record boundaries, so
        // the quote check at the end only needs to scan from here.
        let mut last_chunk_offset = 0u64;
        let mut source_exhausted = true;
        let mut hasher = self.hashes_content().then(ContentHasher::new);
        let mut hashed_bytes = 0u64;

        // Extract the max_rows limit (if any) for per-row stop checking
        let row_limit = Self::extract_max_rows(&self.stop_condition);
        // A byte budget sizes each read to what is left of it, so the scan
        // stops at the first record boundary past it instead of at the end of
        // a chunk sized for throughput (~5% of the file). `max_bytes` is only
        // set when reaching it stops the scan, so a spent budget never leaves
        // one-record reads running.
        let byte_limit = self.stop_condition.max_bytes();

        // Process file in chunks using true streaming
        loop {
            let first_chunk = headers.is_none();
            let read_size = match byte_limit {
                Some(limit) => chunk_size_bytes.min(
                    usize::try_from(limit.saturating_sub(offset))
                        .unwrap_or(usize::MAX)
                        .max(1),
                ),
                None => chunk_size_bytes,
            };
            // A record strict parsing refuses ends the chunk, and is raised
            // below only if the row cap does not stop the scan first: a record
            // past the cap is not part of the profile, so it is not judged.
            let (chunk_headers, records, actual_bytes, ragged) = reader
                .read_csv_chunk_until_ragged(
                    offset,
                    read_size,
                    first_chunk && source_has_header,
                    self.csv_config.as_ref(),
                )?;

            if records.is_empty() && actual_bytes == 0 {
                break;
            }
            if let Some(ref mut hasher) = hasher {
                hasher.update(reader.chunk_bytes(offset, actual_bytes));
                hashed_bytes += actual_bytes as u64;
            }
            last_chunk_offset = offset;

            // Store headers from first chunk and initialize column collection
            if headers.is_none() && chunk_headers.is_some() {
                headers = chunk_headers;
                if let Some(ref h) = headers {
                    let names: Vec<String> = h.iter().map(|s| s.to_string()).collect();
                    // Reject duplicate headers before any per-column state is built:
                    // init_columns keys on name, so a repeat would otherwise merge
                    // two source columns into one profile with an inflated count.
                    dataprof_core::validate_unique_column_names(&names, "CSV header")?;
                    // The header fixes the schema, so a per-column null rule
                    // for an absent column fails before any row is profiled.
                    self.options.validate_null_values(&names)?;
                    column_stats.init_columns(&names);
                    progress_tracker.emit_schema(&names);
                }
            }
            if headers.is_none()
                && first_chunk
                && !source_has_header
                && let Some(first_record) = records.first()
            {
                let generated = csv::StringRecord::from(
                    (0..first_record.len())
                        .map(|index| format!("column_{index}"))
                        .collect::<Vec<_>>(),
                );
                let names: Vec<String> = generated.iter().map(str::to_string).collect();
                column_stats.init_columns(&names);
                progress_tracker.emit_schema(&names);
                headers = Some(generated);
            }

            // Process this chunk incrementally
            let mut hit_row_limit = false;
            // Rows of this chunk read before the row cap stopped the scan.
            let mut rows_read_before_cap = 0;
            if let Some(ref header_record) = headers {
                let header_names: Vec<String> =
                    header_record.iter().map(|s| s.to_string()).collect();

                for (row_idx, record) in records.iter().enumerate() {
                    // A cap of zero rows is met before any row is read. The
                    // check below runs after a row is processed, which is right
                    // for every positive cap but would let `max_rows(0)` return
                    // one row — a cap the caller set and the report then claims
                    // to have honoured.
                    if row_limit == Some(0) {
                        hit_row_limit = true;
                        source_exhausted = false;
                        // No rows were consumed, but this chunk was read off
                        // disk to discover that. Reporting zero bytes here would
                        // contradict `source_exhausted: false` — a scan that
                        // stopped early having read nothing at all.
                        stop_eval.update(0, actual_bytes as u64, 0.0);
                        break;
                    }

                    records_read += 1;

                    // A record whose field count differs from the header is a
                    // structural violation. It is still recovered below (padded
                    // or truncated to header width), but must not vanish from
                    // the report — counted here, before sampling, so the signal
                    // reflects every row read rather than only sampled ones.
                    if record.len() != header_names.len() {
                        // Strict parsing in the chunk reader compares a record
                        // with the previous one of the same chunk, so a chunk's
                        // first record is compared with nothing. The header
                        // width is the rule on every chunk (#1202). A record
                        // reached here is inside the row cap.
                        if strict {
                            return Err(ragged_record_error(
                                records_read,
                                offset + record.position().map_or(0, |pos| pos.byte()),
                                record.len(),
                                header_names.len(),
                            ));
                        }
                        ragged_rows += 1;
                    }

                    if !sampler.accept() {
                        continue;
                    }

                    if sampler.is_buffered() {
                        // A fixed-size sample is not final until the source ends,
                        // so the row is held rather than folded in; statistics are
                        // built from the surviving sample after the loop. Keep
                        // short rows unpadded so trailing fields stay structurally
                        // absent rather than turning into explicit empty strings.
                        let values: Vec<String> = record
                            .iter()
                            .take(header_names.len())
                            .map(str::to_string)
                            .collect();
                        sampler.offer(values);
                    } else {
                        // Process record incrementally without padding short rows
                        // to `""`; trailing columns past `record.len()` are
                        // structurally absent.
                        column_stats.process_ingested_record(
                            &header_names,
                            record
                                .iter()
                                .take(header_names.len())
                                .map(IngestedCell::present_text),
                        );
                        analyzed_rows += 1;
                    }

                    // Per-row stop check for MaxRows to avoid chunk-boundary
                    // overshoot, counting the rows the sampler says the cap
                    // bounds, as the chunk-level check below does.
                    if let Some(limit) = row_limit
                        && sampler.rows_against_cap() as u64 >= limit
                    {
                        hit_row_limit = true;
                        rows_read_before_cap = row_idx + 1;

                        // Reaching the cap is only truncation if a row actually
                        // remains. A file holding exactly `limit` rows was read in
                        // full, and must not report a truncation reason.
                        // A refused record is a row as well, past the cap,
                        // and so is the next chunk's, refused or not.
                        let more_rows_remain = row_idx + 1 < records.len() || ragged.is_some() || {
                            let (_, next_records, next_bytes, _) = reader
                                .read_csv_chunk_until_ragged(
                                    offset + actual_bytes as u64,
                                    chunk_size_bytes,
                                    false,
                                    self.csv_config.as_ref(),
                                )?;
                            !(next_records.is_empty() && next_bytes == 0)
                        };

                        if more_rows_remain {
                            source_exhausted = false;
                            stop_eval.set_rows_against_cap(sampler.rows_against_cap() as u64);
                            stop_eval.update((row_idx + 1) as u64, actual_bytes as u64, 0.0);
                        }
                        break;
                    }
                }
            }

            if !hit_row_limit && let Some(error) = ragged {
                if row_limit != Some(0) {
                    // The chunk reader numbers records and bytes from the
                    // chunk's start and compares with the previous record. The
                    // loop above already refused any record of this chunk off
                    // the header width, so the refused one is the next record
                    // and differs from the header too.
                    let unequal = error
                        .downcast_ref::<csv::Error>()
                        .map(csv::Error::kind)
                        .zip(headers.as_ref());
                    return Err(match unequal {
                        Some((csv::ErrorKind::UnequalLengths { pos, len, .. }, header)) => {
                            ragged_record_error(
                                records_read + 1,
                                offset + pos.as_ref().map_or(0, csv::Position::byte),
                                *len as usize,
                                header.len(),
                            )
                        }
                        _ => error.into(),
                    });
                }
                // The refused record was the chunk's first, so the zero-row
                // check above never ran. A cap of zero is met before it.
                hit_row_limit = true;
                source_exhausted = false;
                stop_eval.update(0, actual_bytes as u64, 0.0);
            }

            // Sample after processing, while the chunk buffer and the stats it
            // grew are both resident, so per-chunk allocation spikes count
            // toward the peak.
            memory_sampler.sample();

            if hit_row_limit {
                // The rows read from the chunk the cap stopped in still count,
                // so the `Finished` total matches `rows_processed`.
                if rows_read_before_cap > 0 {
                    progress_tracker.emit_chunk(
                        rows_read_before_cap,
                        actual_bytes as u64,
                        estimated_data_rows,
                    );
                }
                break;
            }

            offset += actual_bytes as u64;

            // Update progress
            progress_tracker.emit_chunk(records.len(), actual_bytes as u64, estimated_data_rows);

            // Check memory pressure and reduce if needed
            if selective && column_stats.skipped_work_may_affect_budget() {
                drop(records);
                drop(column_stats);
                return self.scan_file(file_path, reader, start, false);
            }
            if column_stats.is_memory_pressure() {
                column_stats.reduce_memory_usage();
            }

            // Evaluate stop condition (chunk-level for non-MaxRows conditions)
            let memory_fraction = if self.memory.limit_mb > 0 {
                column_stats.memory_usage_bytes() as f64
                    / (self.memory.limit_mb * 1024 * 1024) as f64
            } else {
                0.0
            };

            // A condition that fires on the chunk which also finished the file
            // has not truncated anything: the whole source was read. Reporting
            // it as partial would make an exhaustive profile indistinguishable
            // from a bounded one, which is what this metadata exists to answer.
            let reached_eof = offset >= file_size_bytes;

            // Schema stability is a leaf of the composed stop condition.
            if let Some(ref mut tracker) = schema_tracker {
                let fingerprint = column_stats.column_type_fingerprint();
                tracker.update(fingerprint, records.len() as u64);
                stop_eval.set_schema_stable_rows(tracker.consecutive_stable_rows());
            }
            // The rows read feed the read fraction; a row cap counts what the
            // per-row check counts, so a chunk of read but unkept rows cannot
            // fire it early.
            stop_eval.set_rows_against_cap(sampler.rows_against_cap() as u64);
            if stop_eval.update(records.len() as u64, actual_bytes as u64, memory_fraction) {
                source_exhausted = reached_eof;
                break;
            }

            // Break if we've consumed the entire file
            if offset >= file_size_bytes {
                break;
            }
        }

        // A fixed-size sample is only final once reading stops, so its rows are
        // folded in here. Doing it earlier would let a row that is later evicted
        // leave its values in statistics that cannot be retracted.
        if sampler.is_buffered() {
            let sample = sampler.take_sample();
            if let Some(ref header_record) = headers {
                let header_names: Vec<String> =
                    header_record.iter().map(|s| s.to_string()).collect();
                for values in sample {
                    column_stats.process_ingested_record(
                        &header_names,
                        values.iter().map(|value| IngestedCell::present_text(value)),
                    );
                    analyzed_rows += 1;
                }
            }
        }

        memory_sampler.sample_now();
        progress_tracker.emit_finished(!source_exhausted);

        let options = &self.options;

        if let Some(indices) = options.column_indices(&column_stats.column_names())? {
            let available = column_stats.column_names();
            let selected = indices
                .into_iter()
                .map(|index| available[index].clone())
                .collect::<Vec<_>>();
            column_stats.retain_columns(&selected);
        }

        // An unclosed quote swallows the rest of the file into the last record,
        // so only a scan that read the whole file has seen it.
        let unterminated_quote = source_exhausted
            .then(|| reader.ends_inside_quotes(last_chunk_offset, self.csv_config.as_ref()));
        if unterminated_quote == Some(true)
            && self
                .csv_config
                .as_ref()
                .is_some_and(|config| !config.flexible)
        {
            return Err(dataprof_csv::unterminated_quote_error());
        }

        // Convert streaming statistics to column profiles
        let effective_packs = options.effective_metric_packs();
        let packs = effective_packs.as_deref();
        let skip_stats = !MetricPack::include_statistics(packs);
        let skip_patterns = !MetricPack::include_patterns(packs);
        let column_profiles = profile_builder::profiles_from_streaming_with_hints(
            &column_stats,
            skip_stats,
            skip_patterns,
            options.locale(),
            options.semantic_hints(),
        );

        let scan_time_ms = start.elapsed().as_millis();
        let num_columns = column_profiles.len();

        let bytes_consumed = if source_exhausted {
            file_size_bytes
        } else {
            stop_eval.bytes_consumed()
        };

        let mut execution = ExecutionMetadata::new(analyzed_rows, num_columns, scan_time_ms)
            .with_engine("incremental")
            .with_bytes_consumed(bytes_consumed)
            .with_ragged_row_count(ragged_rows);
        if let Some(ended_inside_quotes) = unterminated_quote {
            execution = execution.with_unterminated_quote(ended_inside_quotes);
        }

        if let Some(peak_mb) = memory_sampler.peak_mb() {
            execution = execution.with_memory_peak_mb(peak_mb);
        }

        // Apply the truncation reason — but only when something was actually
        // left unread. A condition satisfied by the last chunk of a fully read
        // file is not a truncation.
        if !source_exhausted && let Some(reason) = stop_eval.truncation_reason() {
            execution = execution.with_truncation(reason);
        }

        // Sampling is reported against the rows the sampler actually saw, so
        // the ratio answers "how much of what was read did the profile cover?"
        // A strategy that happened to keep every row is not sampling.
        let rows_seen = sampler.iterated_rows();
        if analyzed_rows < rows_seen && rows_seen > 0 {
            execution = execution.with_sampling(analyzed_rows as f64 / rows_seen as f64);
        }

        if !source_exhausted {
            execution = execution.with_source_exhausted(false);
        }

        let mut assembler = ReportAssembler::new(
            DataSource::File {
                path: file_path.display().to_string(),
                format: FileFormat::Csv,
                size_bytes: file_size_bytes,
                modified_at: reader.modified_at().map(str::to_string),
                parquet_metadata: None,
                csv_metadata: None,
            },
            execution,
        )
        .columns(column_profiles);

        if !MetricPack::include_quality(packs) {
            assembler = assembler.record_analysis_settings(options).skip_quality();
        } else {
            assembler = assembler
                .with_quality_data(profile_builder::quality_check_samples(&column_stats))
                .with_lexical_tallies(column_stats.lexical_tallies())
                .with_timeliness_tallies(column_stats.timeliness_tallies())
                .with_row_duplicates(column_stats.row_duplicate_summary())
                .with_composite_keys(column_stats.composite_key_summaries()?)
                .with_row_completeness(column_stats.row_completeness_summary())
                .with_analysis_options(options);
        }
        if source_exhausted
            && hashed_bytes == file_size_bytes
            && let Some(hasher) = hasher
        {
            assembler = assembler
                .with_source_identity(SourceIdentity::with_content_sha256(hasher.finalize_hex()));
        }

        Ok((assembler.build(), column_stats))
    }

    /// Extract a top-level `MaxRows` limit from the stop condition (including
    /// inside `Any` composites) so we can check it per-row instead of per-chunk.
    fn extract_max_rows(condition: &StopCondition) -> Option<u64> {
        condition.max_rows()
    }

    /// Resolve the per-chunk read size in bytes.
    ///
    /// An explicitly configured size is honored as given: it is a resource
    /// control, so silently substituting a computed size would make the option
    /// a no-op. Only `Adaptive` derives a size from the memory limit and the
    /// file.
    fn calculate_optimal_chunk_size(&self, file_size: u64) -> usize {
        match self.chunk_size {
            ChunkSize::Fixed(bytes) => return bytes.max(1),
            ChunkSize::Custom(f) => return f(file_size).max(1),
            ChunkSize::Adaptive => {}
        }

        let max_memory_bytes = self.memory.limit_mb * 1024 * 1024;

        // Reserve memory for statistics (estimate)
        let reserved_for_stats = max_memory_bytes / 4;
        let available_for_chunks = max_memory_bytes - reserved_for_stats;

        // Calculate chunk size (ensure minimum size)
        let chunk_size = available_for_chunks.max(64 * 1024); // At least 64KB

        // Don't make chunks larger than 5% of file size for better progress tracking
        let max_chunk_from_file = (file_size / 20).max(64 * 1024) as usize;

        chunk_size.min(max_chunk_from_file)
    }
}

/// The refusal of a record whose field count differs from the header's under
/// strict parsing. `record` counts data records from 1 and `byte` is the
/// record's offset in the file.
fn ragged_record_error(
    record: usize,
    byte: u64,
    fields: usize,
    header_fields: usize,
) -> DataProfilerError {
    DataProfilerError::csv_structure(
        format!(
            "CSV error: data record {record} (byte {byte}): found record with {fields} fields, \
             but the header has {header_fields} fields"
        ),
        "Set csv_flexible=true to recover ragged rows; every recovered row is reported in \
         execution.ragged_row_count.",
    )
}

impl Default for IncrementalProfiler {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use dataprof_core::{ColumnStats, DataType, ProgressEvent, TruncationReason};
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    use tempfile::NamedTempFile;

    #[test]
    fn test_incremental_profiler() -> Result<()> {
        // Create a test CSV file
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,salary")?;
        for i in 1..=1000 {
            writeln!(temp_file, "Person{},{},{}", i, 20 + i % 40, 30000 + i * 10)?;
        }
        temp_file.flush()?;

        // Test incremental profiler
        let profiler = IncrementalProfiler::new().memory_limit_mb(10); // Very small memory limit to test streaming

        let report = profiler.analyze_file(temp_file.path())?;

        assert_eq!(report.column_profiles.len(), 3);

        // Find age column and verify it's detected as integer
        let age_column = report
            .column_profiles
            .iter()
            .find(|p| p.name == "age")
            .expect("Age column should exist");

        assert_eq!(age_column.data_type, DataType::Integer);
        assert_eq!(age_column.total_count, 1000);

        // Verify advanced numeric stats are computed
        match &age_column.stats {
            ColumnStats::Numeric(n) => {
                assert!(n.std_dev.unwrap() > 0.0, "std_dev should be positive");
                assert!(n.median.is_some(), "median should be computed");
                assert!(n.skewness.is_some(), "skewness should be computed");
                assert!(n.kurtosis.is_some(), "kurtosis should be computed");
                assert!(
                    n.coefficient_of_variation.is_some(),
                    "CV should be computed"
                );
            }
            _ => panic!("Expected Numeric stats for age column"),
        }

        Ok(())
    }

    #[test]
    fn test_memory_efficient_processing() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id,value")?;

        // Create a file with many unique values to test memory limits
        for i in 1..=5000 {
            writeln!(temp_file, "{},unique_value_{}", i, i)?;
        }
        temp_file.flush()?;

        let profiler = IncrementalProfiler::new().memory_limit_mb(5); // Small memory limit

        let report = profiler.analyze_file(temp_file.path())?;
        assert_eq!(report.column_profiles.len(), 2);

        Ok(())
    }

    /// A headerless file takes its width from the first record, and a later
    /// chunk's first record is held to it under strict parsing, with no config
    /// as with a strict one (#1202). A ragged record after a well-formed one in
    /// a later chunk, which the chunk reader refuses, is placed in the file the
    /// same way, not in its chunk.
    #[test]
    fn strict_parsing_refuses_a_ragged_record_that_starts_a_chunk() -> Result<()> {
        let mut headerless = NamedTempFile::new()?;
        write!(headerless, "1,Alice,Rome\n2,Bob\n3,Carl,Milan\n")?;
        headerless.flush()?;
        let mut with_header = NamedTempFile::new()?;
        write!(with_header, "id,name,city\n1,Alice,Rome\n2,Bob\n")?;
        with_header.flush()?;
        // 30-byte chunks: the header and record 1, then records 2 and 3.
        let mut mid_chunk = NamedTempFile::new()?;
        write!(
            mid_chunk,
            "id,name,city\n1,Alice,Rome\n2,Alice,Rome\n3,Bob\n4,Carl,Rome\n"
        )?;
        mid_chunk.flush()?;

        let routes = [
            (
                "headerless, strict config",
                headerless.path(),
                Some(CsvParserConfig::strict().has_header(false)),
                1,
                "data record 2 (byte 13): found record with 2 fields, but the header has 3",
            ),
            (
                "header, no config",
                with_header.path(),
                None,
                1,
                "data record 2 (byte 26): found record with 2 fields, but the header has 3",
            ),
            (
                "ragged record after a well-formed one, later chunk",
                mid_chunk.path(),
                Some(CsvParserConfig::strict()),
                30,
                "data record 3 (byte 39): found record with 2 fields, but the header has 3",
            ),
        ];
        let mut wrong = Vec::new();
        for (route, path, config, chunk_size, expected) in routes {
            let mut profiler = IncrementalProfiler::new().chunk_size(ChunkSize::Fixed(chunk_size));
            if let Some(config) = config {
                profiler = profiler.csv_config(config);
            }
            match profiler.analyze_file(path) {
                Err(error)
                    if error.to_string().contains(expected)
                        && error.to_string().contains("Set csv_flexible=true") => {}
                Err(error) => wrong.push(format!("{route}: {error}")),
                Ok(report) => wrong.push(format!(
                    "{route}: profiled {} rows",
                    report.execution.rows_processed
                )),
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }

    #[test]
    fn headerless_csv_keeps_the_first_record_and_generates_column_names() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        write!(temp_file, "1,Alice\n2,Bob")?;
        temp_file.flush()?;

        let estimated_rows = Arc::new(Mutex::new(None));
        let captured_estimate = Arc::clone(&estimated_rows);
        let progress = ProgressSink::Callback(Arc::new(move |event| {
            if let ProgressEvent::Started {
                estimated_total_rows,
                ..
            } = event
            {
                *captured_estimate.lock().expect("progress estimate lock") = estimated_total_rows;
            }
        }));
        let report = IncrementalProfiler::new()
            .chunk_size(ChunkSize::Fixed(1))
            .csv_config(CsvParserConfig::default().has_header(false))
            .progress(progress, Duration::ZERO)
            .analyze_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.ragged_row_count, Some(0));
        assert_eq!(
            *estimated_rows.lock().expect("progress estimate lock"),
            Some(2)
        );
        assert_eq!(
            report
                .column_profiles
                .iter()
                .map(|column| (column.name.as_str(), column.total_count))
                .collect::<Vec<_>>(),
            [("column_0", 2), ("column_1", 2)]
        );
        Ok(())
    }

    #[test]
    fn logical_csv_records_drive_the_progress_estimate() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        write!(temp_file, "id,bio\r1,\"hello\nworld\"\r2,plain")?;
        temp_file.flush()?;

        let estimated_rows = Arc::new(Mutex::new(None));
        let captured_estimate = Arc::clone(&estimated_rows);
        let progress = ProgressSink::Callback(Arc::new(move |event| {
            if let ProgressEvent::Started {
                estimated_total_rows,
                ..
            } = event
            {
                *captured_estimate.lock().expect("progress estimate lock") = estimated_total_rows;
            }
        }));

        let report = IncrementalProfiler::new()
            .chunk_size(ChunkSize::Fixed(1))
            .progress(progress, Duration::ZERO)
            .analyze_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(
            *estimated_rows.lock().expect("progress estimate lock"),
            Some(2)
        );
        Ok(())
    }

    fn finished_total_rows(
        profiler: IncrementalProfiler,
        path: &std::path::Path,
    ) -> Result<(usize, Option<usize>)> {
        let finished = Arc::new(Mutex::new(None));
        let captured = Arc::clone(&finished);
        let progress = ProgressSink::Callback(Arc::new(move |event| {
            if let ProgressEvent::Finished { total_rows, .. } = event {
                *captured.lock().expect("finished lock") = Some(total_rows);
            }
        }));
        let report = profiler
            .progress(progress, Duration::ZERO)
            .analyze_file(path)?;
        let total = *finished.lock().expect("finished lock");
        Ok((report.execution.rows_processed, total))
    }

    #[test]
    fn finished_event_counts_the_rows_of_the_chunk_the_row_cap_stops_in() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id,value")?;
        for i in 0..1000 {
            writeln!(temp_file, "{i},value_{i}")?;
        }
        temp_file.flush()?;

        // 1 KiB chunks hold about 70 rows, so a cap of 150 lands inside the
        // third chunk rather than on a chunk boundary.
        let profiler = IncrementalProfiler::new()
            .chunk_size(ChunkSize::Fixed(1024))
            .stop_condition(StopCondition::MaxRows(150));
        let (rows_processed, finished) = finished_total_rows(profiler, temp_file.path())?;

        assert_eq!(rows_processed, 150);
        assert_eq!(finished, Some(150));
        Ok(())
    }

    #[test]
    fn finished_event_matches_rows_processed_without_a_cap() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id,value")?;
        for i in 0..1000 {
            writeln!(temp_file, "{i},value_{i}")?;
        }
        temp_file.flush()?;

        let profiler = IncrementalProfiler::new().chunk_size(ChunkSize::Fixed(1024));
        let (rows_processed, finished) = finished_total_rows(profiler, temp_file.path())?;

        assert_eq!(rows_processed, 1000);
        assert_eq!(finished, Some(1000));
        Ok(())
    }

    #[test]
    fn leading_blank_lines_do_not_replace_the_csv_header() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        write!(temp_file, "\nalpha,beta\n1,2")?;
        temp_file.flush()?;

        let report = IncrementalProfiler::new()
            .chunk_size(ChunkSize::Fixed(1))
            .analyze_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(
            report
                .column_profiles
                .iter()
                .map(|column| (column.name.as_str(), column.total_count))
                .collect::<Vec<_>>(),
            [("alpha", 1), ("beta", 1)]
        );
        Ok(())
    }

    #[test]
    fn test_memory_peak_is_populated() -> Result<()> {
        // Regression for #419: memory_peak_mb was declared but never set,
        // so every report shipped null for a headline instrumentation field.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id,value")?;
        for i in 1..=100 {
            writeln!(temp_file, "{},val_{}", i, i)?;
        }
        temp_file.flush()?;

        let report = IncrementalProfiler::new().analyze_file(temp_file.path())?;

        let peak = report
            .execution
            .memory_peak_mb
            .expect("incremental engine must report peak memory");
        assert!(peak > 0.0, "peak memory must be positive, got {peak}");

        Ok(())
    }

    #[test]
    fn test_early_stop_max_rows() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id,value")?;
        for i in 1..=5000 {
            writeln!(temp_file, "{},val_{}", i, i)?;
        }
        temp_file.flush()?;

        let profiler = IncrementalProfiler::new()
            .memory_limit_mb(10)
            .stop_condition(StopCondition::MaxRows(100));

        let report = profiler.analyze_file(temp_file.path())?;

        // Should have stopped early (chunk granularity — may exceed 100 slightly)
        assert!(
            report.execution.rows_processed < 5000,
            "Should stop before processing all 5000 rows, got {}",
            report.execution.rows_processed
        );
        assert!(!report.execution.source_exhausted);
        assert!(matches!(
            report.execution.truncation_reason,
            Some(TruncationReason::MaxRows(100))
        ));

        Ok(())
    }

    #[test]
    fn a_byte_budget_stops_within_one_record_of_the_limit() -> Result<()> {
        // 200,000 variable-length records, ~4 MB: the adaptive chunk for a file
        // this size is far larger than the budget, which is what let the scan
        // run a whole chunk past it. Varying lengths keep a budget from
        // landing on a record boundary by construction.
        let lines: Vec<String> = std::iter::once(
            "id,value,note
"
            .to_string(),
        )
        .chain((0..200_000).map(|i| {
            format!(
                "{i},{},{}
",
                i * 7,
                "x".repeat(i % 13)
            )
        }))
        .collect();
        let mut temp_file = NamedTempFile::new()?;
        temp_file.write_all(lines.concat().as_bytes())?;
        temp_file.flush()?;

        for budget in [1_000u64, 4_321, 100_000] {
            // The first record boundary at or past the budget, counting the
            // header as the engine does: the exact place the scan must stop.
            let expected = lines
                .iter()
                .scan(0u64, |end, line| {
                    *end += line.len() as u64;
                    Some(*end)
                })
                .find(|&end| end >= budget)
                .expect("the file is larger than every budget");
            let report = IncrementalProfiler::new()
                .stop_condition(StopCondition::MaxBytes(budget))
                .analyze_file(temp_file.path())?;
            let consumed = report
                .execution
                .bytes_consumed
                .expect("the incremental engine records bytes consumed");
            assert_eq!(consumed, expected, "budget {budget}");
            assert!(matches!(
                report.execution.truncation_reason,
                Some(TruncationReason::MaxBytes(b)) if b == budget
            ));
        }
        Ok(())
    }

    #[test]
    fn test_stop_condition_never_processes_all() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id,value")?;
        for i in 1..=500 {
            writeln!(temp_file, "{},val_{}", i, i)?;
        }
        temp_file.flush()?;

        let profiler = IncrementalProfiler::new()
            .memory_limit_mb(10)
            .stop_condition(StopCondition::Never);

        let report = profiler.analyze_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 500);
        assert!(report.execution.truncation_reason.is_none());

        Ok(())
    }

    #[test]
    fn explicit_csv_blank_stays_distinct_from_short_row_padding() -> Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        // Row 1 has an explicit empty field in `b`; row 2 is short and lacks `b`.
        write!(temp_file, "a,b\n1,\n2\n3,ok\n")?;
        temp_file.flush()?;

        for (label, strategy) in [
            ("streaming", SamplingStrategy::None),
            (
                "buffered_reservoir",
                SamplingStrategy::Reservoir { size: 10 },
            ),
        ] {
            let (report, stats) = IncrementalProfiler::new()
                .csv_config(CsvParserConfig {
                    flexible: true,
                    ..CsvParserConfig::default()
                })
                .sampling(strategy)
                .analyze_file_with_stats(temp_file.path())?;

            let b = stats.get_column_stats("b").expect("column b");
            assert_eq!(b.count, 3, "{label}");
            assert_eq!(b.missing_count(), 1, "{label}: only short row is missing");
            assert_eq!(
                b.present_count(),
                2,
                "{label}: explicit blank and 'ok' are present"
            );
            assert_eq!(b.null_count, 2, "{label}: default null_count unchanged");

            let typed = stats
                .typed_row_completeness_summary()
                .expect("typed completeness");
            assert_eq!((typed.complete_rows, typed.rows_checked), (2, 3), "{label}");

            let profile_b = report
                .column_profiles
                .iter()
                .find(|c| c.name == "b")
                .expect("profile b");
            assert_eq!(
                (profile_b.total_count, profile_b.null_count),
                (3, 2),
                "{label}"
            );
            assert_eq!(report.execution.ragged_row_count, Some(1), "{label}");
        }

        Ok(())
    }
}
