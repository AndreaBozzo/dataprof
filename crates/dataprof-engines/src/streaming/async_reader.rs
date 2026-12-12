use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;

use dataprof_core::ingested::{CellTag, IngestedCell};
use dataprof_core::{
    AnalysisOptions, ChunkSize, CsvSourceMetadata, DataProfilerError, DataSource,
    ExecutionMetadata, FileFormat, JsonErrorPolicy, Locale, MetricPack, ProgressSink,
    QualityDimension, RowSampler, SamplingStrategy, SchemaStabilityTracker, SemanticHints,
    StopCondition, StopEvaluator, TruncationReason, content_digest::HashingReader,
};
use dataprof_runtime::{
    ProfileReport, ReportAssembler, SourceIdentity, StreamingColumnCollection, profile_builder,
};

use dataprof_json::record::{
    JsonRecord, drain_to_end, json_document_error, json_value_cell, json_value_kind,
    malformed_array_error, malformed_jsonl_record_error, non_object_record_error, object_record,
    read_json_record, read_jsonl_line, rest_is_white_space, skip_leading_white_space,
    wide_integer_record_error,
};

use super::async_source::AsyncDataSource;
use crate::progress_tracker::ProgressTracker;

/// A chunk of parsed records sent through the bounded channel.
struct ParsedChunk {
    /// Rows of field values (each inner Vec is one row).
    records: Vec<Vec<String>>,
    /// Per row of `records`, compact 1-byte source presence and kind tags for
    /// JSON rows (carrying `Null`, `Absent`, `Container`, and scalar kinds).
    /// Empty for header chunks and for CSV, where every parsed element of a
    /// row is present text and any trailing field up to header width is absent.
    cell_tags: Vec<Vec<CellTag>>,
    /// Source bytes read since the previous chunk, up to the end of this one's
    /// last record or past it to the end of the source. The chunks sum to
    /// `bytes_consumed` and feed progress and the byte budget.
    bytes_read: u64,
    /// Columns the reader registered since the previous chunk, appended to
    /// the header's in order. A JSON key can first appear in any record, so
    /// the schema grows; each row covers the columns known when it was read,
    /// a prefix of the schema. Always empty for CSV, whose header is fixed.
    new_columns: Vec<String>,
    /// The JSON reader stopped at the row cap with a record left unread, which
    /// it did not decode. Such a chunk is the last one and holds no records.
    past_cap: bool,
    /// The reader read its source to the end before sending this chunk, which
    /// is the last one. A stop condition met on it leaves nothing unread, so
    /// it is not a truncation, with or without a size hint (#1223).
    at_end: bool,
    /// Records the reader could not turn into rows, and faults in a JSON
    /// document's grammar, each at its place among `records`. The processor
    /// judges one only if the row cap has not stopped it first: a record past
    /// the cap is not part of the profile, so it is neither counted nor refused
    /// (#757, #1206). The reader parses ahead of the cap, so it cannot judge.
    faults: Vec<ReadFault>,
}

/// The faults of the chunk the JSON reader is building.
///
/// Consecutive tolerated faults of one kind at one position are held as one
/// entry with a count, so a run of malformed records between two rows costs
/// one entry, as the counter this replaced cost one number.
#[derive(Default)]
struct FaultBuffer(Vec<ReadFault>);

impl FaultBuffer {
    fn push(&mut self, fault: ReadFault) {
        if fault.refusal.is_none()
            && let Some(last) = self.0.last_mut()
            && last.refusal.is_none()
            && last.position == fault.position
            && last.kind == fault.kind
        {
            last.count += fault.count;
            return;
        }
        self.0.push(fault);
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn take(&mut self) -> Vec<ReadFault> {
        std::mem::take(&mut self.0)
    }
}

/// Whether a chunk read only to look past where the processor stopped holds a
/// row, judging on the way the grammar faults ahead of its first row: they
/// follow the last row read, so they are reached, as within a chunk. Faults
/// past them are not.
///
/// A chunk that holds no row is the rest of the source, so its bytes are added
/// to `total_bytes` and to progress: they were read, and a complete scan counts
/// them (#1223).
fn judge_lookahead(
    next: ParsedChunk,
    malformed_records: &mut usize,
    total_bytes: &mut u64,
    progress_tracker: &mut ProgressTracker,
) -> Result<bool, DataProfilerError> {
    for fault in next.faults {
        if fault.position > 0 || fault.kind == FaultKind::Record {
            return Ok(true);
        }
        match fault.refusal {
            Some(error) => return Err(error),
            None => *malformed_records += fault.count,
        }
    }
    let holds_row = !next.records.is_empty() || next.past_cap;
    if !holds_row {
        *total_bytes += next.bytes_read;
        progress_tracker.emit_chunk(0, next.bytes_read, None);
    }
    Ok(holds_row)
}

/// A record that yields no row, or a fault in a JSON document's grammar.
struct ReadFault {
    /// How many of the chunk's rows precede it.
    position: usize,
    kind: FaultKind,
    /// How many faults this entry stands for: consecutive tolerated faults of
    /// one kind at one position are held as one (see [`FaultBuffer`]).
    count: usize,
    /// The error strict parsing raises for it; `None` under a tolerant policy,
    /// which counts it in `error_count` instead. The reader stops at the first
    /// fault it refuses, so that fault is the chunk's last and the chunk is the
    /// last one.
    refusal: Option<DataProfilerError>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FaultKind {
    /// Takes the place of a record: a malformed JSONL line or array element, a
    /// value that is not an object, a ragged CSV record. One past the cap is a
    /// row past it, so it is not judged.
    Record,
    /// Follows the last record before the next one starts: a missing `]`, a
    /// bad separator, content after the array. Judged at the cap as well, as
    /// the reader that stops at the cap judges it before looking for a value.
    Grammar,
}

impl ReadFault {
    /// Whether the processor reaches this fault, given how many of the chunk's
    /// rows it consumed and whether the cap stopped it inside the chunk.
    fn reached(&self, rows_consumed: usize, hit_row_limit: bool) -> bool {
        !hit_row_limit
            || match self.kind {
                FaultKind::Record => self.position < rows_consumed,
                FaultKind::Grammar => self.position <= rows_consumed,
            }
    }
}

/// Structural violations the blocking reader task observed while parsing.
///
/// Ragged CSV rows and malformed JSON records are counted by the processor
/// instead, over the rows it consumes: the reader runs ahead of the row cap,
/// so its count would include rows past it (#1203, #1206).
#[derive(Default)]
struct ReaderOutcome {
    /// Whether the CSV source ended inside a quoted field; `None` for JSON and
    /// for a scan that stopped before the end of its source.
    unterminated_quote: Option<bool>,
    /// The JSON array scanner stopped at an element it could not read past and
    /// left input after it unread, so the source was not exhausted (#1106).
    unread_after_fault: bool,
    /// The delimiter a CSV source was split on and how it was chosen; `None`
    /// for JSON.
    csv_metadata: Option<CsvSourceMetadata>,
    /// Lowercase hex SHA-256 of the raw stream bytes when content hashing was
    /// enabled and the reader observed EOF.
    content_sha256: Option<String>,
}

/// Fold one row into the statistics, the way the sync JSON scanner does.
///
/// A row covers the columns known when it was read: `registered` of
/// `headers`, or more when it is wider. A column a wider row covers first is
/// registered with every row folded before it as missing, as
/// [`StreamingColumnCollection::init_column_with_missing`] pads a key that
/// appears mid-stream, and the row is folded against the columns it covers.
/// A CSV row is never wider than its fixed header, so CSV keeps folding
/// against the whole header, padding a short ragged row.
fn fold_row(
    column_stats: &mut StreamingColumnCollection,
    container_counts: &mut HashMap<String, usize>,
    headers: &[String],
    registered: &mut usize,
    folded_rows: usize,
    values: Vec<String>,
    cell_tags: &[CellTag],
) {
    let width = values.len().min(headers.len()).max(*registered);
    column_stats.init_columns_with_missing(&headers[*registered..width], folded_rows);
    *registered = width;
    let covered = &headers[..width];
    count_containers(covered, cell_tags, container_counts);
    if cell_tags.is_empty() {
        column_stats.process_ingested_record(
            covered,
            values
                .iter()
                .take(width)
                .map(|value| IngestedCell::present_text(value)),
        );
    } else {
        column_stats.process_ingested_record(
            covered,
            values
                .iter()
                .zip(cell_tags)
                .take(width)
                .map(|(value, &tag)| tag.cell(value)),
        );
    }
}

/// Add one row's container fields to the per-column tally.
///
/// Tag positions index `headers`, the columns the row covers: a JSON row is
/// never wider than the schema known when it was read.
fn count_containers(headers: &[String], tags: &[CellTag], counts: &mut HashMap<String, usize>) {
    for (position, tag) in tags.iter().enumerate() {
        if tag.is_container() {
            *counts.entry(headers[position].clone()).or_default() += 1;
        }
    }
}

/// Counts the bytes a parser takes from the reader it wraps, by `read` or by
/// `consume`, so a chunk's byte count is the source bytes read up to its last
/// record rather than an estimate from what the record held (#1223).
///
/// The count is shared, so it stays readable once the reader is moved into a
/// chain or a decoder.
struct ConsumedBytes<R> {
    inner: R,
    consumed: std::rc::Rc<std::cell::Cell<u64>>,
}

impl<R> ConsumedBytes<R> {
    fn new(inner: R) -> (Self, std::rc::Rc<std::cell::Cell<u64>>) {
        let consumed = std::rc::Rc::new(std::cell::Cell::new(0));
        let reader = Self {
            inner,
            consumed: std::rc::Rc::clone(&consumed),
        };
        (reader, consumed)
    }

    fn add(&self, bytes: usize) {
        self.consumed.set(self.consumed.get() + bytes as u64);
    }
}

impl<R: std::io::Read> std::io::Read for ConsumedBytes<R> {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(output)?;
        self.add(read);
        Ok(read)
    }
}

impl<R: std::io::BufRead> std::io::BufRead for ConsumedBytes<R> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        self.inner.fill_buf()
    }

    fn consume(&mut self, amount: usize) {
        self.add(amount);
        self.inner.consume(amount);
    }
}

fn peek_non_whitespace<R: std::io::BufRead>(
    reader: &mut R,
) -> Result<(Option<u8>, usize), DataProfilerError> {
    let mut consumed = 0;
    loop {
        let whitespace_len = {
            let buf = reader.fill_buf().map_err(DataProfilerError::from)?;
            if buf.is_empty() {
                return Ok((None, consumed));
            }
            buf.iter()
                .take_while(|byte| byte.is_ascii_whitespace())
                .count()
        };
        if whitespace_len == 0 {
            let next = reader
                .fill_buf()
                .map_err(DataProfilerError::from)?
                .first()
                .copied();
            return Ok((next, consumed));
        }
        reader.consume(whitespace_len);
        consumed += whitespace_len;
    }
}

/// Async streaming profiler that accepts [`AsyncDataSource`] instead of file paths.
///
/// Uses a bounded channel between a blocking CSV reader task and an async
/// processing loop to provide natural backpressure: when the processor falls
/// behind, the reader pauses, which propagates TCP pressure back to the source.
///
/// # Architecture
///
/// ```text
/// AsyncDataSource ──► [spawn_blocking: csv::Reader] ──► bounded mpsc ──► [processor loop]
///                       SyncIoBridge + csv crate           capacity N      StreamingColumnCollection
///                       (RFC 4180 compliant)                               ──► ProfileReport
/// ```
pub struct AsyncStreamingProfiler {
    chunk_size: ChunkSize,
    sampling_strategy: SamplingStrategy,
    memory_limit_mb: usize,
    channel_capacity: usize,
    progress_sink: ProgressSink,
    progress_interval: Duration,
    stop_condition: StopCondition,
    options: AnalysisOptions,
    json_error_policy: JsonErrorPolicy,
    csv_flexible: bool,
    csv_delimiter: Option<u8>,
    content_digest: bool,
}

/// Bytes per chunk when [`ChunkSize::Adaptive`] is in effect. A stream has no
/// size to adapt to, so this is a fixed working-set target.
const DEFAULT_CHUNK_BYTES: usize = 512 * 1024;

impl AsyncStreamingProfiler {
    pub fn new() -> Self {
        Self {
            chunk_size: ChunkSize::default(),
            sampling_strategy: SamplingStrategy::None,
            memory_limit_mb: 256,
            channel_capacity: 4,
            progress_sink: ProgressSink::None,
            progress_interval: Duration::from_millis(500),
            stop_condition: StopCondition::Never,
            options: AnalysisOptions::default(),
            json_error_policy: JsonErrorPolicy::default(),
            csv_flexible: true,
            csv_delimiter: None,
            content_digest: false,
        }
    }

    /// Enable or disable in-pass SHA-256 content digest computation.
    ///
    /// Defaults to `false` so arbitrary streams, bytes, and HTTP responses do
    /// not record `source_identity.content_sha256`; local file routes enable it
    /// when configured.
    pub fn content_digest(mut self, enabled: bool) -> Self {
        self.content_digest = enabled;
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

    pub fn memory_limit_mb(mut self, limit: usize) -> Self {
        self.memory_limit_mb = limit;
        self
    }

    pub fn channel_capacity(mut self, capacity: usize) -> Self {
        self.channel_capacity = capacity.max(1);
        self
    }

    pub fn progress(mut self, sink: ProgressSink, interval: Duration) -> Self {
        self.progress_sink = sink;
        self.progress_interval = interval;
        self
    }

    pub fn stop_condition(mut self, condition: StopCondition) -> Self {
        self.stop_condition = condition;
        self
    }

    /// Set the whole analysis selection at once.
    ///
    /// Preferred over the individual setters: the async pipeline must apply the
    /// same selection the synchronous engines do, and passing it as one value is
    /// what keeps a new option from reaching only some of them.
    pub fn analysis_options(mut self, options: AnalysisOptions) -> Self {
        self.options = options;
        self
    }

    pub fn quality_dimensions(mut self, dims: Vec<QualityDimension>) -> Self {
        self.options = std::mem::take(&mut self.options).with_quality_dimensions(Some(dims));
        self
    }

    pub fn metric_packs(mut self, packs: Vec<MetricPack>) -> Self {
        self.options = std::mem::take(&mut self.options).with_metric_packs(Some(packs));
        self
    }

    /// Set the locale used to rank detected patterns.
    pub fn locale(mut self, locale: Locale) -> Self {
        self.options = std::mem::take(&mut self.options).with_locale(Some(locale));
        self
    }

    /// Fix the date timeliness measures against; unset, it reads today's.
    pub fn reference_date(mut self, date: chrono::NaiveDate) -> Self {
        self.options = std::mem::take(&mut self.options).with_reference_date(Some(date));
        self
    }

    /// Count duplicate rows exactly up to `limit` distinct rows (#1292).
    pub fn duplicate_rows_exact_limit(mut self, limit: usize) -> Self {
        self.options =
            std::mem::take(&mut self.options).with_duplicate_rows_exact_limit(Some(limit));
        self
    }

    /// Configure the null vocabulary before scanning.
    pub fn null_values(mut self, values: dataprof_core::NullValues) -> Self {
        self.options = self.options.with_null_values(values);
        self
    }

    pub fn semantic_hints(mut self, hints: SemanticHints) -> Self {
        self.options = std::mem::take(&mut self.options).with_semantic_hints(hints);
        self
    }

    /// Set how malformed JSON/JSONL records are handled (default: skip and count).
    pub fn json_error_policy(mut self, policy: JsonErrorPolicy) -> Self {
        self.json_error_policy = policy;
        self
    }

    /// Set how CSV records whose field count differs from the header are handled.
    ///
    /// `true` (default) recovers them — extra fields dropped, missing fields
    /// padded to null — and counts every one in
    /// [`ExecutionMetadata::ragged_row_count`], matching the incremental file
    /// path. `false` rejects the first such record with a CSV parsing error.
    pub fn csv_flexible(mut self, flexible: bool) -> Self {
        self.csv_flexible = flexible;
        self
    }

    /// Set the CSV field delimiter.
    ///
    /// When unset, it is detected from the head of the stream the same way the
    /// file path detects it, so a semicolon- or tab-separated source profiles
    /// identically over either transport.
    pub fn csv_delimiter(mut self, delimiter: u8) -> Self {
        self.csv_delimiter = Some(delimiter);
        self
    }

    /// Profile data from an async source, returning a [`ProfileReport`].
    ///
    /// Supports CSV, JSON, and JSONL formats. Parquet async support is tracked separately.
    pub async fn analyze_stream(
        &self,
        source: impl AsyncDataSource,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.options.null_values().validate()?;
        let source_info = source.source_info();
        let format = source_info.format.clone();
        let buffer_len = source.buffer_len();
        let http_identity = source.http_identity();

        match format {
            FileFormat::Csv | FileFormat::Json | FileFormat::Jsonl => {}
            _ => {
                return Err(DataProfilerError::streaming_with_suggestion(
                    format!(
                        "AsyncStreamingProfiler does not support {:?} format",
                        format
                    ),
                    format!(
                        "This profiler streams CSV, JSON and JSONL; \
                         profile {:?} with the synchronous profiler instead",
                        format
                    ),
                ));
            }
        }

        let start = std::time::Instant::now();
        let needs_total = self.stop_condition.needs_row_count() || self.progress_sink.is_active();
        let materialized = if format == FileFormat::Csv && needs_total {
            source.take_bytes()
        } else {
            Err(source)
        };
        let (reader, exact_total_rows) = match materialized {
            Ok(data) => {
                let delimiter = self.csv_delimiter;
                let (data, count) = tokio::task::spawn_blocking(move || {
                    let delimiter = match delimiter {
                        Some(delimiter) => delimiter,
                        None => dataprof_csv::detect_delimiter_with_head(&mut &data[..])?.0,
                    };
                    let count = Some(
                        dataprof_csv::row_count::csv_record_count(&data[..], delimiter, b'"')?
                            .saturating_sub(1),
                    );
                    Ok::<_, DataProfilerError>((data, count))
                })
                .await
                .map_err(|error| {
                    DataProfilerError::streaming_with_suggestion(
                        format!("Row counter task failed: {error}"),
                        "Retry profiling the source",
                    )
                })??;
                let reader: std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send + Unpin>> =
                    Box::pin(std::io::Cursor::new(data));
                (reader, count)
            }
            Err(source) => (source.into_async_read().await?, None),
        };

        let bytes_per_chunk = self.bytes_per_chunk();
        let (tx, rx) = mpsc::channel::<ParsedChunk>(self.channel_capacity);

        // Bridge the AsyncRead into a sync Read for parsing.
        let sync_reader = tokio_util::io::SyncIoBridge::new(reader);

        // Spawn the reader on a blocking thread — format determines the parser.
        // The task reports the structural violations it recovered from, so a
        // report can never describe a repaired scan as a clean one.
        let json_error_policy = self.json_error_policy;
        // The JSON reader stops at the row cap, as the file scanner does, so a
        // record past it is never decoded: under strict, one the caller did not
        // ask for raised its error. That takes a cap counting every row read,
        // which a systematic interval does not: it counts the rows it keeps.
        let sampler = RowSampler::<()>::for_rows(&self.sampling_strategy)?;
        let record_cap = self
            .stop_condition
            .max_rows()
            .filter(|_| sampler.is_noop() || sampler.is_buffered())
            .map(|cap| usize::try_from(cap).unwrap_or(usize::MAX));
        let byte_budget = self.stop_condition.max_bytes();
        let csv_flexible = self.csv_flexible;
        let csv_delimiter = self.csv_delimiter;
        let content_digest = self.content_digest;
        let reader_format = format.clone();
        let reader_handle = tokio::task::spawn_blocking(move || match reader_format {
            FileFormat::Csv => Self::reader_task(
                sync_reader,
                tx,
                bytes_per_chunk,
                byte_budget,
                csv_flexible,
                csv_delimiter,
                content_digest,
            ),
            FileFormat::Json | FileFormat::Jsonl => Self::json_reader_task(
                sync_reader,
                tx,
                bytes_per_chunk,
                reader_format,
                json_error_policy,
                record_cap,
                content_digest,
            ),
            _ => unreachable!(),
        });

        // Process chunks on the current task
        let process_result = self
            .process_chunks(rx, format.clone(), source_info.size_hint, exact_total_rows)
            .await;

        // If processing failed, prefer the reader's error when it also failed:
        // a strict-mode malformed record aborts the reader before any data
        // reaches the processor, which would otherwise surface only as a generic
        // "empty input" error and mask the real cause.
        let (
            _headers,
            mut column_stats,
            mut progress_tracker,
            total_rows,
            sampled_rows,
            total_bytes,
            truncation_reason,
            container_counts,
            ragged_rows,
            malformed_records,
        ) = match process_result {
            Ok(result) => result,
            Err(process_err) => {
                return match reader_handle.await {
                    Ok(Err(reader_err)) => Err(reader_err),
                    _ => Err(process_err),
                };
            }
        };

        if let Some(indices) = self.options.column_indices(&column_stats.column_names())? {
            let available = column_stats.column_names();
            let selected = indices
                .into_iter()
                .map(|index| available[index].clone())
                .collect::<Vec<_>>();
            column_stats.retain_columns(&selected);
        }

        // Wait for the reader task to finish and propagate any errors
        let reader_outcome = match reader_handle.await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(e)) => return Err(e),
            Err(join_err) if join_err.is_cancelled() => {
                // We cancelled it ourselves — fine
                ReaderOutcome::default()
            }
            Err(join_err) => {
                return Err(DataProfilerError::streaming_error(&format!(
                    "Reader task panicked: {}",
                    join_err
                )));
            }
        };

        // The reader can reach the end of a small source before the processor
        // stops it, so the answer only stands for a scan that was not cut short.
        let unterminated_quote = reader_outcome
            .unterminated_quote
            .filter(|_| truncation_reason.is_none());
        if unterminated_quote == Some(true) && !self.csv_flexible {
            return Err(dataprof_csv::unterminated_quote_error());
        }

        // Build the report
        let column_profiles = profile_builder::mark_container_columns(
            profile_builder::profiles_from_streaming_with_hints(
                &column_stats,
                !self.options.include_statistics(),
                !self.options.include_patterns(),
                self.options.locale(),
                self.options.semantic_hints(),
            ),
            &container_counts,
        );
        let sample_columns = profile_builder::quality_check_samples(&column_stats);
        let scan_time_ms = start.elapsed().as_millis();
        let num_columns = column_profiles.len();

        // A buffer already in memory is the bytes source the synchronous route
        // records, unless the caller named the system it came from. A stream
        // whose caller named none records none: it is not known to be HTTP
        // (#1219).
        let data_source = match (source_info.source_system, buffer_len) {
            (None, Some(size_bytes)) => DataSource::Bytes {
                name: source_info.label,
                format,
                size_bytes,
                csv_metadata: reader_outcome.csv_metadata.clone(),
            },
            (source_system, _) => DataSource::Stream {
                topic: source_info.label,
                batch_id: uuid::Uuid::new_v4().to_string(),
                partition: None,
                consumer_group: None,
                source_system,
                format: Some(format),
                session_id: None,
                first_record_at: None,
                last_record_at: None,
                csv_metadata: reader_outcome.csv_metadata.clone(),
            },
        };

        // A scan that ran to the end of a source of known length consumed
        // exactly that many bytes. Otherwise the chunks' tally answers: each
        // reader counts the source bytes it read up to the end of a chunk, so
        // a complete scan without a size hint sums to the source's length too
        // (#1223).
        let bytes_consumed = match (truncation_reason.is_none(), source_info.size_hint) {
            (true, Some(total)) => total,
            _ => total_bytes,
        };

        let mut execution = ExecutionMetadata::new(sampled_rows, num_columns, scan_time_ms)
            .with_engine("incremental")
            .with_bytes_consumed(bytes_consumed)
            // Tolerant JSONL scans surface skipped malformed records so callers
            // can distinguish a partial profile from a clean one.
            .with_error_count(malformed_records)
            // Ragged CSV records are recovered, never silently: the count is the
            // same signal the incremental file path reports.
            .with_ragged_row_count(ragged_rows);
        if let Some(ended_inside_quotes) = unterminated_quote {
            execution = execution.with_unterminated_quote(ended_inside_quotes);
        }

        if reader_outcome.unread_after_fault && truncation_reason.is_none() {
            execution = execution.with_source_exhausted(false);
        }

        let is_truncated = truncation_reason.is_some();
        if let Some(reason) = truncation_reason {
            execution = execution.with_truncation(reason);
        } else if total_rows > 0 && sampled_rows < total_rows {
            // Sampling says which of the rows that were read reached the
            // profile. It says nothing about whether the source ran out —
            // marking a fully consumed source as unexhausted made a complete
            // scan look like an interrupted one.
            execution = execution.with_sampling(sampled_rows as f64 / total_rows as f64);
        }

        progress_tracker.emit_finished(is_truncated);

        let content_sha256 = execution
            .source_exhausted
            .then_some(reader_outcome.content_sha256)
            .flatten();
        let mut assembler = ReportAssembler::new(data_source, execution)
            .columns(column_profiles)
            .with_quality_data(sample_columns)
            .with_lexical_tallies(column_stats.lexical_tallies())
            .with_timeliness_tallies(column_stats.timeliness_tallies())
            .with_row_duplicates(column_stats.row_duplicate_summary())
            .with_composite_keys(column_stats.composite_key_summaries()?)
            .with_row_completeness(column_stats.row_completeness_summary())
            .with_analysis_options(&self.options);
        if http_identity.is_some() || content_sha256.is_some() {
            let mut identity = SourceIdentity::default();
            identity.http = http_identity;
            identity.content_sha256 = content_sha256;
            assembler = assembler.with_source_identity(identity);
        }
        Ok(assembler.build())
    }

    /// Map a `csv` crate error, pointing a strict-mode field-count failure at
    /// the option that would have recovered it instead.
    fn csv_error(err: csv::Error, flexible: bool) -> DataProfilerError {
        let suggestion = if !flexible && matches!(err.kind(), csv::ErrorKind::UnequalLengths { .. })
        {
            "Set csv_flexible=true to recover ragged rows; every recovered row is \
             reported in execution.ragged_row_count."
        } else {
            "Check CSV formatting in the stream data"
        };
        DataProfilerError::csv_parsing_with_source(err.to_string(), suggestion, err)
    }

    /// Blocking reader task: uses the `csv` crate's RFC 4180-compliant parser
    /// over a `SyncIoBridge` to correctly handle quoted fields with embedded newlines.
    ///
    /// Records whose field count differs from the header are counted and
    /// returned so the report can carry the structural signal; the alignment
    /// itself (padding short rows, dropping extra fields) happens downstream in
    /// `StreamingColumnCollection::process_record`, which keys on the header.
    fn reader_task(
        sync_reader: tokio_util::io::SyncIoBridge<
            std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send + Unpin>>,
        >,
        tx: mpsc::Sender<ParsedChunk>,
        bytes_per_chunk: usize,
        byte_budget: Option<u64>,
        flexible: bool,
        delimiter: Option<u8>,
        content_digest: bool,
    ) -> Result<ReaderOutcome, DataProfilerError> {
        use std::io::Read;

        let mut builder = csv::ReaderBuilder::new();
        builder.has_headers(true).flexible(flexible);

        let sync_reader = HashingReader::new(sync_reader, content_digest);
        let digest_outcome = sync_reader.outcome();

        // A stream cannot be rewound, so detection reads the head into memory
        // and chains it back in front of the rest — the parser still sees the
        // whole source, byte for byte.
        // The byte is kept as it was given: the metadata holds it as a
        // character, and a configured byte above 0x7F would not read back as
        // itself.
        let (source, csv_metadata, delimiter): (Box<dyn Read>, CsvSourceMetadata, u8) =
            match delimiter {
                Some(delimiter) => (
                    Box::new(sync_reader),
                    CsvSourceMetadata::configured(delimiter),
                    delimiter,
                ),
                None => {
                    let mut sync_reader = sync_reader;
                    let (detection, head) =
                        dataprof_csv::detect_delimiter_detailed_with_head(&mut sync_reader)?;
                    let delimiter = dataprof_csv::detection_byte(&detection);
                    (
                        Box::new(std::io::Cursor::new(head).chain(sync_reader)),
                        CsvSourceMetadata::detected(detection),
                        delimiter,
                    )
                }
            };
        builder.delimiter(delimiter);
        let source = dataprof_csv::QuoteTrackingReader::new(source, delimiter, b'"');
        let quote_outcome = source.outcome();

        let mut csv_reader = builder.from_reader(source);

        // Send headers as the first chunk
        let headers = csv_reader
            .headers()
            .map_err(|e| Self::csv_error(e, flexible))?;

        let header_fields: Vec<String> = headers.iter().map(|f| f.to_string()).collect();
        dataprof_core::validate_unique_column_names(&header_fields, "CSV header")?;
        // Byte counts come from the parser's own position rather than from the
        // parsed fields: a record's fields exclude delimiters, quotes and line
        // endings, so summing them under-reports every row and would leave
        // `bytes_consumed` short of the source even on a complete scan.
        let mut byte_offset = csv_reader.position().byte();
        let header_chunk = ParsedChunk {
            new_columns: Vec::new(),
            past_cap: false,
            at_end: false,
            faults: Vec::new(),
            records: vec![header_fields],
            cell_tags: Vec::new(),
            bytes_read: byte_offset,
        };
        let mut outcome = ReaderOutcome {
            csv_metadata: Some(csv_metadata),
            ..ReaderOutcome::default()
        };
        if tx.blocking_send(header_chunk).is_err() {
            return Ok(outcome);
        }

        // Read data records, emitting a chunk once it holds the configured
        // number of bytes. Chunking by bytes rather than by a row count keeps
        // the working set bounded regardless of how wide the rows are.
        //
        // A byte budget sizes each chunk to what is left of it, so the stop
        // evaluator sees the budget reached at the first record past it rather
        // than a whole chunk later. `sent` starts at the header, which the
        // evaluator and `bytes_consumed` both count. `max_bytes` is only set
        // when reaching it stops the scan, so once it is spent chunks shrink
        // to one record and the next evaluation stops the stream.
        let mut sent = byte_offset;
        let chunk_target = |sent: u64| match byte_budget {
            Some(budget) => bytes_per_chunk.min(
                usize::try_from(budget.saturating_sub(sent))
                    .unwrap_or(usize::MAX)
                    .max(1),
            ),
            None => bytes_per_chunk,
        };
        let mut current_chunk: Vec<Vec<String>> = Vec::new();
        let mut bytes_in_chunk: u64 = 0;
        let mut record = csv::StringRecord::new();
        let mut faults = Vec::new();
        let mut read_to_end = false;

        loop {
            match csv_reader.read_record(&mut record) {
                Ok(true) => {}
                Ok(false) => {
                    // Blank lines after the last record are source bytes
                    // read, as the file engine counts them (#1223).
                    bytes_in_chunk += csv_reader.position().byte().saturating_sub(byte_offset);
                    read_to_end = true;
                    break;
                }
                // Handed to the processor with the rows before it, which
                // judges it only if the row cap does not stop it first.
                Err(e) if matches!(e.kind(), csv::ErrorKind::UnequalLengths { .. }) => {
                    faults.push(ReadFault {
                        position: current_chunk.len(),
                        kind: FaultKind::Record,
                        count: 1,
                        refusal: Some(Self::csv_error(e, flexible)),
                    });
                    break;
                }
                Err(e) => return Err(Self::csv_error(e, flexible)),
            }
            let position = csv_reader.position().byte();
            bytes_in_chunk += position.saturating_sub(byte_offset);
            byte_offset = position;

            let fields: Vec<String> = record.iter().map(|f| f.to_string()).collect();
            current_chunk.push(fields);

            if bytes_in_chunk as usize >= chunk_target(sent) {
                let chunk = ParsedChunk {
                    new_columns: Vec::new(),
                    past_cap: false,
                    at_end: false,
                    faults: Vec::new(),
                    records: std::mem::take(&mut current_chunk),
                    cell_tags: Vec::new(),
                    bytes_read: bytes_in_chunk,
                };
                sent += bytes_in_chunk;
                bytes_in_chunk = 0;

                if tx.blocking_send(chunk).is_err() {
                    return Ok(outcome);
                }
            }
        }

        // Send remaining records, and the bytes read past the last chunk sent
        // even when they held no record.
        if !current_chunk.is_empty() || !faults.is_empty() || bytes_in_chunk > 0 {
            let chunk = ParsedChunk {
                new_columns: Vec::new(),
                past_cap: false,
                at_end: read_to_end,
                faults,
                records: current_chunk,
                cell_tags: Vec::new(),
                bytes_read: bytes_in_chunk,
            };
            let _ = tx.blocking_send(chunk);
        }

        outcome.unterminated_quote = quote_outcome.at_end();
        outcome.content_sha256 = digest_outcome.at_end();
        Ok(outcome)
    }

    /// Blocking reader task for JSON/JSONL streams.
    ///
    /// For **JSONL**: reads line-by-line (true streaming, bounded memory).
    /// For **JSON array**: streams elements incrementally using `serde_json::Deserializer`,
    /// processing each object without buffering the entire array in memory.
    ///
    /// The first chunk sent contains column names (like the CSV reader task sends headers).
    fn json_reader_task(
        sync_reader: tokio_util::io::SyncIoBridge<
            std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send + Unpin>>,
        >,
        tx: mpsc::Sender<ParsedChunk>,
        bytes_per_chunk: usize,
        format: FileFormat,
        error_policy: JsonErrorPolicy,
        record_cap: Option<usize>,
        content_digest: bool,
    ) -> Result<ReaderOutcome, DataProfilerError> {
        use serde_json::Value;
        use std::io::BufRead;

        let hashing = HashingReader::new(sync_reader, content_digest);
        let digest_outcome = hashing.outcome();
        let buf_reader = std::io::BufReader::new(hashing);
        let buf_reader =
            dataprof_core::Utf8BomReader::new(buf_reader).map_err(DataProfilerError::from)?;
        // The BOM is part of the source and therefore of progress/byte
        // accounting, even though it is not passed to the JSON decoder.
        let bom_len = buf_reader.stripped_len() as u64;
        let (mut buf_reader, consumed) = ConsumedBytes::new(buf_reader);
        // Source bytes read so far. A chunk carries what was read since the
        // chunk before it, so the chunks sum to the bytes read, blank lines,
        // separators and brackets included (#1223).
        let position = || bom_len + consumed.get();
        let mut sent_position: u64 = 0;
        // The end of the last record read, where a scan the row cap stopped
        // ends: the separators and the record read past the cap are not
        // counted, and no chunk of bytes alone precedes the cap's marker,
        // which the processor would take for the end of the source.
        let mut record_end: u64;
        let mut known_columns: Vec<String> = Vec::new();
        // Each row with its per-cell presence/kind tags; see
        // `ParsedChunk::cell_tags`.
        let mut current_chunk: Vec<(Vec<String>, Vec<CellTag>)> = Vec::new();
        let mut known_columns_set: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let mut headers_sent = false;
        // How many of `known_columns` the receiver has been sent.
        let mut sent_columns: usize = 0;
        // Tolerated faults, for the guard against a source with no record at
        // all and for the record positions strict messages quote. The count
        // the report shows is the processor's, over the records it reached.
        let mut malformed_records: usize = 0;
        let mut current_faults = FaultBuffer::default();
        let mut unread_after_fault = false;
        let mut emitted_records: usize = 0;
        let cap_reached = |emitted: usize| record_cap.is_some_and(|cap| emitted >= cap);
        let mut past_cap = false;

        // Helper closure: convert a JSON object into a row aligned to known_columns,
        // with the positions of the fields that were an object or an array.
        // A key not seen before is registered whenever it appears, as the sync
        // scanner does, and appended to the schema; the receiver learns of it
        // through the next chunk's `new_columns` (#1020).
        // `serde_json/preserve_order` makes `obj.keys()` yield source field order,
        // so the header set matches the sync scanner's ordering contract.
        let process_object = |obj: &serde_json::Map<String, Value>,
                              known_cols: &mut Vec<String>,
                              known_cols_set: &mut std::collections::HashSet<String>|
         -> (Vec<String>, Vec<CellTag>) {
            for key in obj.keys() {
                if known_cols_set.insert(key.clone()) {
                    known_cols.push(key.clone());
                }
            }
            // Build row aligned to known_cols with per-cell presence/kind tags.
            let mut row = Vec::with_capacity(known_cols.len());
            let mut tags = Vec::with_capacity(known_cols.len());
            for col in known_cols.iter() {
                match obj.get(col) {
                    Some(value) => {
                        let (text, tag) = json_value_cell(value);
                        // decode-audit: no-data — `tags` carries `CellTag::Null`
                        // alongside the placeholder string in `row`.
                        row.push(text.unwrap_or_default());
                        tags.push(tag);
                    }
                    None => {
                        row.push(String::new());
                        tags.push(CellTag::Absent);
                    }
                }
            }
            (row, tags)
        };

        // Helper closure: send headers (first chunk) and flush accumulated rows.
        //
        // Records with no fields are still rows — the file scanner counts them
        // against zero columns — so a header chunk carrying no column names is
        // legal. It is sent with the first column names, or once the source is
        // exhausted (`final_flush`) when no record has a field. Until then the
        // fieldless rows stay buffered rather than being emitted ahead of the
        // headers, where the receiver would read them *as* the headers.
        let send_chunk = |chunk: &mut Vec<(Vec<String>, Vec<CellTag>)>,
                          faults: &mut FaultBuffer,
                          position: u64,
                          sent: &mut u64,
                          cols: &[String],
                          headers_sent: &mut bool,
                          sent_columns: &mut usize,
                          tx: &mpsc::Sender<ParsedChunk>,
                          final_flush: bool,
                          at_end: bool|
         -> Result<bool, DataProfilerError> {
            if !*headers_sent && (!cols.is_empty() || final_flush) {
                let header_chunk = ParsedChunk {
                    new_columns: Vec::new(),
                    past_cap: false,
                    at_end: false,
                    faults: Vec::new(),
                    records: vec![cols.to_vec()],
                    cell_tags: Vec::new(),
                    bytes_read: 0,
                };
                if tx.blocking_send(header_chunk).is_err() {
                    return Ok(false); // receiver dropped
                }
                *headers_sent = true;
                *sent_columns = cols.len();
            }

            if *headers_sent && (!chunk.is_empty() || !faults.is_empty() || position > *sent) {
                let (records, cell_tags) = std::mem::take(chunk).into_iter().unzip();
                let data_chunk = ParsedChunk {
                    new_columns: cols[*sent_columns..].to_vec(),
                    past_cap: false,
                    at_end,
                    faults: faults.take(),
                    records,
                    cell_tags,
                    bytes_read: position.saturating_sub(*sent),
                };
                *sent = position;
                *sent_columns = cols.len();
                if tx.blocking_send(data_chunk).is_err() {
                    return Ok(false);
                }
            }
            Ok(true)
        };

        match format {
            FileFormat::Jsonl => {
                // True streaming, one physical line at a time: JSONL is
                // line-delimited, so a line is exactly one record and a record
                // never spans lines. This is the same grammar
                // `dataprof_json::scan_json_from_reader` applies, which is what
                // keeps a payload profiling identically over either transport.
                let mut line = String::new();
                // Counts every physical line, blank ones included, so a
                // diagnostic points at the line the user would open.
                let mut line_number = 0usize;
                loop {
                    record_end = position();
                    // Blank lines are separators, not records.
                    let found = loop {
                        line.clear();
                        let read = buf_reader
                            .read_line(&mut line)
                            .map_err(DataProfilerError::from)?;
                        if read == 0 {
                            break false;
                        }
                        line_number += 1;
                        if !line.trim().is_empty() {
                            break true;
                        }
                    };
                    if !found {
                        break;
                    }
                    if cap_reached(emitted_records) {
                        past_cap = true;
                        break;
                    }

                    match read_jsonl_line(&line) {
                        JsonRecord::Object(obj) => {
                            let row =
                                process_object(&obj, &mut known_columns, &mut known_columns_set);
                            current_chunk.push(row);
                            emitted_records += 1;

                            if position() - sent_position >= bytes_per_chunk as u64
                                && !send_chunk(
                                    &mut current_chunk,
                                    &mut current_faults,
                                    position(),
                                    &mut sent_position,
                                    &known_columns,
                                    &mut headers_sent,
                                    &mut sent_columns,
                                    &tx,
                                    false,
                                    false,
                                )?
                            {
                                return Ok(ReaderOutcome {
                                    unread_after_fault,
                                    ..ReaderOutcome::default()
                                });
                            }
                        }
                        JsonRecord::NonObject(kind) => {
                            if error_policy == JsonErrorPolicy::Strict {
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal: Some(non_object_record_error(
                                        kind,
                                        emitted_records + malformed_records + 1,
                                    )),
                                });
                                break;
                            }
                            current_faults.push(ReadFault {
                                position: current_chunk.len(),
                                kind: FaultKind::Record,
                                count: 1,
                                refusal: None,
                            });
                            malformed_records += 1;
                        }
                        JsonRecord::WideInteger => {
                            if error_policy == JsonErrorPolicy::Strict {
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal: Some(wide_integer_record_error(&format!(
                                        "on line {line_number}"
                                    ))),
                                });
                                break;
                            }
                            current_faults.push(ReadFault {
                                position: current_chunk.len(),
                                kind: FaultKind::Record,
                                count: 1,
                                refusal: None,
                            });
                            malformed_records += 1;
                        }
                        JsonRecord::Malformed(e) => {
                            if error_policy == JsonErrorPolicy::Strict {
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal: Some(malformed_jsonl_record_error(
                                        line_number,
                                        &line,
                                        e,
                                    )),
                                });
                                break;
                            }
                            // The offending line has already been consumed in
                            // full, so the next read starts at the next record.
                            current_faults.push(ReadFault {
                                position: current_chunk.len(),
                                kind: FaultKind::Record,
                                count: 1,
                                refusal: None,
                            });
                            malformed_records += 1;
                        }
                    }
                }
            }
            _ => 'document: {
                // A standard JSON document takes either of the two shapes that
                // carry records. An array streams element by element; a single
                // object is one record and is read whole, which is why it may be
                // pretty-printed across lines.
                // The Unicode White_Space before the document is skipped, so
                // the array branch sees past it as the object branch's `trim`
                // does (#1146). A character split across reads that is not
                // white space is chained back.
                let leading = skip_leading_white_space(&mut buf_reader)?;
                let opening = leading.first;
                let mut buf_reader =
                    std::io::Read::chain(std::io::Cursor::new(leading.pending), buf_reader);
                if opening != Some(b'[') {
                    use std::io::Read as _;
                    record_end = position();
                    let mut text = String::new();
                    buf_reader
                        .read_to_string(&mut text)
                        .map_err(DataProfilerError::from)?;

                    if !text.trim().is_empty() && cap_reached(0) {
                        // A cap of zero rows leaves the document's one record
                        // undecoded, as the file scanner does.
                        past_cap = true;
                    } else if !text.trim().is_empty() {
                        match serde_json::from_str::<serde_json::Value>(text.trim()) {
                            Ok(serde_json::Value::Object(obj)) => {
                                match object_record(obj, text.as_bytes()) {
                                    JsonRecord::Object(obj) => {
                                        let row = process_object(
                                            &obj,
                                            &mut known_columns,
                                            &mut known_columns_set,
                                        );
                                        current_chunk.push(row);
                                        emitted_records += 1;
                                    }
                                    _ => {
                                        let refusal = (error_policy == JsonErrorPolicy::Strict)
                                            .then(|| wide_integer_record_error("at position 1"));
                                        let refused = refusal.is_some();
                                        malformed_records += usize::from(!refused);
                                        current_faults.push(ReadFault {
                                            position: current_chunk.len(),
                                            kind: FaultKind::Record,
                                            count: 1,
                                            refusal,
                                        });
                                    }
                                }
                            }
                            Ok(value) => {
                                let refusal = (error_policy == JsonErrorPolicy::Strict)
                                    .then(|| non_object_record_error(json_value_kind(&value), 1));
                                let refused = refusal.is_some();
                                malformed_records += usize::from(!refused);
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal,
                                });
                            }
                            Err(e) => {
                                let refusal = (error_policy == JsonErrorPolicy::Strict)
                                    .then(|| json_document_error(e));
                                let refused = refusal.is_some();
                                malformed_records += usize::from(!refused);
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal,
                                });
                            }
                        }
                    }

                    // Fall out to the shared tail so the "nothing profileable"
                    // guard and the final flush still run.
                    break 'document;
                }
                // `Chain::consume` reaches the reader behind the held-back
                // bytes only after a `fill_buf` has found them used up, so
                // the bracket is peeked before it is consumed.
                let bracket = buf_reader
                    .fill_buf()
                    .map_err(DataProfilerError::from)?
                    .first();
                debug_assert_eq!(bracket, Some(&b'['));
                buf_reader.consume(1);
                record_end = position();

                let mut expect_value = true;
                let mut allow_end = true;
                let mut array_closed = false;
                let mut drain_remainder = false;

                loop {
                    let (next, _) = peek_non_whitespace(&mut buf_reader)?;
                    let Some(next) = next else {
                        let refusal = (error_policy == JsonErrorPolicy::Strict).then(|| {
                            malformed_array_error("unexpected end of input before closing ']'")
                        });
                        let refused = refusal.is_some();
                        malformed_records += usize::from(!refused);
                        current_faults.push(ReadFault {
                            position: current_chunk.len(),
                            kind: FaultKind::Grammar,
                            count: 1,
                            refusal,
                        });
                        drain_remainder = !refused;
                        break;
                    };

                    if expect_value {
                        if next == b']' {
                            if !allow_end {
                                let refusal =
                                    (error_policy == JsonErrorPolicy::Strict).then(|| {
                                        malformed_array_error("trailing comma before closing ']'")
                                    });
                                let refused = refusal.is_some();
                                malformed_records += usize::from(!refused);
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Grammar,
                                    count: 1,
                                    refusal,
                                });
                                drain_remainder = !refused;
                                break;
                            }
                            buf_reader.consume(1);
                            array_closed = true;
                            break;
                        }

                        // A value remains, left unread with the rest of the
                        // input: the suffix past the cap is not validated.
                        if cap_reached(emitted_records) {
                            past_cap = true;
                            break;
                        }

                        if next == b',' {
                            let refusal = (error_policy == JsonErrorPolicy::Strict).then(|| {
                                malformed_array_error(
                                    "unexpected comma where an array value was required",
                                )
                            });
                            let refused = refusal.is_some();
                            malformed_records += usize::from(!refused);
                            current_faults.push(ReadFault {
                                position: current_chunk.len(),
                                kind: FaultKind::Record,
                                count: 1,
                                refusal,
                            });
                            drain_remainder = !refused;
                            break;
                        }

                        let record = read_json_record(&mut buf_reader, next)?;
                        record_end = position();
                        match record {
                            JsonRecord::Object(obj) => {
                                let row = process_object(
                                    &obj,
                                    &mut known_columns,
                                    &mut known_columns_set,
                                );
                                current_chunk.push(row);
                                emitted_records += 1;

                                if position() - sent_position >= bytes_per_chunk as u64
                                    && !send_chunk(
                                        &mut current_chunk,
                                        &mut current_faults,
                                        position(),
                                        &mut sent_position,
                                        &known_columns,
                                        &mut headers_sent,
                                        &mut sent_columns,
                                        &tx,
                                        false,
                                        false,
                                    )?
                                {
                                    return Ok(ReaderOutcome {
                                        unread_after_fault,
                                        ..ReaderOutcome::default()
                                    });
                                }
                            }
                            JsonRecord::NonObject(kind) => {
                                // The element was consumed in full, so the array
                                // grammar is still intact and the objects after
                                // it are still profileable.
                                let refusal =
                                    (error_policy == JsonErrorPolicy::Strict).then(|| {
                                        non_object_record_error(
                                            kind,
                                            emitted_records + malformed_records + 1,
                                        )
                                    });
                                let refused = refusal.is_some();
                                malformed_records += usize::from(!refused);
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal,
                                });
                                if refused {
                                    break;
                                }
                            }
                            JsonRecord::WideInteger => {
                                // Read in full: the array grammar is intact.
                                let refusal =
                                    (error_policy == JsonErrorPolicy::Strict).then(|| {
                                        wide_integer_record_error(&format!(
                                            "at position {}",
                                            emitted_records + malformed_records + 1
                                        ))
                                    });
                                let refused = refusal.is_some();
                                malformed_records += usize::from(!refused);
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal,
                                });
                                if refused {
                                    break;
                                }
                            }
                            JsonRecord::Malformed(e) => {
                                // A corrupt element leaves the array parser unable
                                // to resync, so we stop here either way; strict mode
                                // surfaces the failure instead of a partial profile.
                                let refusal =
                                    (error_policy == JsonErrorPolicy::Strict).then(|| {
                                        DataProfilerError::json_parsing_with_source(
                                            format!("malformed JSON record: {e}"),
                                            e,
                                        )
                                    });
                                let refused = refusal.is_some();
                                malformed_records += usize::from(!refused);
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Record,
                                    count: 1,
                                    refusal,
                                });
                                drain_remainder = !refused;
                                break;
                            }
                        }
                        expect_value = false;
                    } else {
                        match next {
                            b',' => {
                                buf_reader.consume(1);
                                expect_value = true;
                                allow_end = false;
                            }
                            b']' => {
                                buf_reader.consume(1);
                                array_closed = true;
                                break;
                            }
                            _ => {
                                let refusal =
                                    (error_policy == JsonErrorPolicy::Strict).then(|| {
                                        malformed_array_error(
                                            "expected ',' or ']' after an array value",
                                        )
                                    });
                                let refused = refusal.is_some();
                                malformed_records += usize::from(!refused);
                                current_faults.push(ReadFault {
                                    position: current_chunk.len(),
                                    kind: FaultKind::Grammar,
                                    count: 1,
                                    refusal,
                                });
                                drain_remainder = !refused;
                                break;
                            }
                        }
                    }
                }

                if drain_remainder {
                    // Something left unread after the fault means the read
                    // stopped short, whatever that input held (#1106).
                    let (white, _) = rest_is_white_space(&mut buf_reader)?;
                    unread_after_fault = !white;
                    drain_to_end(&mut buf_reader)?;
                } else if array_closed {
                    let (white, _) = rest_is_white_space(&mut buf_reader)?;
                    if !white {
                        let refusal = (error_policy == JsonErrorPolicy::Strict).then(|| {
                            malformed_array_error("non-whitespace content follows the closing ']'")
                        });
                        let refused = refusal.is_some();
                        malformed_records += usize::from(!refused);
                        current_faults.push(ReadFault {
                            position: current_chunk.len(),
                            kind: FaultKind::Grammar,
                            count: 1,
                            refusal,
                        });
                        if !refused {
                            drain_to_end(&mut buf_reader)?;
                        }
                    }
                }
            }
        }

        // Input made up entirely of malformed records must fail, matching the
        // file/bytes paths, rather than surfacing a generic "empty stream" error.
        if emitted_records == 0 && malformed_records > 0 {
            // Aggregate over many discarded records: no single decoder error
            // is the cause, so none is retained.
            return Err(DataProfilerError::json_parsing_error(
                "No valid JSON records found \
                 (every record was malformed, not a JSON object, or held an integer outside the 64-bit range)",
            ));
        }

        // Flush remaining, with the bytes read past the last chunk sent.
        let end = if past_cap { record_end } else { position() };
        if !current_chunk.is_empty()
            || !current_faults.is_empty()
            || !headers_sent
            || end > sent_position
        {
            let _ = send_chunk(
                &mut current_chunk,
                &mut current_faults,
                end,
                &mut sent_position,
                &known_columns,
                &mut headers_sent,
                &mut sent_columns,
                &tx,
                true,
                // Short of the cap, the reader read on to the end of the
                // source: a strict refusal stops it earlier, but fails the scan.
                !past_cap,
            );
        }
        if past_cap {
            let _ = tx.blocking_send(ParsedChunk {
                records: Vec::new(),
                cell_tags: Vec::new(),
                bytes_read: 0,
                new_columns: Vec::new(),
                past_cap: true,
                at_end: false,
                faults: Vec::new(),
            });
        }

        Ok(ReaderOutcome {
            unread_after_fault,
            content_sha256: digest_outcome.at_end(),
            ..ReaderOutcome::default()
        })
    }

    /// Receive parsed chunks and feed them into StreamingColumnCollection.
    ///
    /// Returns (headers, column_stats, total_rows, sampled_rows, total_bytes_read,
    /// truncation_reason, container_counts, ragged_rows, malformed_records).
    /// `container_counts`
    /// is, per column, how many of the values folded into `column_stats` were a
    /// JSON object or array. `ragged_rows` counts the consumed CSV rows whose
    /// field count differs from the header, and `malformed_records` the JSON
    /// records the reader could not turn into rows that the processor reached.
    #[allow(clippy::type_complexity)]
    async fn process_chunks(
        &self,
        mut rx: mpsc::Receiver<ParsedChunk>,
        format: FileFormat,
        size_hint: Option<u64>,
        exact_total_rows: Option<u64>,
    ) -> Result<
        (
            Vec<String>,
            StreamingColumnCollection,
            ProgressTracker,
            usize,
            usize,
            u64,
            Option<TruncationReason>,
            HashMap<String, usize>,
            usize,
            usize,
        ),
        DataProfilerError,
    > {
        let mut column_stats = StreamingColumnCollection::memory_limit(self.memory_limit_mb)
            .with_duplicate_rows_exact_limit(self.options.duplicate_rows_exact_limit())
            .with_null_values(self.options.null_values().clone())
            .with_unique_count_exact_limits(self.options.unique_count_exact_limits())
            .with_unique_keys(&self.options)
            .with_timeliness(&self.options);
        let mut progress_tracker =
            ProgressTracker::new(self.progress_sink.clone(), self.progress_interval);
        let mut total_rows: usize = 0;
        let mut sampled_rows: usize = 0;
        let mut total_bytes: u64 = 0;
        let mut ragged_rows: usize = 0;
        let mut malformed_records: usize = 0;

        // Initialize stop condition evaluator
        let mut estimated_total = exact_total_rows;
        let mut stop_eval = StopEvaluator::new(self.stop_condition.clone());
        if let Some(est) = estimated_total {
            stop_eval = stop_eval.with_estimated_total(est);
        }
        // Built before any row is read: an unusable strategy must fail before
        // the source is consumed, not after a partial profile exists.
        //
        // A buffered sample holds each row with its per-cell tags, so presence
        // and container counts cover exactly the rows that are folded in.
        let mut sampler: RowSampler<(Vec<String>, Vec<CellTag>)> =
            RowSampler::for_rows(&self.sampling_strategy)?;
        let mut container_counts: HashMap<String, usize> = HashMap::new();
        let mut schema_tracker = SchemaStabilityTracker::from_condition(&self.stop_condition);
        let mut truncation_reason: Option<TruncationReason> = None;

        // First chunk is always headers
        let header_chunk = rx.recv().await.ok_or_else(|| {
            DataProfilerError::streaming_with_suggestion(
                "Stream ended before any data was received",
                "Check that the source is reachable and not empty",
            )
        })?;

        total_bytes += header_chunk.bytes_read;
        // The header is source bytes read, as the file engine counts it, so a
        // byte budget is measured against the same total `bytes_consumed`
        // reports. No row is counted, so only a byte cap can fire here.
        stop_eval.update(0, header_chunk.bytes_read, 0.0);

        if header_chunk.records.is_empty() {
            return Err(DataProfilerError::streaming_with_suggestion(
                "Stream header chunk was empty",
                "Check that the source is reachable and not empty",
            ));
        }

        // decode-audit: impossible — `records` was checked non-empty above.
        let mut headers: Vec<String> = header_chunk
            .records
            .into_iter()
            .next()
            .expect("non-empty header chunk has a first record");

        // CSV declares a schema even without data rows. JSON's initial header
        // includes every key in the first chunk, including rows a cap may leave
        // unread. Register those keys only when a consumed row covers them, as
        // fold_row already does for keys announced by later chunks.
        let mut registered = if format == FileFormat::Csv {
            // The header fixes a CSV schema, so a per-column null rule for an
            // absent column fails before any row is folded.
            self.options.validate_null_values(&headers)?;
            column_stats.init_columns(&headers);
            headers.len()
        } else {
            0
        };
        // Columns the consumed rows reach, whether or not the sampler kept
        // them. A column only rejected rows reach is still in the source read.
        let mut discovered = registered;

        let header_bytes = total_bytes;
        progress_tracker.emit_started(estimated_total.map(|rows| rows as usize), size_hint);
        if format == FileFormat::Csv {
            progress_tracker.emit_schema(&headers);
        }

        // A row cap is a hard ceiling on what the caller authorized us to
        // analyze, so it is checked per row. Evaluating it only per chunk
        // returned every row of the chunk that crossed it — up to a whole chunk
        // more data than requested, while the report named the smaller limit.
        let row_limit = self.stop_condition.max_rows();

        // Process data chunks
        while let Some(chunk) = rx.recv().await {
            total_bytes += chunk.bytes_read;
            let chunk_rows = chunk.records.len();
            let chunk_bytes = chunk.bytes_read;
            // The reader's marker for a record it left unread past the cap.
            let marks_cap = chunk.past_cap;
            let at_end = chunk.at_end;
            let mut rows_consumed = chunk_rows;
            let mut hit_row_limit = false;
            headers.extend(chunk.new_columns);
            let mut chunk_tags = chunk.cell_tags.into_iter();
            let faults = chunk.faults;

            for (row_idx, values) in chunk.records.into_iter().enumerate() {
                // decode-audit: no-data — CSV chunks carry no tag list, so
                // every parsed field is present text and trailing columns are
                // absent. A JSON chunk's list is unzipped from its rows and
                // holds exactly one entry per row.
                let cell_tags = chunk_tags.next().unwrap_or_default();
                // A cap of zero rows is met before any row is read. The check
                // below runs after a row is processed, which is right for every
                // positive cap but would let `max_rows(0)` return one row — a
                // cap the caller set and the report then claims to have
                // honoured.
                if row_limit == Some(0) {
                    rows_consumed = row_idx;
                    hit_row_limit = true;
                    break;
                }

                // Consumed from here on, kept by the sampler or not.
                discovered = discovered.max(values.len().min(headers.len()));
                // A field count differing from the header is a structural
                // violation. Counted before sampling, so the signal covers
                // every row consumed, and here rather than in the reader, so
                // it covers no row past the cap. CSV rows reach this point
                // unpadded; a JSON row covers a prefix of a growing schema by
                // construction, so its width says nothing.
                if format == FileFormat::Csv && values.len() != headers.len() {
                    ragged_rows += 1;
                }
                if !sampler.accept() {
                    continue;
                }

                if sampler.is_buffered() {
                    // Held rather than folded in: a fixed-size sample is not
                    // final until the stream ends, and statistics cannot be
                    // retracted for a row that is later evicted.
                    sampler.offer((values, cell_tags));
                } else {
                    fold_row(
                        &mut column_stats,
                        &mut container_counts,
                        &headers,
                        &mut registered,
                        sampled_rows,
                        values,
                        &cell_tags,
                    );
                    sampled_rows += 1;
                }

                // The sampler says which rows the cap bounds, and the
                // chunk-level check below counts the same ones.
                if let Some(limit) = row_limit
                    && sampler.rows_against_cap() as u64 >= limit
                {
                    rows_consumed = row_idx + 1;
                    hit_row_limit = true;
                    break;
                }
            }

            if !hit_row_limit && row_limit == Some(0) && !faults.is_empty() {
                // A chunk of faults alone runs no row through the zero-row
                // check above. A cap of zero is met before its first fault.
                rows_consumed = 0;
                hit_row_limit = true;
            }
            // Faults are in source order, so the first one the cap leaves
            // unreached ends the judging: every fault after it follows a
            // record past the cap. A record there means a row remained.
            let mut record_past_cap = false;
            for fault in faults {
                if !fault.reached(rows_consumed, hit_row_limit) {
                    record_past_cap = fault.kind == FaultKind::Record;
                    break;
                }
                match fault.refusal {
                    Some(error) => return Err(error),
                    None => malformed_records += fault.count,
                }
            }

            total_rows += rows_consumed;
            // A key first seen in this chunk is a column once a consumed row
            // reaches it; tell progress consumers before the chunk's update.
            progress_tracker.emit_schema(&headers[..discovered]);

            if hit_row_limit {
                // Reaching the cap is only a truncation if a row actually
                // remained. Rows left in this chunk prove it outright;
                // otherwise ask the reader for one more chunk, which resolves
                // to `None` when the source is exhausted.
                let more_rows_remain = if rows_consumed < chunk_rows || record_past_cap {
                    true
                } else {
                    match rx.recv().await {
                        None => false,
                        Some(next) => judge_lookahead(
                            next,
                            &mut malformed_records,
                            &mut total_bytes,
                            &mut progress_tracker,
                        )?,
                    }
                };

                if more_rows_remain {
                    stop_eval.set_rows_against_cap(sampler.rows_against_cap() as u64);
                    stop_eval.update(rows_consumed as u64, chunk_bytes, 0.0);
                    truncation_reason = stop_eval.truncation_reason();
                }
                // The rows read from the chunk the cap stopped in still count,
                // so the `Finished` total matches `rows_processed`.
                if rows_consumed > 0 {
                    progress_tracker.emit_chunk(
                        rows_consumed,
                        chunk_bytes,
                        estimated_total.map(|rows| rows as usize),
                    );
                }
                drop(rx);
                break;
            }

            // Check memory pressure
            if column_stats.is_memory_pressure() {
                column_stats.reduce_memory_usage();
            }

            // Evaluate stop condition
            let memory_fraction = if self.memory_limit_mb > 0 {
                column_stats.memory_usage_bytes() as f64
                    / (self.memory_limit_mb * 1024 * 1024) as f64
            } else {
                0.0
            };
            let reached_eof = at_end
                || exact_total_rows.is_some_and(|rows| total_rows as u64 >= rows)
                || size_hint.is_some_and(|size| total_bytes >= size);

            if exact_total_rows.is_none()
                && let Some(size) = size_hint
            {
                estimated_total = dataprof_csv::row_count::observed_total_rows(
                    size.saturating_sub(header_bytes),
                    total_bytes.saturating_sub(header_bytes),
                    total_rows as u64,
                );
                if let Some(rows) = estimated_total {
                    stop_eval.set_estimated_total(rows);
                }
            }

            // Schema stability is a leaf of the composed stop condition.
            if let Some(ref mut tracker) = schema_tracker {
                let fingerprint = column_stats.column_type_fingerprint();
                tracker.update(fingerprint, chunk_rows as u64);
                stop_eval.set_schema_stable_rows(tracker.consecutive_stable_rows());
            }
            // Update progress
            progress_tracker.emit_chunk(
                chunk_rows,
                chunk_bytes,
                estimated_total.map(|rows| rows as usize),
            );

            // The rows read feed the read fraction; a row cap counts what the
            // per-row check counts, so a chunk of read but unkept rows cannot
            // fire it early.
            stop_eval.set_rows_against_cap(sampler.rows_against_cap() as u64);
            if stop_eval.update(chunk_rows as u64, chunk_bytes, memory_fraction) {
                if !reached_eof {
                    truncation_reason = stop_eval.truncation_reason();
                }
                // A JSON document's grammar faults after the last row read can
                // arrive in a chunk of their own; they are reached all the
                // same, as the cap's lookahead above reaches them. JSONL and
                // CSV have no grammar faults, so they do not wait for a chunk:
                // on a live stream the next one may be long in coming.
                if format == FileFormat::Json {
                    let row_remains = match rx.recv().await {
                        None => false,
                        Some(next) => judge_lookahead(
                            next,
                            &mut malformed_records,
                            &mut total_bytes,
                            &mut progress_tracker,
                        )?,
                    };
                    // The look past the stop shows whether a row remained;
                    // none means the scan read the whole source, which a size
                    // hint would have shown (#1223). A stop on the cap's
                    // marker has a record left by definition.
                    if !row_remains && !marks_cap {
                        truncation_reason = None;
                    }
                }
                drop(rx); // signal reader task to stop
                break;
            }
        }

        // An empty JSON source has no data chunk to announce its empty schema.
        // For other sources the tracker suppresses this unchanged schema.
        progress_tracker.emit_schema(&headers[..discovered]);

        // A fixed-size sample is only final once reading stops, so it is folded
        // in here rather than row by row.
        for (values, cell_tags) in sampler.take_sample() {
            fold_row(
                &mut column_stats,
                &mut container_counts,
                &headers,
                &mut registered,
                sampled_rows,
                values,
                &cell_tags,
            );
            sampled_rows += 1;
        }
        // A column the consumed rows reach but no folded row covers is missing
        // from every folded row: none was read after it appeared, or it would
        // cover it. Columns only rows past a row cap reach are not registered.
        column_stats.init_columns_with_missing(&headers[registered..discovered], sampled_rows);

        Ok((
            headers,
            column_stats,
            progress_tracker,
            total_rows,
            sampled_rows,
            total_bytes,
            truncation_reason,
            container_counts,
            ragged_rows,
            malformed_records,
        ))
    }

    /// Bytes to accumulate per chunk, per the configured [`ChunkSize`].
    ///
    /// A stream does not know its own length, so `Custom` is called with `0`.
    fn bytes_per_chunk(&self) -> usize {
        match self.chunk_size {
            ChunkSize::Adaptive => DEFAULT_CHUNK_BYTES,
            ChunkSize::Fixed(bytes) => bytes.max(1),
            ChunkSize::Custom(f) => f(0).max(1),
        }
    }
}

impl Default for AsyncStreamingProfiler {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof_core::DataType;
    use dataprof_runtime::{AsyncSourceInfo, BytesSource, QualityAnalysisStatus};

    fn tolerated(position: usize) -> ReadFault {
        ReadFault {
            position,
            kind: FaultKind::Record,
            count: 1,
            refusal: None,
        }
    }

    /// A run of malformed records costs the reader one entry, as the counter
    /// the faults replaced cost one number; a fault at the next position, or
    /// one strict parsing refuses, is an entry of its own.
    #[test]
    fn a_run_of_tolerated_faults_is_one_entry() {
        let mut buffer = FaultBuffer::default();
        for _ in 0..1000 {
            buffer.push(tolerated(3));
        }
        buffer.push(tolerated(4));
        buffer.push(ReadFault {
            refusal: Some(DataProfilerError::json_parsing_error("refused")),
            ..tolerated(4)
        });
        let entries: Vec<_> = buffer
            .take()
            .iter()
            .map(|fault| (fault.position, fault.count, fault.refusal.is_some()))
            .collect();
        assert_eq!(entries, [(3, 1000, false), (4, 1, false), (4, 1, true)]);
    }

    fn csv_source(data: &'static [u8]) -> BytesSource {
        BytesSource::new(
            bytes::Bytes::from_static(data),
            AsyncSourceInfo::new("test", FileFormat::Csv).size_hint(Some(data.len() as u64)),
        )
    }

    #[tokio::test]
    async fn test_basic_csv_profiling() {
        let source = csv_source(b"name,age,salary\nAlice,30,50000\nBob,25,60000\nCarol,35,55000\n");
        let profiler = AsyncStreamingProfiler::new();
        let report = profiler.analyze_stream(source).await.unwrap();

        assert_eq!(report.column_profiles.len(), 3);
        assert_eq!(report.execution.columns_detected, 3);

        let age_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "age")
            .expect("age column");
        assert_eq!(age_col.data_type, DataType::Integer);
        assert_eq!(age_col.total_count, 3);
        assert_eq!(age_col.null_count, 0);
    }

    #[tokio::test]
    async fn unsupported_format_points_away_from_the_async_path() {
        let source = BytesSource::new(
            bytes::Bytes::from_static(b"PAR1"),
            AsyncSourceInfo::new("test", FileFormat::Parquet),
        );
        let profiler = AsyncStreamingProfiler::new();
        let message = profiler
            .analyze_stream(source)
            .await
            .unwrap_err()
            .to_string();

        assert!(message.contains("does not support"), "{message}");
        // The remedy must not be "stream the format that cannot be streamed".
        assert!(!message.contains("Stream Parquet"), "{message}");
        assert!(message.contains("CSV, JSON and JSONL"), "{message}");
        assert!(message.contains("synchronous profiler"), "{message}");
        // One newline, between the message and its remedy: a `contains` check
        // alone passes happily on a literal `\n` left inside the suggestion.
        assert_eq!(message.matches('\n').count(), 1, "{message:?}");
        assert!(!message.contains("  "), "run-on indentation: {message:?}");
    }

    #[tokio::test]
    async fn test_empty_input_has_an_empty_quality_assessment() {
        let source = csv_source(b"");
        let profiler = AsyncStreamingProfiler::new();
        let report = profiler.analyze_stream(source).await.unwrap();

        assert!(report.column_profiles.is_empty());
        assert_eq!(report.execution.rows_processed, 0);
        assert_eq!(report.execution.columns_detected, 0);
        assert!(report.execution.source_exhausted);
        assert_eq!(report.quality_status, QualityAnalysisStatus::Computed);
        assert!(report.quality_score().is_none());
        let quality = report.quality.expect("empty input was analyzed");
        assert!(quality.metrics.assessed_dimensions().is_empty());
    }

    #[tokio::test]
    async fn test_headers_only() {
        let source = csv_source(b"name,age,salary\n");
        let profiler = AsyncStreamingProfiler::new();
        let report = profiler.analyze_stream(source).await.unwrap();

        let names: Vec<&str> = report
            .column_profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect();
        assert_eq!(names, vec!["name", "age", "salary"]);
        assert!(
            report
                .column_profiles
                .iter()
                .all(|profile| profile.data_type == DataType::String && profile.total_count == 0)
        );
        assert_eq!(report.execution.rows_processed, 0);
    }

    #[tokio::test]
    async fn test_quoted_newlines_rfc4180() {
        // RFC 4180: fields with embedded newlines must be quoted
        let source =
            csv_source(b"name,bio,age\nAlice,\"likes\ncats\",30\nBob,\"no\nnewlines\njk\",25\n");
        let profiler = AsyncStreamingProfiler::new();
        let report = profiler.analyze_stream(source).await.unwrap();

        assert_eq!(report.column_profiles.len(), 3);
        assert_eq!(report.execution.rows_processed, 2);

        let bio_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "bio")
            .expect("bio column");
        assert_eq!(bio_col.total_count, 2);
    }

    #[tokio::test]
    async fn test_large_synthetic_stream() {
        let mut data = String::from("id,value,label\n");
        for i in 0..10_000 {
            data.push_str(&format!("{},{},item_{}\n", i, i * 10 + 5, i));
        }

        let source = BytesSource::new(
            bytes::Bytes::from(data),
            AsyncSourceInfo::new("large-test", FileFormat::Csv),
        );

        let profiler = AsyncStreamingProfiler::new().memory_limit_mb(16);
        let report = profiler.analyze_stream(source).await.unwrap();

        assert_eq!(report.column_profiles.len(), 3);

        let id_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "id")
            .expect("id column");
        assert_eq!(id_col.data_type, DataType::Integer);
    }

    #[tokio::test]
    async fn test_channel_capacity_one() {
        let source =
            csv_source(b"a,b\n1,2\n3,4\n5,6\n7,8\n9,10\n11,12\n13,14\n15,16\n17,18\n19,20\n");
        let profiler = AsyncStreamingProfiler::new().channel_capacity(1);
        let report = profiler.analyze_stream(source).await.unwrap();
        assert_eq!(report.column_profiles.len(), 2);
    }

    #[tokio::test]
    async fn test_progress_events_fire() {
        use dataprof_core::{ProgressEvent, ProgressSink};
        use std::sync::Arc;

        let progress_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count_clone = progress_count.clone();

        let mut data = String::from("x,y\n");
        for i in 0..1000 {
            data.push_str(&format!("{},{}\n", i, i * 2));
        }

        let source = BytesSource::new(
            bytes::Bytes::from(data),
            AsyncSourceInfo::new("progress-test", FileFormat::Csv),
        );

        let sink = ProgressSink::Callback(Arc::new(move |_event: ProgressEvent| {
            count_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }));

        let profiler =
            AsyncStreamingProfiler::new().progress(sink, std::time::Duration::from_millis(0));

        let _report = profiler.analyze_stream(source).await.unwrap();
        // Should have at least Started + Finished
        assert!(progress_count.load(std::sync::atomic::Ordering::Relaxed) >= 2);
    }

    /// A bare object is the second shape a standard JSON document takes, so it
    /// is one record rather than an error (#486) — and a record with no fields
    /// is still a row (#533), on this transport as on every other.
    #[tokio::test]
    async fn test_json_document_reads_a_bare_object_as_one_row() {
        let source = BytesSource::new(
            bytes::Bytes::from_static(b"{}"),
            AsyncSourceInfo::new("json-test", FileFormat::Json),
        );
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .expect("a bare object is a valid JSON document");

        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.execution.error_count, 0);
        assert!(report.column_profiles.is_empty());
    }

    #[tokio::test]
    async fn test_early_stop_max_rows() {
        let mut data = String::from("id,value\n");
        for i in 0..10_000 {
            data.push_str(&format!("{},val_{}\n", i, i));
        }

        let source = BytesSource::new(
            bytes::Bytes::from(data),
            AsyncSourceInfo::new("stop-test", FileFormat::Csv),
        );

        let profiler = AsyncStreamingProfiler::new().stop_condition(StopCondition::MaxRows(100));
        let report = profiler.analyze_stream(source).await.unwrap();

        assert!(
            report.execution.rows_processed < 10_000,
            "Should stop before processing all rows, got {}",
            report.execution.rows_processed
        );
        assert!(!report.execution.source_exhausted);
        assert!(matches!(
            report.execution.truncation_reason,
            Some(TruncationReason::MaxRows(100))
        ));
    }

    #[tokio::test]
    async fn test_async_csv_ragged_rows_are_counted() {
        // Row 2 is short, row 3 is over-long: both differ from the 3-column
        // header, both are recovered, and neither may vanish from the report.
        let source =
            csv_source(b"name,age,city\nAlice,25,NYC\nBob,30\nCarol,35,LA,EXTRA\nDave,40,SF\n");
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();

        assert_eq!(report.execution.rows_processed, 4);
        assert_eq!(
            report.execution.ragged_row_count,
            Some(2),
            "one short and one over-long row must both count as ragged"
        );
    }

    #[tokio::test]
    async fn test_async_csv_clean_reports_zero_ragged_rows() {
        let source = csv_source(b"name,age,city\nAlice,25,NYC\nBob,30,LA\n");
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();

        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.ragged_row_count, Some(0));
    }

    #[tokio::test]
    async fn test_async_csv_strict_rejects_ragged_rows() {
        let source = csv_source(b"a,b,c\n1,2,3\n4,5\n6,7,8,9\n");
        let err = AsyncStreamingProfiler::new()
            .csv_flexible(false)
            .analyze_stream(source)
            .await
            .expect_err("strict mode must reject a ragged record");

        let message = err.to_string();
        assert!(
            message.contains("csv_flexible"),
            "strict failure must name the recovering option: {message}"
        );
    }

    #[tokio::test]
    async fn test_async_csv_ragged_counted_across_chunk_boundaries() {
        // Ragged rows are counted by the reader task, so the count must not
        // depend on how the stream happens to be split into chunks.
        let mut data = String::from("a,b,c\n");
        for i in 0..500 {
            if i % 100 == 0 {
                data.push_str(&format!("{i},short\n"));
            } else {
                data.push_str(&format!("{i},{i},{i}\n"));
            }
        }

        let source = BytesSource::new(
            bytes::Bytes::from(data),
            AsyncSourceInfo::new("chunked-ragged", FileFormat::Csv),
        );
        let report = AsyncStreamingProfiler::new()
            .channel_capacity(1)
            .chunk_size(ChunkSize::Fixed(5_000))
            .analyze_stream(source)
            .await
            .unwrap();

        assert_eq!(report.execution.rows_processed, 500);
        assert_eq!(report.execution.ragged_row_count, Some(5));
    }

    #[tokio::test]
    async fn test_async_csv_detects_non_comma_delimiter() {
        // Unset delimiter must be sniffed, not assumed: a semicolon file read
        // as comma-separated collapses into one column and profiles as clean.
        let source = csv_source(b"name;age;city\nAlice;25;NYC\nBob;30;LA\n");
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();

        assert_eq!(report.column_profiles.len(), 3);
        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.ragged_row_count, Some(0));
    }

    #[tokio::test]
    async fn test_async_csv_explicit_delimiter_is_honored() {
        let source = csv_source(b"a|b\n1|2\n3|4\n");
        let report = AsyncStreamingProfiler::new()
            .csv_delimiter(b'|')
            .analyze_stream(source)
            .await
            .unwrap();

        assert_eq!(report.column_profiles.len(), 2);
        assert_eq!(report.execution.rows_processed, 2);
    }

    #[tokio::test]
    async fn test_async_csv_sniffing_keeps_every_row() {
        // The sniffed head is chained back in front of the stream; a source
        // longer than the sample must not lose the rows it was sniffed from.
        let mut data = String::from("id\tvalue\n");
        for i in 0..2_000 {
            data.push_str(&format!("{i}\tvalue_{i}\n"));
        }

        let source = BytesSource::new(
            bytes::Bytes::from(data),
            AsyncSourceInfo::new("sniffed", FileFormat::Csv),
        );
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();

        assert_eq!(report.column_profiles.len(), 2);
        assert_eq!(report.execution.rows_processed, 2_000);
    }

    #[tokio::test]
    async fn a_byte_budget_stops_the_csv_stream_within_one_record() {
        // The default chunk (512 KiB) is far larger than these budgets, which
        // is what let a stream run a whole chunk past its cap.
        // Varying lengths keep a budget from landing on a record boundary by
        // construction; fixed-width rows once hid an off-by-the-header miss.
        let lines: Vec<String> = std::iter::once("id,value,note\n".to_string())
            .chain((0..200_000).map(|i| format!("{i},{},{}\n", i * 7, "x".repeat(i % 13))))
            .collect();
        let data: &'static [u8] = Box::leak(lines.concat().into_bytes().into_boxed_slice());

        for budget in [1_000u64, 4_321, 100_000] {
            // The first record boundary at or past the budget, counting the
            // header as the file engine does: the exact place the stream must
            // stop.
            let expected = lines
                .iter()
                .scan(0u64, |end, line| {
                    *end += line.len() as u64;
                    Some(*end)
                })
                .find(|&end| end >= budget)
                .expect("the stream is larger than every budget");
            let report = AsyncStreamingProfiler::new()
                .stop_condition(StopCondition::MaxBytes(budget))
                .analyze_stream(csv_source(data))
                .await
                .unwrap();
            let consumed = report
                .execution
                .bytes_consumed
                .expect("a truncated stream records the bytes it read");
            assert_eq!(consumed, expected, "budget {budget}");
            assert!(matches!(
                report.execution.truncation_reason,
                Some(TruncationReason::MaxBytes(b)) if b == budget
            ));
        }
    }

    fn jsonl_source(data: &'static [u8]) -> BytesSource {
        BytesSource::new(
            bytes::Bytes::from_static(data),
            AsyncSourceInfo::new("test", FileFormat::Jsonl).size_hint(Some(data.len() as u64)),
        )
    }

    fn json_source(data: &'static [u8]) -> BytesSource {
        BytesSource::new(
            bytes::Bytes::from_static(data),
            AsyncSourceInfo::new("test", FileFormat::Json).size_hint(Some(data.len() as u64)),
        )
    }

    #[tokio::test]
    async fn test_async_json_and_jsonl_accept_leading_utf8_bom_and_count_it() {
        for source in [
            json_source(b"\xEF\xBB\xBF[{\"id\":1},{\"id\":2}]"),
            jsonl_source(b"\xEF\xBB\xBF{\"id\":1}\n{\"id\":2}\n"),
        ] {
            let expected_bytes = source.source_info().size_hint.unwrap();
            let report = AsyncStreamingProfiler::new()
                .analyze_stream(source)
                .await
                .unwrap();

            assert_eq!(report.execution.rows_processed, 2);
            assert_eq!(report.execution.error_count, 0);
            assert_eq!(report.execution.bytes_consumed, Some(expected_bytes));
        }
    }

    #[tokio::test]
    async fn test_async_records_with_no_fields_are_rows_against_no_columns() {
        // A record with no fields was read and analysed; nothing was found in
        // it. The file scanner counts it as a row, so the stream must too --
        // and it must not be mistaken for an input holding no records at all.
        for (data, rows) in [
            (jsonl_source(b"{}\n"), 1),
            (jsonl_source(b"{}\n{}\n"), 2),
            (json_source(b"[{}]"), 1),
            (json_source(b"[{},{}]"), 2),
            // No records at all: zero rows against the same zero columns.
            (json_source(b"[]"), 0),
        ] {
            let report = AsyncStreamingProfiler::new()
                .analyze_stream(data)
                .await
                .expect("a fieldless record is well-formed JSON");

            assert_eq!(report.execution.rows_processed, rows);
            assert_eq!(report.execution.columns_detected, 0);
            assert_eq!(report.execution.error_count, 0);
            assert!(report.column_profiles.is_empty());
        }
    }

    #[tokio::test]
    async fn test_async_fieldless_records_do_not_hide_the_columns_around_them() {
        // The schema is discovered from the records, so an empty first record
        // must not freeze it: the fields that follow still become columns, and
        // the fieldless row reads as null across them.
        for data in [
            jsonl_source(b"{}\n{\"a\":1}\n"),
            jsonl_source(b"{\"a\":1}\n{}\n"),
            json_source(b"[{},{\"a\":1}]"),
        ] {
            let report = AsyncStreamingProfiler::new()
                .analyze_stream(data)
                .await
                .unwrap();

            assert_eq!(report.execution.rows_processed, 2);
            assert_eq!(report.column_profiles.len(), 1);
            assert_eq!(report.column_profiles[0].name, "a");
            assert_eq!(report.column_profiles[0].null_count, 1);
        }
    }

    #[tokio::test]
    async fn test_async_jsonl_does_not_strip_later_utf8_bom() {
        let source = jsonl_source(b"{\"id\":1}\n\xEF\xBB\xBF{\"id\":2}\n");
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();

        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.execution.error_count, 1);
    }

    #[tokio::test]
    async fn test_async_jsonl_tolerant_skips_and_counts() {
        // Malformed record in the middle: default policy skips and counts it.
        let source = jsonl_source(b"{\"id\":1}\nnot-json\n{\"id\":2}\n");
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();
        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.error_count, 1);
    }

    #[tokio::test]
    async fn test_async_row_cap_leaves_the_records_past_it_undecoded() {
        // Each record past the first is refused under strict; a capped read
        // must not decode it, as the file scanner does not.
        for (data, format) in [
            (
                b"[{\"a\":1},{\"a\":18446744073709551616}]".as_ref(),
                FileFormat::Json,
            ),
            (
                b"{\"a\":1}\n{\"a\":18446744073709551616}\n".as_ref(),
                FileFormat::Jsonl,
            ),
            (b"[{\"a\":1},oops".as_ref(), FileFormat::Json),
            (b"{\"a\":1}\noops\n".as_ref(), FileFormat::Jsonl),
        ] {
            for cap in [0, 1] {
                let source = BytesSource::new(
                    bytes::Bytes::from_static(data),
                    AsyncSourceInfo::new("test", format.clone()),
                );
                let report = AsyncStreamingProfiler::new()
                    .json_error_policy(JsonErrorPolicy::Strict)
                    .stop_condition(StopCondition::MaxRows(cap))
                    .analyze_stream(source)
                    .await
                    .unwrap_or_else(|error| panic!("{data:?} cap {cap}: {error}"));
                assert_eq!(report.execution.rows_processed, cap as usize);
                assert_eq!(report.execution.error_count, 0);
                assert!(matches!(
                    report.execution.truncation_reason,
                    Some(TruncationReason::MaxRows(n)) if n == cap
                ));
            }
        }
    }

    #[tokio::test]
    async fn test_async_zero_row_cap_leaves_a_single_object_document_undecoded() {
        let report = AsyncStreamingProfiler::new()
            .json_error_policy(JsonErrorPolicy::Strict)
            .stop_condition(StopCondition::MaxRows(0))
            .analyze_stream(json_source(b"{\"a\":18446744073709551616}"))
            .await
            .unwrap();
        assert_eq!(report.execution.rows_processed, 0);
        assert!(matches!(
            report.execution.truncation_reason,
            Some(TruncationReason::MaxRows(0))
        ));
    }

    #[tokio::test]
    async fn test_async_row_cap_under_systematic_sampling_counts_the_rows_kept() {
        // A systematic interval counts the rows it keeps against the cap, so
        // the reader must not stop after `cap` records read.
        let report = AsyncStreamingProfiler::new()
            .sampling(SamplingStrategy::Systematic { interval: 2 })
            .stop_condition(StopCondition::MaxRows(2))
            .analyze_stream(jsonl_source(
                b"{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n{\"a\":4}\n{\"a\":5}\n{\"a\":6}\n",
            ))
            .await
            .unwrap();
        assert_eq!(report.execution.rows_processed, 2);
    }

    #[tokio::test]
    async fn test_async_row_cap_met_by_the_last_record_is_not_a_truncation() {
        for cap in [1, 2] {
            let source = json_source(b"[{\"a\":1}]");
            let report = AsyncStreamingProfiler::new()
                .json_error_policy(JsonErrorPolicy::Strict)
                .stop_condition(StopCondition::MaxRows(cap))
                .analyze_stream(source)
                .await
                .unwrap();
            assert_eq!(report.execution.rows_processed, 1);
            assert!(report.execution.truncation_reason.is_none(), "cap {cap}");
            assert!(report.execution.source_exhausted, "cap {cap}");
        }
    }

    #[tokio::test]
    async fn test_async_single_object_reads_integer_negative_zero_as_zero() {
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(json_source(b"{\"v\":-0}"))
            .await
            .unwrap();
        assert_eq!(report.column_profiles[0].data_type, DataType::Integer);
    }

    #[tokio::test]
    async fn test_async_jsonl_strict_aborts() {
        for data in [
            b"not-json\n{\"id\":1}\n{\"id\":2}\n".as_ref(),
            b"{\"id\":1}\nnot-json\n{\"id\":2}\n".as_ref(),
            b"{\"id\":1}\n{\"id\":2}\nnot-json\n".as_ref(),
        ] {
            let source = BytesSource::new(
                bytes::Bytes::from_static(data),
                AsyncSourceInfo::new("test", FileFormat::Jsonl),
            );
            let result = AsyncStreamingProfiler::new()
                .json_error_policy(JsonErrorPolicy::Strict)
                .analyze_stream(source)
                .await;
            let err = result.expect_err("strict mode must reject malformed records");
            let message = err.to_string();
            assert!(message.to_lowercase().contains("malformed json record"));
            assert!(!message.contains("not-json"), "leaked record: {message}");
        }
    }

    /// Every JSON value that is not an object, so none of them can be a row.
    /// Numbers appear twice on purpose: they are the one value serde reads from
    /// a reader by peeking one byte past the end.
    const NON_OBJECT_VALUES: &[(&str, &str)] = &[
        ("null", "null"),
        ("boolean", "true"),
        ("number", "42"),
        ("number", "-1.5e3"),
        ("string", r#""text""#),
        ("array", "[1, 2]"),
    ];

    #[tokio::test]
    async fn test_async_tolerant_counts_non_object_records_and_keeps_scanning() {
        for (kind, value) in NON_OBJECT_VALUES {
            for (fmt, data) in [
                (
                    FileFormat::Jsonl,
                    format!("{{\"id\":1}}\n{value}\n{{\"id\":2}}\n"),
                ),
                (
                    FileFormat::Json,
                    format!("[{{\"id\":1}}, {value}, {{\"id\":2}}]"),
                ),
            ] {
                let label = format!("{fmt:?}/{kind}");
                let source =
                    BytesSource::new(bytes::Bytes::from(data), AsyncSourceInfo::new("test", fmt));
                let report = AsyncStreamingProfiler::new()
                    .analyze_stream(source)
                    .await
                    .unwrap();
                assert_eq!(
                    report.execution.rows_processed, 2,
                    "{label}: record after it was lost"
                );
                assert_eq!(
                    report.execution.error_count, 1,
                    "{label}: was silently dropped"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_async_strict_rejects_the_first_non_object_record() {
        for (kind, value) in NON_OBJECT_VALUES {
            for (fmt, data) in [
                (
                    FileFormat::Jsonl,
                    format!("{{\"id\":1}}\n{value}\n{{\"id\":2}}\n"),
                ),
                (
                    FileFormat::Json,
                    format!("[{{\"id\":1}}, {value}, {{\"id\":2}}]"),
                ),
            ] {
                let label = format!("{fmt:?}/{kind}");
                let source =
                    BytesSource::new(bytes::Bytes::from(data), AsyncSourceInfo::new("test", fmt));
                let err = AsyncStreamingProfiler::new()
                    .json_error_policy(JsonErrorPolicy::Strict)
                    .analyze_stream(source)
                    .await
                    .expect_err("strict mode must reject a non-object record");

                let message = err.to_string();
                assert!(
                    message.contains("non-object JSON record"),
                    "{label}: {message}"
                );
                assert!(message.contains("at position 2"), "{label}: {message}");
                assert!(
                    message.contains(&format!("found {kind}")),
                    "{label}: {message}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_async_number_element_does_not_swallow_the_array_delimiter() {
        // serde ends a number by peeking one byte past it and drops that byte
        // with the deserializer; here it is the `,` the array scanner needs.
        let source = json_source(br#"[{"id":1}, 1, 2, 3, {"id":2}, 4, {"id":3}]"#);
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();
        assert_eq!(report.execution.rows_processed, 3);
        assert_eq!(report.execution.error_count, 4);
    }

    #[tokio::test]
    async fn test_async_input_of_only_non_object_records_fails() {
        let source = jsonl_source(b"\"just a string\"\n1\n[2]\n");
        let err = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .expect_err("nothing profileable should not return a clean empty profile");

        assert!(
            err.to_string().contains("No valid JSON records found"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_async_json_array_container_grammar_obeys_error_policy() {
        let recoverable_cases = [
            (b"[{\"x\":1}".as_ref(), "missing closing bracket"),
            (b"[{\"x\":1},".as_ref(), "comma followed by EOF"),
            (b"[{\"x\":1} {\"x\":2}]".as_ref(), "missing comma"),
            (b"[{\"x\":1},,{\"x\":2}]".as_ref(), "doubled comma"),
            (b"[{\"x\":1},]".as_ref(), "trailing comma"),
            (b"[{\"x\":1}] trailing".as_ref(), "trailing content"),
            (b"[{\"x\":1}][{\"x\":2}]".as_ref(), "second top-level value"),
        ];

        for (data, case) in recoverable_cases {
            let report = AsyncStreamingProfiler::new()
                .analyze_stream(json_source(data))
                .await
                .expect("tolerant scan should retain the valid prefix");
            assert_eq!(report.execution.rows_processed, 1, "{case}");
            assert_eq!(report.execution.error_count, 1, "{case}");
        }

        let err = AsyncStreamingProfiler::new()
            .analyze_stream(json_source(b"[,{\"x\":1}]"))
            .await
            .expect_err("an array failing before its first value must fail");
        assert!(err.to_string().to_lowercase().contains("malformed"));

        for (data, case) in recoverable_cases
            .into_iter()
            .chain([(b"[,{\"x\":1}]".as_ref(), "leading comma")])
        {
            let err = AsyncStreamingProfiler::new()
                .json_error_policy(JsonErrorPolicy::Strict)
                .analyze_stream(json_source(data))
                .await
                .expect_err("strict mode must reject invalid array grammar");
            assert!(
                err.to_string()
                    .to_lowercase()
                    .contains("malformed json array"),
                "{case}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_async_jsonl_clean_has_zero_error_count() {
        let source = jsonl_source(b"{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n");
        let report = AsyncStreamingProfiler::new()
            .analyze_stream(source)
            .await
            .unwrap();
        assert_eq!(report.execution.rows_processed, 3);
        assert_eq!(report.execution.error_count, 0);
    }

    #[tokio::test]
    async fn test_async_jsonl_truncated_final_record_obeys_error_policy() {
        let data = b"{\"id\":1}\n{\"id\":2";

        let report = AsyncStreamingProfiler::new()
            .analyze_stream(jsonl_source(data))
            .await
            .unwrap();
        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.execution.error_count, 1);

        let err = AsyncStreamingProfiler::new()
            .json_error_policy(JsonErrorPolicy::Strict)
            .analyze_stream(jsonl_source(data))
            .await
            .expect_err("strict mode must reject an incomplete trailing record");
        let message = err.to_string().to_lowercase();
        assert!(message.contains("malformed json record"));
        assert!(message.contains("line 2"), "got: {message}");
    }

    #[tokio::test]
    async fn async_json_keeps_null_and_absent_distinct_from_empty_and_null_text() {
        let cases = [
            (
                "jsonl",
                FileFormat::Jsonl,
                b"{\"a\":1,\"v\":null}\n{\"a\":2,\"v\":\"null\"}\n{\"a\":3,\"v\":\"\"}\n{\"a\":4}\n{\"a\":5,\"v\":\"ok\",\"late\":\"\"}\n"
                    .as_slice(),
            ),
            (
                "json",
                FileFormat::Json,
                b"[{\"a\":1,\"v\":null},{\"a\":2,\"v\":\"null\"},{\"a\":3,\"v\":\"\"},{\"a\":4},{\"a\":5,\"v\":\"ok\",\"late\":\"\"}]"
                    .as_slice(),
            ),
        ];

        for (label, format, payload) in cases {
            for (mode, sampling) in [
                ("streaming", SamplingStrategy::None),
                ("buffered", SamplingStrategy::Reservoir { size: 10 }),
            ] {
                let profiler = AsyncStreamingProfiler::new()
                    .chunk_size(ChunkSize::Fixed(16))
                    .sampling(sampling);
                let (tx, rx) = mpsc::channel::<ParsedChunk>(4);
                let reader: std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send + Unpin>> =
                    Box::pin(std::io::Cursor::new(payload.to_vec()));
                let sync_reader = tokio_util::io::SyncIoBridge::new(reader);
                let reader_format = format.clone();
                let handle = tokio::task::spawn_blocking(move || {
                    AsyncStreamingProfiler::json_reader_task(
                        sync_reader,
                        tx,
                        16,
                        reader_format,
                        JsonErrorPolicy::Skip,
                        None,
                        false,
                    )
                });
                let (_, stats, ..) = profiler
                    .process_chunks(rx, format.clone(), Some(payload.len() as u64), None)
                    .await
                    .unwrap();
                handle.await.unwrap().unwrap();

                let v = stats.get_column_stats("v").expect("column v");
                assert_eq!(v.count, 5, "{label}/{mode}");
                // Row 1 (`null`) and row 4 (missing key) are missing; `"null"`,
                // `""`, and `"ok"` are present.
                assert_eq!(v.missing_count(), 2, "{label}/{mode}");
                assert_eq!(v.present_count(), 3, "{label}/{mode}");
                assert_eq!(v.null_count, 4, "{label}/{mode}: default unchanged");

                let late = stats.get_column_stats("late").expect("late column");
                assert_eq!(late.count, 5, "{label}/{mode}");
                // Rows 1..=4 predated `late`; row 5 supplied explicit `""`.
                assert_eq!(late.missing_count(), 4, "{label}/{mode}");
                assert_eq!(late.present_count(), 1, "{label}/{mode}");
                assert_eq!(late.null_count, 5, "{label}/{mode}: default unchanged");
            }
        }
    }

    #[tokio::test]
    async fn async_csv_keeps_explicit_blank_distinct_from_short_row() {
        let payload = b"a,b\n1,\n2\n3,ok\n";
        let profiler = AsyncStreamingProfiler::new().chunk_size(ChunkSize::Fixed(8));
        let (tx, rx) = mpsc::channel::<ParsedChunk>(4);
        let reader: std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send + Unpin>> =
            Box::pin(std::io::Cursor::new(payload.to_vec()));
        let sync_reader = tokio_util::io::SyncIoBridge::new(reader);
        let handle = tokio::task::spawn_blocking(move || {
            AsyncStreamingProfiler::reader_task(sync_reader, tx, 8, None, true, Some(b','), false)
        });
        let (_, stats, ..) = profiler
            .process_chunks(rx, FileFormat::Csv, Some(payload.len() as u64), None)
            .await
            .unwrap();
        handle.await.unwrap().unwrap();

        let b = stats.get_column_stats("b").expect("column b");
        assert_eq!(b.count, 3);
        assert_eq!(b.missing_count(), 1, "only short row is missing");
        assert_eq!(b.present_count(), 2, "explicit blank and 'ok' are present");
        assert_eq!(b.null_count, 2, "default null_count unchanged");
        let typed = stats
            .typed_row_completeness_summary()
            .expect("typed completeness");
        assert_eq!((typed.complete_rows, typed.rows_checked), (2, 3));
    }
}
